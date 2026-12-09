// Copyright 2018-2026 CERN
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// In applying this license, CERN does not waive the privileges and immunities
// granted to it by virtue of its status as an Intergovernmental Organization
// or submit itself to any jurisdiction.

package rest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	neturl "net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/cernbox/reva-plugins/cache"
	redispools "github.com/cernbox/reva-plugins/redispools"
	"github.com/cernbox/reva-plugins/utils"
	userpb "github.com/cs3org/go-cs3apis/cs3/identity/user/v1beta1"
	"github.com/cs3org/reva/v3"
	"github.com/cs3org/reva/v3/pkg/appctx"
	revautils "github.com/cs3org/reva/v3/pkg/cbox/utils"
	"github.com/cs3org/reva/v3/pkg/errtypes"
	"github.com/cs3org/reva/v3/pkg/user"
	"github.com/cs3org/reva/v3/pkg/utils/cfg"
	"github.com/cs3org/reva/v3/pkg/utils/list"
	"golang.org/x/sync/singleflight"
	"google.golang.org/protobuf/proto"
)

func init() {
	reva.RegisterPlugin(manager{})
}

type manager struct {
	conf            *config
	cache           *cache.UserCache
	apiTokenManager *revautils.APITokenManager
	// extIDsFlight deduplicates concurrent external identity lookups.
	// A pointer, because RevaPlugin copies the manager.
	extIDsFlight *singleflight.Group
}

func (manager) RevaPlugin() reva.PluginInfo {
	return reva.PluginInfo{
		ID:  "grpc.services.userprovider.drivers.rest",
		New: New,
	}
}

const CERN_ACCOUNTS_PROVIDER_ID = "f0000000-0000-0000-0000-000000000011"

type config struct {
	// The address at which the redis server is running
	RedisAddress string `mapstructure:"redis_address" docs:"localhost:6379"`
	// The address at which the redis sentinel is running (only used when redis_sentinel_mode is enabled)
	RedisSentinelAddress string `mapstructure:"redis_sentinel_address" docs:""`
	// The username for connecting to the redis server
	RedisUsername string `mapstructure:"redis_username" docs:""`
	// The password for connecting to the redis server
	RedisPassword string `mapstructure:"redis_password" docs:""`
	// The name of the master node in case Redis Sentinel mode is enabled
	RedisMasterName string `mapstructure:"redis_master_name" docs:""`
	// Whether to use Redis Sentinel mode
	RedisSentinelMode bool `mapstructure:"redis_sentinel_mode" docs:""`
	// The time in minutes for which the groups to which a user belongs would be cached
	UserGroupsCacheExpiration int `mapstructure:"user_groups_cache_expiration" docs:"5"`
	// The OIDC Provider
	IDProvider string `mapstructure:"id_provider" docs:"http://cernbox.cern.ch"`
	// Base API Endpoint
	APIBaseURL string `mapstructure:"api_base_url" docs:"https://authorization-service-api-dev.web.cern.ch"`
	// Client ID needed to authenticate
	ClientID string `mapstructure:"client_id" docs:"-"`
	// Client Secret
	ClientSecret string `mapstructure:"client_secret" docs:"-"`

	// Endpoint to generate token to access the API
	OIDCTokenEndpoint string `mapstructure:"oidc_token_endpoint" docs:"https://keycloak-dev.cern.ch/auth/realms/cern/api-access/token"`
	// The target application for which token needs to be generated
	TargetAPI string `mapstructure:"target_api" docs:"authorization-service-api"`
	// The time in seconds between bulk fetch of user accounts
	UserFetchInterval int `mapstructure:"user_fetch_interval" docs:"3600"`

	// Endpoint of the lifecycle daemon, set per environment
	LifecycleEndpoint string `mapstructure:"lifecycle_endpoint"`
	// Shared secret to be passed as bearer token to the lifecycle daemon
	LifecycleSecret string `mapstructure:"lifecycle_secret"`
}

func (c *config) ApplyDefaults() {
	if c.UserGroupsCacheExpiration == 0 {
		c.UserGroupsCacheExpiration = 5
	}
	if c.RedisAddress == "" {
		c.RedisAddress = ":6379"
	}
	if c.RedisSentinelAddress == "" {
		// Backwards compatible default: if not set, assume sentinel is reachable at RedisAddress.
		c.RedisSentinelAddress = c.RedisAddress
	}
	if c.APIBaseURL == "" {
		c.APIBaseURL = "https://authorization-service-api-dev.web.cern.ch"
	}
	if c.TargetAPI == "" {
		c.TargetAPI = "authorization-service-api"
	}
	if c.OIDCTokenEndpoint == "" {
		c.OIDCTokenEndpoint = "https://keycloak-dev.cern.ch/auth/realms/cern/api-access/token"
	}
	if c.IDProvider == "" {
		c.IDProvider = "http://cernbox.cern.ch"
	}
	if c.UserFetchInterval == 0 {
		c.UserFetchInterval = 3600
	}
}

// New returns a user manager implementation that makes calls to the GRAPPA API.
func New(ctx context.Context, m map[string]interface{}) (user.Manager, error) {
	mgr := &manager{extIDsFlight: &singleflight.Group{}}
	err := mgr.Configure(m, ctx)
	if err != nil {
		return nil, err
	}
	return mgr, err
}

func (m *manager) Configure(ml map[string]interface{}, ctx context.Context) error {
	var c config
	if err := cfg.Decode(ml, &c); err != nil {
		return err
	}
	c.ApplyDefaults()

	pools, err := redispools.NewRedisPoolsWithSentinelAddress(ctx, c.RedisAddress, c.RedisSentinelAddress, c.RedisUsername, c.RedisPassword, c.RedisSentinelMode, c.RedisMasterName)
	if err != nil {
		appctx.GetLogger(ctx).Error().Err(err).Msg("rest: failed to initialize redis pools")
		pools = &redispools.RedisPools{}
	}

	apiTokenManager, err := revautils.InitAPITokenManager(ml)
	if err != nil {
		return err
	}
	m.conf = &c
	m.cache = cache.NewUserCache(pools, c.UserFetchInterval, c.UserGroupsCacheExpiration)
	m.apiTokenManager = apiTokenManager

	// Since we're starting a subroutine which would take some time to execute,
	// we can't wait to see if it works before returning the user.Manager object
	// TODO: return err if the fetch fails
	go m.fetchAllUsers(context.WithoutCancel(ctx))
	return nil
}

func (m *manager) fetchAllUsers(ctx context.Context) {
	log := appctx.GetLogger(ctx)
	if err := m.fetchAllUserAccounts(ctx); err != nil {
		log.Error().Err(err).Msg("rest: failed to fetch user accounts on startup")
	}

	ticker := time.NewTicker(time.Duration(m.conf.UserFetchInterval) * time.Second)
	work := make(chan os.Signal, 1)
	signal.Notify(work, syscall.SIGHUP, syscall.SIGINT, syscall.SIGQUIT)

	for {
		select {
		case <-work:
			return
		case <-ticker.C:
			if err := m.fetchAllUserAccounts(ctx); err != nil {
				log.Error().Err(err).Msg("rest: failed to fetch user accounts periodically")
			}
		}
	}
}

// Identity contains the information of a single user.
type Identity struct {
	PrimaryAccountEmail string `json:"primaryAccountEmail,omitempty"`
	Type                string `json:"type,omitempty"`
	Upn                 string `json:"upn"`
	DisplayName         string `json:"displayName"`
	UID                 int    `json:"uid,omitempty"`
	GID                 int    `json:"gid,omitempty"`
	Source              string `json:"source,omitempty"`
	InternalState       string `json:"internalState,omitempty"`
	AccountProviderId   string `json:"accountProviderId,omitempty"`
}

// IdentitiesResponse contains the expected response from grappa
// when getting the list of identities.
type IdentitiesResponse struct {
	Pagination struct {
		Next *string `json:"next"`
	} `json:"pagination"`
	Data []*Identity `json:"data"`
}

// Account is a single entry returned by the Account endpoint of grappa:
// the user details are nested in the owner, whereas the account holds
// the email address and the internal state.
type Account struct {
	EmailAddress      string `json:"emailAddress,omitempty"`
	InternalState     string `json:"internalState,omitempty"`
	AccountProviderId string `json:"accountProviderId,omitempty"`
	Owner             struct {
		Type        string `json:"type,omitempty"`
		Upn         string `json:"upn"`
		DisplayName string `json:"displayName"`
		UID         int    `json:"uid,omitempty"`
		GID         int    `json:"gid,omitempty"`
		Source      string `json:"source,omitempty"`
	} `json:"owner"`
}

// AccountsResponse contains the expected response from grappa
// when getting the list of accounts.
type AccountsResponse struct {
	Pagination struct {
		Next *string `json:"next"`
	} `json:"pagination"`
	Data []*Account `json:"data"`
}

// Identity converts an Account to the flat Identity representation.
func (a *Account) Identity() *Identity {
	return &Identity{
		PrimaryAccountEmail: a.EmailAddress,
		Type:                a.Owner.Type,
		Upn:                 a.Owner.Upn,
		DisplayName:         a.Owner.DisplayName,
		UID:                 a.Owner.UID,
		GID:                 a.Owner.GID,
		Source:              a.Owner.Source,
		InternalState:       a.InternalState,
		AccountProviderId:   a.AccountProviderId,
	}
}

// UserType convert the user type in grappa to CS3APIs.
func (i *Identity) UserType() userpb.UserType {
	switch i.Type {
	case "Application":
		return userpb.UserType_USER_TYPE_APPLICATION
	case "Service":
		return userpb.UserType_USER_TYPE_SERVICE
	case "Secondary":
		return userpb.UserType_USER_TYPE_SECONDARY
	case "Person":
		if i.AccountProviderId == CERN_ACCOUNTS_PROVIDER_ID && (i.InternalState == "Active" || i.InternalState == "GracePeriod") {
			// this is a CERN account of an active user. Users beyond the grace period may have a linked
			// account but in that case they are to be considered external.
			return userpb.UserType_USER_TYPE_PRIMARY
		}
		// external user: either from an external IdP or a linked account beyond grace period
		return userpb.UserType_USER_TYPE_LIGHTWEIGHT
	default:
		return userpb.UserType_USER_TYPE_INVALID
	}
}

func (m *manager) fetchAllUserAccounts(ctx context.Context) error {
	url := fmt.Sprintf("%s/api/v1.0/Account?field=owner&field=accountProviderId&field=emailAddress&field=internalState", m.conf.APIBaseURL)
	log := appctx.GetLogger(ctx)

	for {
		var r AccountsResponse
		if err := m.apiTokenManager.SendAPIGetRequest(ctx, url, false, &r); err != nil {
			return err
		}

		for _, acc := range r.Data {
			if acc == nil {
				continue
			}
			if _, err := m.parseAndCacheUser(ctx, acc.Identity()); err != nil {
				log.Error().Err(err).Any("acc", acc).Msg("rest: failed to parse account")
				continue
			}
		}

		if r.Pagination.Next == nil {
			break
		}
		url = fmt.Sprintf("%s%s", m.conf.APIBaseURL, *r.Pagination.Next)
	}

	return nil
}

func (m *manager) fetchExternalUserByEmail(ctx context.Context, email string) (*userpb.User, error) {
	if email == "" || !strings.Contains(email, "@") {
		return nil, errtypes.NotFound("rest: external user lookup requires an email address")
	}

	log := appctx.GetLogger(ctx)
	url := fmt.Sprintf("%s/api/v1.0/Identity/by_email/%s?filter=unconfirmed%%3Afalse&filter=blocked%%3Afalse&filter=disabled%%3Afalse&field=upn&field=primaryAccountEmail&field=displayName&field=type&field=source", m.conf.APIBaseURL, neturl.PathEscape(email))

	var r IdentitiesResponse
	if err := m.apiTokenManager.SendAPIGetRequest(ctx, url, false, &r); err != nil {
		log.Error().Err(err).Str("email", email).Msg("rest: failed to fetch external user from authz")
		return nil, err
	}

	for _, usr := range r.Data {
		if usr == nil || usr.UserType() != userpb.UserType_USER_TYPE_LIGHTWEIGHT {
			continue
		}

		u, err := m.parseAndCacheUser(ctx, usr)
		if err != nil {
			log.Error().Err(err).Str("email", email).Msg("rest: failed to parse external user fetched from authz")
			continue
		}

		log.Debug().Str("email", email).Str("opaque_id", u.GetId().GetOpaqueId()).Msg("rest: fetched and cached external user from authz")
		return u, nil
	}

	return nil, errtypes.NotFound("rest: external user not found in authz")
}

func (m *manager) parseAndCacheUser(ctx context.Context, i *Identity) (*userpb.User, error) {
	log := appctx.GetLogger(ctx)

	u := &userpb.User{
		Id: &userpb.UserId{
			OpaqueId: i.Upn,
			Idp:      m.conf.IDProvider,
			Type:     i.UserType(),
		},
		Mail:        i.PrimaryAccountEmail,
		DisplayName: i.DisplayName,
		UidNumber:   int64(i.UID),
		GidNumber:   int64(i.GID),
		Status:      userpb.UserStatus_USER_STATUS_ACTIVE,
	}
	if i.InternalState == "GracePeriod" {
		// keep track that this account is going to expire, i.e. the user just left CERN
		u.Status = userpb.UserStatus_USER_STATUS_EXPIRING
	}
	if i.UserType() == userpb.UserType_USER_TYPE_PRIMARY || i.UserType() == userpb.UserType_USER_TYPE_SECONDARY || i.UserType() == userpb.UserType_USER_TYPE_SERVICE {
		if u.UidNumber == 0 || u.GidNumber == 0 {
			return nil, errors.New("Cannot parse a primary user without UID or GID")
		}
	} else if i.UserType() == userpb.UserType_USER_TYPE_LIGHTWEIGHT {
		if i.PrimaryAccountEmail != "" {
			u.Id.OpaqueId = i.PrimaryAccountEmail
			u.UidNumber = 0
			u.GidNumber = 0
		} else {
			return nil, errors.New("Cannot parse a lightweight user without an associated email")
		}
	}
	u.Username = revautils.FormatUserID(u.Id)

	if u.Status == userpb.UserStatus_USER_STATUS_EXPIRING {
		// check if the user was active before: if so, notify the lifecycle manager that the user has left CERN
		cachedUser, err := m.cache.GetByID(ctx, u.Id.OpaqueId)
		if err != nil {
			log.Error().Err(err).Str("user", u.Username).Msg("rest: error fetching cached user details to check if the user has left CERN")
		} else {
			if cachedUser.Status != userpb.UserStatus_USER_STATUS_EXPIRING {
				if err := m.notifyLifecycleManager(ctx, u); err != nil {
					log.Error().Err(err).Str("user", u.Username).Msg("rest: error notifying lifecycle manager about user leaving CERN")
				}
			}
		}
	}

	if err := m.cache.StoreUser(u); err != nil {
		log.Error().Err(err).Msg("rest: error caching user details")
	}

	return u, nil
}

func (m *manager) fetchExternalIdentities(ctx context.Context, email string) ([]*userpb.ExternalIdentity, error) {
	log := appctx.GetLogger(ctx)
	url := fmt.Sprintf("%s/api/v1.0/Identity/by_email/%s?filter=blocked%%3Afalse&filter=disabled%%3Afalse&field=upn&field=source", m.conf.APIBaseURL, neturl.PathEscape(email))
	var r *IdentitiesResponse
	if err := m.apiTokenManager.SendAPIGetRequest(ctx, url, false, &r); err != nil {
		log.Error().Err(err).Msgf("failed to fetch external identities for %s", email)
		return nil, err
	}

	identities := list.Map(r.Data, func(id *Identity) *userpb.ExternalIdentity {
		if id.Source != "cern" {
			return &userpb.ExternalIdentity{
				OpaqueId: id.Upn,
			}
		}
		return nil
	})
	identities = list.Filter(identities, func(ei *userpb.ExternalIdentity) bool { return ei != nil })

	log.Debug().Any("externalIdentities", identities).Msgf("Found external identities for user %s", email)
	return identities, nil
}

// getExternalIdentities is fetchExternalIdentities, with concurrent lookups
// for the same email sharing one API call.
func (m *manager) getExternalIdentities(ctx context.Context, email string) ([]*userpb.ExternalIdentity, error) {
	fetchCtx := context.WithoutCancel(ctx)
	ch := m.extIDsFlight.DoChan(strings.ToLower(email), func() (any, error) {
		return m.fetchExternalIdentities(fetchCtx, email)
	})
	select {
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		// Callers share the result: give each one its own copies.
		shared := res.Val.([]*userpb.ExternalIdentity)
		return list.Map(shared, func(id *userpb.ExternalIdentity) *userpb.ExternalIdentity {
			return proto.Clone(id).(*userpb.ExternalIdentity)
		}), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// loadExternalIdentities sets u.Id.ExternalIdentities for a lightweight user
// that does not have them yet, and caches the user with them. The bulk sync
// rewrites cached users without them, so they are fetched again at most once
// per sync interval. On error u is left unchanged: the identities are optional
// here, and GetUserGroups fetches them itself when needed.
func (m *manager) loadExternalIdentities(ctx context.Context, u *userpb.User) {
	if u.GetId().GetType() != userpb.UserType_USER_TYPE_LIGHTWEIGHT || len(u.Id.ExternalIdentities) > 0 {
		return
	}
	log := appctx.GetLogger(ctx)
	extIds, err := m.getExternalIdentities(ctx, u.Id.OpaqueId)
	if err != nil {
		log.Warn().Err(err).Str("user", u.Id.OpaqueId).Msg("rest: failed to fetch external identities")
		return
	}
	u.Id.ExternalIdentities = extIds
	if err := m.cache.StoreUser(u); err != nil {
		log.Error().Err(err).Msg("rest: error caching user details")
	}
}

func (m *manager) notifyLifecycleManager(ctx context.Context, user *userpb.User) error {
	log := appctx.GetLogger(ctx)
	// call the lifecycle daemon if configured
	if m.conf.LifecycleEndpoint != "" && m.conf.LifecycleSecret != "" {
		url := fmt.Sprintf("%s/cbox/account/%s", m.conf.LifecycleEndpoint, neturl.PathEscape(user.Username))
		req, err := http.NewRequestWithContext(ctx, http.MethodPatch, url, strings.NewReader(`{"subscriptionStatus": "GracePeriod"}`))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+m.conf.LifecycleSecret)
		req.Header.Set("Content-Type", "application/json")

		res, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()

		body, _ := io.ReadAll(res.Body)
		log.Info().Str("user", user.Username).Int("status", res.StatusCode).Str("response", string(body)).Msg("rest: lifecycle daemon response")

		if res.StatusCode != http.StatusOK {
			return fmt.Errorf("rest: lifecycle daemon failed with status %s", res.Status)
		}
	} else {
		log.Warn().Str("user", user.Username).Msg("rest: user has left CERN, no lifecycle endpoint configured to notify")
	}
	return nil
}

func (m *manager) GetUser(ctx context.Context, uid *userpb.UserId, skipFetchingGroups bool) (*userpb.User, error) {
	u, err := m.cache.GetByID(ctx, uid.OpaqueId)
	if err != nil {
		if uid == nil || uid.Type != userpb.UserType_USER_TYPE_LIGHTWEIGHT || !strings.Contains(uid.OpaqueId, "@") {
			return nil, err
		}

		u, err = m.fetchExternalUserByEmail(ctx, uid.OpaqueId)
		if err != nil {
			return nil, err
		}
	}
	m.loadExternalIdentities(ctx, u)

	if !skipFetchingGroups {
		userGroups, err := m.GetUserGroups(ctx, u.Id)
		if err != nil {
			return nil, err
		}
		u.Groups = userGroups
	}

	return u, nil
}

func (m *manager) GetUserByClaim(ctx context.Context, claim, value string, skipFetchingGroups bool) (*userpb.User, error) {
	// We do not want to support linked external accounts.
	// These can be identified by having username equal to a CERN email.
	if claim == "username" && strings.HasSuffix(value, "@cern.ch") {
		return nil, errtypes.Conflict("rest: linked external accounts are not supported")
	}

	u, err := m.getCachedUserByClaim(ctx, claim, value)
	if err != nil {
		if _, ok := err.(errtypes.Conflict); ok {
			return nil, err
		}
		if (claim != "username" && claim != "mail") || !strings.Contains(value, "@") {
			return nil, err
		}

		u, err = m.fetchExternalUserByEmail(ctx, value)
		if err != nil {
			return nil, err
		}
	}
	m.loadExternalIdentities(ctx, u)

	if !skipFetchingGroups {
		userGroups, err := m.GetUserGroups(ctx, u.Id)
		if err != nil {
			return nil, err
		}
		u.Groups = userGroups
	}

	return u, nil
}

// getCachedUserByClaim dispatches to the right UserCache getter based on claim.
func (m *manager) getCachedUserByClaim(ctx context.Context, claim, value string) (*userpb.User, error) {
	switch claim {
	case "username":
		return m.cache.GetByUsername(ctx, value)
	case "mail":
		return m.cache.GetByMail(ctx, value)
	case "uid", "uid_number":
		return m.cache.GetByUID(ctx, value)
	default:
		return m.cache.GetByID(ctx, value)
	}
}

func (m *manager) FindUsers(ctx context.Context, query string, filters []*userpb.Filter, skipFetchingGroups bool) ([]*userpb.User, error) {
	// Look at namespaces filters. If the query starts with:
	// "a" => look into primary/secondary/service accounts
	// "l" => look into lightweight/federated accounts
	// none => look into primary

	parts := strings.SplitN(query, ":", 2)

	var namespace string
	if len(parts) == 2 {
		// the query contains a namespace filter
		namespace, query = parts[0], parts[1]
	}

	users, err := m.cache.Find(ctx, query)
	if err != nil {
		return nil, err
	}

	result := []*userpb.User{}

	if filters != nil {
		// For libregraph
		for _, u := range users {
			filterOk := true
			for _, filter := range filters {
				if !user.DoesUserFulfillFilterCriteria(u, filter) {
					filterOk = false
					break
				}
			}

			if filterOk {
				result = append(result, u)
			}
		}
	} else {
		// For old web compatability
		var accountsFilters []userpb.UserType
		switch namespace {
		case "":
			accountsFilters = []userpb.UserType{userpb.UserType_USER_TYPE_PRIMARY}
		case "a":
			accountsFilters = []userpb.UserType{userpb.UserType_USER_TYPE_PRIMARY, userpb.UserType_USER_TYPE_SECONDARY, userpb.UserType_USER_TYPE_SERVICE}
		case "l":
			accountsFilters = []userpb.UserType{userpb.UserType_USER_TYPE_LIGHTWEIGHT, userpb.UserType_USER_TYPE_FEDERATED}
		}
		for _, u := range users {
			if isUserAnyType(u, accountsFilters) {
				result = append(result, u)
			}
		}
	}

	return result, nil
}

// isUserAnyType returns true if the user's type is one of types list.
func isUserAnyType(user *userpb.User, types []userpb.UserType) bool {
	for _, t := range types {
		if user.GetId().Type == t {
			return true
		}
	}
	return false
}

// Group contains the information about a group.
type Group struct {
	GroupIdentifier string `json:"groupIdentifier"`
}

// GroupsResponse contains the expected response from grappa
// when getting the list of groups.
type GroupsResponse struct {
	Pagination struct {
		Next *string `json:"next"`
	} `json:"pagination"`
	Data []Group `json:"data"`
}

func (m *manager) GetUserGroups(ctx context.Context, uid *userpb.UserId) ([]string, error) {
	return m.cache.GetOrFetchGroups(ctx, uid.OpaqueId, func(ctx context.Context) ([]string, error) {
		return m.fetchUserGroups(ctx, uid)
	})
}

// fetchUserGroups queries the API for the groups of uid and caches them.
func (m *manager) fetchUserGroups(ctx context.Context, uid *userpb.UserId) ([]string, error) {
	groups := make(utils.Set[string])

	log := appctx.GetLogger(ctx)
	// For LW users, the opaque ID is the e-mail address, and the user's identities by which the
	// system knows them are stored in `ExternalIdentities`
	uids := []string{}
	if uid.Type == userpb.UserType_USER_TYPE_LIGHTWEIGHT {
		// Read-only: uid may belong to another caller (see GetOrFetchGroups).
		extIds := uid.GetExternalIdentities()
		if len(extIds) == 0 {
			var err error
			if extIds, err = m.getExternalIdentities(ctx, uid.OpaqueId); err != nil {
				log.Error().Err(err).Msgf("failed to fetch external identities for lightweight user")
				return nil, err
			}
		}
		uids = list.Map(extIds, func(id *userpb.ExternalIdentity) string { return id.OpaqueId })
	} else {
		uids = []string{uid.OpaqueId}
	}

	for _, id := range uids {
		// no pagination here because a user can be member of 1010 groups at most (Microsoft AD hardcoded limitation)
		url := fmt.Sprintf("%s/api/v1.0/Identity/%s/groups/recursive?filter=blocked%%3Afalse&filter=disabled%%3Afalse&field=groupIdentifier", m.conf.APIBaseURL, neturl.PathEscape(id))
		var r GroupsResponse
		if err := m.apiTokenManager.SendAPIGetRequest(ctx, url, false, &r); err != nil {
			log.Error().Err(err).Msgf("failed to recursively resolve groups for user %s", id)
			return nil, err
		}
		log.Info().Msgf("successfully resolved groups for user %s", id)

		fetchedGroups := list.Map(r.Data, func(g Group) string { return strings.ToLower(g.GroupIdentifier) })
		groups.Add(fetchedGroups...)
	}

	if err := m.cache.StoreGroups(uid, groups.Values()); err != nil {
		log := appctx.GetLogger(ctx)
		if m.conf.RedisSentinelMode {
			log.Error().Str("sentinelAddress", m.conf.RedisSentinelAddress).Msg("rest: error caching user groups in Sentinel mode, check Sentinel connectivity and master discovery")
		} else {
			log.Error().Str("redisAddress", m.conf.RedisAddress).Msg("rest: error caching user groups, check Redis connectivity")
		}
	}

	return groups.Values(), nil
}

func (m *manager) IsInGroup(ctx context.Context, uid *userpb.UserId, group string) (bool, error) {
	// TODO (gdelmont): this can be improved storing the groups a user belong to as a list in redis
	// and, instead of returning all the groups, use the redis apis to check if the group is in the list.
	userGroups, err := m.GetUserGroups(ctx, uid)
	if err != nil {
		return false, err
	}

	for _, g := range userGroups {
		if group == g {
			return true, nil
		}
	}
	return false, nil
}
