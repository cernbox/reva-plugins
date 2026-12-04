package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	redispools "github.com/cernbox/reva-plugins/redispools"
	userpb "github.com/cs3org/go-cs3apis/cs3/identity/user/v1beta1"
	"github.com/cs3org/reva/v3/pkg/appctx"
	"github.com/cs3org/reva/v3/pkg/errtypes"
	"golang.org/x/sync/singleflight"
)

// Key schema:
//   user:id:<opaqueID>                          → JSON userpb.User
//   user:username:<login>                       → JSON userpb.User
//   user:mail:<email>                           → JSON userpb.User
//   user:name:<opaqueID>_<display_lower_snake>  → JSON userpb.User
//   user:uid:<uid_number>                       → JSON userpb.User
//   user:groups:<opaqueID>                      → JSON []string

const (
	userIDPrefix          = "user:id:"
	userUsernamePrefix    = "user:username:"
	userMailPrefix        = "user:mail:"
	userNamePrefix        = "user:name:"
	userUIDPrefix         = "user:uid:"
	userGroupsPrefix      = "user:groups:"
	userIAMUUIDPrefix     = "user:iamuuid:"   // opaqueID -> IAM account UUID
	userOpaqueIDByIAMUUID = "user:byiamuuid:" // IAM account UUID -> opaqueID
)

// UserCache is a Redis-backed cache for CS3 user objects and their group
// membership lists.
type UserCache struct {
	pools         *redispools.RedisPools
	userTTLSecs   int // 5 × fetch_interval
	groupsTTLSecs int // group membership TTL
	groupsFlight  singleflight.Group
}

// NewUserCache creates a UserCache.
//
//	fetchInterval       – seconds between full IAM/GRAPPA syncs (used to
//	                      derive user record TTL as 5× this value)
//	groupsCacheMinutes  – TTL for per-user group membership lists
func NewUserCache(pools *redispools.RedisPools, fetchInterval, groupsCacheMinutes int) *UserCache {
	return &UserCache{
		pools:         pools,
		userTTLSecs:   5 * fetchInterval,
		groupsTTLSecs: groupsCacheMinutes * 60,
	}
}

// StoreUser writes a user under all applicable index keys.
func (c *UserCache) StoreUser(u *userpb.User) error {
	if err := store(c.pools, userIDPrefix+strings.ToLower(u.Id.OpaqueId), u, c.userTTLSecs); err != nil {
		return err
	}
	if u.Username != "" {
		if err := store(c.pools, userUsernamePrefix+strings.ToLower(u.Username), u, c.userTTLSecs); err != nil {
			return err
		}
	}
	if u.Mail != "" {
		if err := store(c.pools, userMailPrefix+strings.ToLower(u.Mail), u, c.userTTLSecs); err != nil {
			return err
		}
	}
	if u.DisplayName != "" {
		nameKey := userNamePrefix +
			strings.ToLower(u.Id.OpaqueId) + "_" +
			strings.ReplaceAll(strings.ToLower(u.DisplayName), " ", "_")
		if err := store(c.pools, nameKey, u, c.userTTLSecs); err != nil {
			return err
		}
	}
	// EOS resolves file ownership by uid via GetUserByClaim("uid"). uid 0 means
	// "none": every lightweight account has it, so indexing them would collide.
	if u.UidNumber != 0 {
		if err := store(c.pools, userUIDPrefix+strconv.FormatInt(u.UidNumber, 10), u, c.userTTLSecs); err != nil {
			return err
		}
	}
	return nil
}

// EvictLightweightRecord drops the pre-remap record for accountID so it cannot
// shadow the promoted primary one, filed under the mapped login. Absent keys are
// fine. Skips user:mail: (shared) and user:uid: (lightweight accounts have none).
func (c *UserCache) EvictLightweightRecord(ctx context.Context, accountID, iamUserName string) error {
	// The name key embeds the display name, so read the record before deleting it.
	if old, err := c.GetByID(ctx, accountID); err == nil && old.DisplayName != "" {
		nameKey := userNamePrefix +
			strings.ToLower(accountID) + "_" +
			strings.ReplaceAll(strings.ToLower(old.DisplayName), " ", "_")
		if err := c.pools.DelVal(nameKey); err != nil {
			return err
		}
	}
	if err := c.pools.DelVal(userIDPrefix + strings.ToLower(accountID)); err != nil {
		return err
	}
	// Lightweight users have Username == OpaqueId == account UUID, and logins
	// resolve by username, so this key would win over the remap indexes.
	if err := c.pools.DelVal(userUsernamePrefix + strings.ToLower(accountID)); err != nil {
		return err
	}
	// Records written before Username was aligned with OpaqueId.
	if iamUserName != "" && !strings.EqualFold(iamUserName, accountID) {
		if err := c.pools.DelVal(userUsernamePrefix + strings.ToLower(iamUserName)); err != nil {
			return err
		}
	}
	return nil
}

// GetByID looks up a user by their OpaqueId.
func (c *UserCache) GetByID(ctx context.Context, opaqueID string) (*userpb.User, error) {
	var u userpb.User
	if err := fetch(ctx, c.pools, userIDPrefix+strings.ToLower(opaqueID), &u); err != nil {
		return nil, errtypes.NotFound(opaqueID)
	}
	return &u, nil
}

// GetByUsername looks up a user by their login name.
func (c *UserCache) GetByUsername(ctx context.Context, username string) (*userpb.User, error) {
	var u userpb.User
	if err := fetch(ctx, c.pools, userUsernamePrefix+strings.ToLower(username), &u); err != nil {
		return nil, errtypes.NotFound(username)
	}
	return &u, nil
}

// GetByMail looks up a user by their primary email address.
func (c *UserCache) GetByMail(ctx context.Context, mail string) (*userpb.User, error) {
	var u userpb.User
	if err := fetch(ctx, c.pools, userMailPrefix+strings.ToLower(mail), &u); err != nil {
		return nil, errtypes.NotFound(mail)
	}
	return &u, nil
}

// GetByUID looks up a user by their numeric uid, as a decimal string.
func (c *UserCache) GetByUID(ctx context.Context, uid string) (*userpb.User, error) {
	var u userpb.User
	if err := fetch(ctx, c.pools, userUIDPrefix+uid, &u); err != nil {
		return nil, errtypes.NotFound(uid)
	}
	return &u, nil
}

// Find scans all user index keys matching query and returns the deduplicated
// set of users. An empty query returns all cached users.
func (c *UserCache) Find(ctx context.Context, query string) ([]*userpb.User, error) {
	pattern := fmt.Sprintf(
		"user:*%s*",
		strings.ReplaceAll(strings.ToLower(query), " ", "_"),
	)
	values, err := scanAndFetch(ctx, c.pools, pattern)
	if err != nil {
		return nil, err
	}

	seen := make(map[string]*userpb.User)
	for _, s := range values {
		var u userpb.User
		// Only keep users that have no "inactive" status set (cf. parseAndCacheUser)
		if err := json.Unmarshal([]byte(s), &u); err == nil && u.Id != nil && u.Id.OpaqueId != "" && u.Status != userpb.UserStatus_USER_STATUS_EXPIRING {
			seen[u.Id.OpaqueId] = &u
		}
	}

	result := make([]*userpb.User, 0, len(seen))
	for _, u := range seen {
		result = append(result, u)
	}
	appctx.GetLogger(ctx).Debug().Str("pattern", pattern).Int("results", len(result)).Msg("cache: Find users")
	return result, nil
}

// StoreGroups writes the group membership list for a user.
func (c *UserCache) StoreGroups(uid *userpb.UserId, groups []string) error {
	return store(c.pools, userGroupsPrefix+strings.ToLower(uid.OpaqueId), groups, c.groupsTTLSecs)
}

// GetGroups returns the cached group membership list for a user, or an error
// if the entry is absent (so the caller can fall back to a live API fetch).
func (c *UserCache) GetGroups(ctx context.Context, opaqueID string) ([]string, error) {
	var groups []string
	if err := fetch(ctx, c.pools, userGroupsPrefix+strings.ToLower(opaqueID), &groups); err != nil {
		return nil, err
	}
	return groups, nil
}

// GetOrFetchGroups returns the cached groups of a user. On a miss, it calls
// fetch, which queries the group API and stores the result. Concurrent
// misses for the same user share one fetch call and its result.
func (c *UserCache) GetOrFetchGroups(ctx context.Context, opaqueID string, fetch func(context.Context) ([]string, error)) ([]string, error) {
	if groups, err := c.GetGroups(ctx, opaqueID); err == nil {
		return groups, nil
	}

	fetchCtx := context.WithoutCancel(ctx)
	// use singleflight: deduplicates identical, in-flight requests so expensive
	// work runs once while waiting goroutines share the result
	ch := c.groupsFlight.DoChan(strings.ToLower(opaqueID), func() (any, error) {
		return fetch(fetchCtx)
	})
	select {
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		// Callers share the slice: give each one its own copy.
		return slices.Clone(res.Val.([]string)), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// GroupsKeyOwner returns the OpaqueId of the user whose group membership list
// is stored under key, or false if key does not hold one.
func GroupsKeyOwner(key string) (string, bool) {
	return strings.CutPrefix(key, userGroupsPrefix)
}

// StoreIAMUUID records the two-way mapping between an OpaqueId and the IAM
// account UUID: GetIAMUUID for calls into the IAM API, GetOpaqueIDByIAMUUID
// for logins and so the group driver reports the OpaqueId GetUser would.
func (c *UserCache) StoreIAMUUID(opaqueID, iamUUID string) error {
	if err := store(c.pools, userIAMUUIDPrefix+strings.ToLower(opaqueID), iamUUID, c.userTTLSecs); err != nil {
		return err
	}
	return store(c.pools, userOpaqueIDByIAMUUID+strings.ToLower(iamUUID), opaqueID, c.userTTLSecs)
}

// GetIAMUUID resolves the IAM account UUID for an OpaqueId. On a miss, callers
// should treat opaqueID as the UUID itself.
func (c *UserCache) GetIAMUUID(ctx context.Context, opaqueID string) (string, error) {
	var uuid string
	if err := fetch(ctx, c.pools, userIAMUUIDPrefix+strings.ToLower(opaqueID), &uuid); err != nil {
		return "", err
	}
	return uuid, nil
}

// GetOpaqueIDByIAMUUID resolves the public OpaqueId for an IAM account UUID. A
// miss means the account is not indexed (yet).
func (c *UserCache) GetOpaqueIDByIAMUUID(ctx context.Context, iamUUID string) (string, error) {
	var opaqueID string
	if err := fetch(ctx, c.pools, userOpaqueIDByIAMUUID+strings.ToLower(iamUUID), &opaqueID); err != nil {
		return "", err
	}
	return opaqueID, nil
}
