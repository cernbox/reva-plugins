package cache

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	redispools "github.com/cernbox/reva-plugins/redispools"
)

// No Redis listens on this address, so every cache lookup misses.
func newMissingCache(t *testing.T) *UserCache {
	t.Helper()
	pools, err := redispools.NewRedisPoolsWithSentinelAddress(context.Background(), "127.0.0.1:1", "", "", "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	return NewUserCache(pools, 60, 5)
}

func TestGetOrFetchGroupsSharesConcurrentMisses(t *testing.T) {
	c := newMissingCache(t)
	var calls atomic.Int32
	release := make(chan struct{})
	fetch := func(context.Context) ([]string, error) {
		calls.Add(1)
		<-release
		return []string{"g1"}, nil
	}

	const n = 20
	var started, done sync.WaitGroup
	started.Add(n)
	done.Add(n)
	for range n {
		go func() {
			defer done.Done()
			started.Done()
			groups, err := c.GetOrFetchGroups(context.Background(), "alice", fetch)
			if err != nil || len(groups) != 1 || groups[0] != "g1" {
				t.Errorf("got %v, %v", groups, err)
			}
		}()
	}
	started.Wait()
	time.Sleep(200 * time.Millisecond) // let all callers join the in-flight fetch
	close(release)
	done.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("fetch called %d times, want 1", got)
	}
}

func TestGetOrFetchGroupsCallerCancel(t *testing.T) {
	c := newMissingCache(t)
	release := make(chan struct{})
	defer close(release)
	fetch := func(ctx context.Context) ([]string, error) {
		<-release
		return nil, ctx.Err()
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	if _, err := c.GetOrFetchGroups(ctx, "bob", fetch); err != context.Canceled {
		t.Fatalf("got %v, want context.Canceled", err)
	}
}
