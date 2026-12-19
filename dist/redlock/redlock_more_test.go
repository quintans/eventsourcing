//go:build redis

package redlock_test

import (
	"context"
	"testing"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing/dist"
	"github.com/quintans/eventsourcing/dist/redlock"
)

func requireDone(t *testing.T, ctx context.Context, within time.Duration, msg string) {
	t.Helper()
	select {
	case <-ctx.Done():
	case <-time.After(within):
		require.Fail(t, msg)
	}
}

func TestLockStates(t *testing.T) {
	ctx := context.Background()
	addr := SetupRedis(t)
	lock := redlock.NewPool(addr).NewLock("states", redlock.WithExpiry(4*time.Second), redlock.WithDriftFactor(0.01))

	require.ErrorIs(t, lock.Unlock(ctx), dist.ErrLockNotHeld)

	held, err := lock.Lock(ctx)
	require.NoError(t, err)
	_, err = lock.Lock(ctx)
	require.ErrorIs(t, err, dist.ErrLockAlreadyHeld, "the same lock cannot be taken twice")

	// the lock outlives its expiry, because it is extended while it is held
	time.Sleep(5 * time.Second)
	require.NoError(t, held.Err())
	_, err = redlock.NewPool(addr).NewLock("states").Lock(ctx)
	require.ErrorIs(t, err, dist.ErrLockAlreadyAcquired)

	// releasing it ends the context it gave
	require.NoError(t, lock.Unlock(ctx))
	requireDone(t, held, time.Second, "the context of the lock should end when it is released")
	require.ErrorIs(t, lock.Unlock(ctx), dist.ErrLockNotHeld)
}

// A lock whose key disappears, as when redis is restarted without persistence, is lost.
// Its holder must be told, and must be able to take it again.
func TestLostLockCanBeTakenAgain(t *testing.T) {
	ctx := context.Background()
	addr := SetupRedis(t)
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()

	lock := redlock.NewPool(addr).NewLock("lost", redlock.WithExpiry(time.Second))
	held, err := lock.Lock(ctx)
	require.NoError(t, err)

	require.NoError(t, client.Del(ctx, "lost").Err())
	// the next extension finds out
	requireDone(t, held, 3*time.Second, "the holder was not told that it lost the lock")

	// the lock is no longer considered held, so it can be taken again
	require.Eventually(t, func() bool {
		held, err = lock.Lock(ctx)
		return err == nil
	}, 3*time.Second, 50*time.Millisecond, "the lock is stuck: %v", err)
	require.NoError(t, held.Err())
	require.NoError(t, lock.Unlock(ctx))
}

// A lock taken over by someone else cannot be released by its previous holder.
func TestUnlockDoesNotReleaseTheLockOfAnother(t *testing.T) {
	ctx := context.Background()
	addr := SetupRedis(t)
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()

	lock := redlock.NewPool(addr).NewLock("stolen", redlock.WithExpiry(10*time.Second))
	_, err := lock.Lock(ctx)
	require.NoError(t, err)

	// someone else has the key now
	require.NoError(t, client.Set(ctx, "stolen", "another holder", time.Minute).Err())

	require.NoError(t, lock.Unlock(ctx))
	value, err := client.Get(ctx, "stolen").Result()
	require.NoError(t, err)
	require.Equal(t, "another holder", value)

	// and the previous holder sees the lock as taken by another, not by itself
	_, err = lock.Lock(ctx)
	require.ErrorIs(t, err, dist.ErrLockAlreadyAcquired)
}

func TestWaitForLock(t *testing.T) {
	ctx := context.Background()
	addr := SetupRedis(t)

	first := redlock.NewPool(addr).NewLock("wait", redlock.WithExpiry(2*time.Second))
	second := redlock.NewPool(addr).NewLock("wait", redlock.WithExpiry(2*time.Second))

	_, err := first.Lock(ctx)
	require.NoError(t, err)

	type result struct {
		ctx context.Context
		err error
	}
	got := make(chan result, 1)
	go func() {
		c, err := second.WaitForLock(ctx)
		got <- result{c, err}
	}()

	// it waits while the lock is held
	select {
	case r := <-got:
		require.Fail(t, "got the lock while it was held", "error: %v", r.err)
	case <-time.After(1500 * time.Millisecond):
	}

	require.NoError(t, first.Unlock(ctx))
	select {
	case r := <-got:
		require.NoError(t, r.err)
		require.NoError(t, r.ctx.Err())
	case <-time.After(5 * time.Second):
		require.Fail(t, "did not get the lock after it was released")
	}

	// waiting stops when the context is done
	waitCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = first.WaitForLock(waitCtx)
	require.Error(t, err)
	require.Less(t, time.Since(start), 5*time.Second)

	require.NoError(t, second.Unlock(ctx))
}
