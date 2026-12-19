//go:build consul

package consullock_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing/dist"
	"github.com/quintans/eventsourcing/dist/consullock"
)

func TestLockStates(t *testing.T) {
	ctx := context.Background()
	pool, err := consullock.NewPool(SetupConsul(t))
	require.NoError(t, err)
	lock := pool.NewLock("states", 10*time.Second)

	require.ErrorIs(t, lock.Unlock(ctx), dist.ErrLockNotHeld)

	held, err := lock.Lock(ctx)
	require.NoError(t, err)
	_, err = lock.Lock(ctx)
	require.ErrorIs(t, err, dist.ErrLockAlreadyHeld, "the same lock cannot be taken twice")

	// releasing it ends the context it gave
	require.NoError(t, lock.Unlock(ctx))
	select {
	case <-held.Done():
	case <-time.After(time.Second):
		require.Fail(t, "the context of the lock should end when it is released")
	}
	require.ErrorIs(t, lock.Unlock(ctx), dist.ErrLockNotHeld)
}

func TestWaitForLock(t *testing.T) {
	ctx := context.Background()
	addr := SetupConsul(t)
	pool1, err := consullock.NewPool(addr)
	require.NoError(t, err)
	pool2, err := consullock.NewPool(addr)
	require.NoError(t, err)

	first := pool1.NewLock("wait", 10*time.Second)
	second := pool2.NewLock("wait", 10*time.Second)

	_, err = first.Lock(ctx)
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
	case <-time.After(2 * time.Second):
	}

	require.NoError(t, first.Unlock(ctx))
	select {
	case r := <-got:
		require.NoError(t, r.err)
		require.NoError(t, r.ctx.Err())
	// consul holds a released lock for its lock delay, of 15s, before giving it to another session
	case <-time.After(40 * time.Second):
		require.Fail(t, "did not get the lock after it was released")
	}

	// waiting stops when the context is done
	waitCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	start := time.Now()
	_, err = first.WaitForLock(waitCtx)
	require.Error(t, err)
	require.Less(t, time.Since(start), 20*time.Second)

	require.NoError(t, second.Unlock(ctx))
}
