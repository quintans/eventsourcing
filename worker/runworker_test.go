package worker_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing/dist"
	"github.com/quintans/eventsourcing/worker"
)

var quiet = slog.New(slog.DiscardHandler)

// fakeLock is a lock shared by the lockers created from it.
type fakeLock struct {
	mu     sync.Mutex
	holder *fakeLocker
	// release cancels the context given to the holder
	release context.CancelFunc
}

func (l *fakeLock) locker() *fakeLocker {
	return &fakeLocker{lock: l}
}

// lose takes the lock away from its holder, as when a lease expires.
func (l *fakeLock) lose() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.holder != nil {
		l.release()
		l.holder = nil
	}
}

func (l *fakeLock) held() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.holder != nil
}

type fakeLocker struct {
	lock *fakeLock
}

func (k *fakeLocker) Lock(ctx context.Context) (context.Context, error) {
	k.lock.mu.Lock()
	defer k.lock.mu.Unlock()

	switch k.lock.holder {
	case nil:
		ctx, cancel := context.WithCancel(ctx)
		k.lock.holder = k
		k.lock.release = cancel
		return ctx, nil
	case k:
		return nil, dist.ErrLockAlreadyHeld
	default:
		return nil, dist.ErrLockAlreadyAcquired
	}
}

func (k *fakeLocker) Unlock(context.Context) error {
	k.lock.mu.Lock()
	defer k.lock.mu.Unlock()

	if k.lock.holder != k {
		return dist.ErrLockNotHeld
	}
	k.lock.release()
	k.lock.holder = nil
	return nil
}

func (k *fakeLocker) WaitForLock(ctx context.Context) (context.Context, error) {
	return k.Lock(ctx)
}

// task counts its executions and runs until its context is done.
type task struct {
	started atomic.Int32
	stopped atomic.Int32
}

func (k *task) run(ctx context.Context) error {
	k.started.Add(1)
	<-ctx.Done()
	k.stopped.Add(1)
	return nil
}

func eventually(t *testing.T, condition func() bool, msg string) {
	t.Helper()
	require.Eventually(t, condition, time.Second, time.Millisecond, msg)
}

func TestWorkerWithoutLockAlwaysRuns(t *testing.T) {
	var k task
	w := worker.NewRun(quiet, "w", "group", nil, k.run)
	require.Equal(t, "w", w.Name())
	require.Equal(t, "group", w.Group())
	require.False(t, w.IsBalanceable(), "there is nothing to balance without a lock")
	require.False(t, w.IsRunning())

	ok, err := w.Start(t.Context())
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, w.IsRunning())
	eventually(t, func() bool { return k.started.Load() == 1 }, "the task did not start")

	// starting a running worker does not start the task again
	ok, err = w.Start(t.Context())
	require.NoError(t, err)
	require.True(t, ok)
	time.Sleep(20 * time.Millisecond)
	require.Equal(t, int32(1), k.started.Load())

	w.Stop(t.Context())
	require.False(t, w.IsRunning())
	eventually(t, func() bool { return k.stopped.Load() == 1 }, "the task was not stopped")

	// stopping a stopped worker is harmless
	w.Stop(t.Context())
}

func TestOnlyOneWorkerRunsWithTheSameLock(t *testing.T) {
	lock := &fakeLock{}
	var k1, k2 task
	w1 := worker.NewRun(quiet, "w1", "group", lock.locker(), k1.run)
	w2 := worker.NewRun(quiet, "w2", "group", lock.locker(), k2.run)
	require.True(t, w1.IsBalanceable())

	ok, err := w1.Start(t.Context())
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = w2.Start(t.Context())
	require.NoError(t, err)
	require.False(t, ok, "the lock is taken")
	require.False(t, w2.IsRunning())

	// when the first stops, it releases the lock and the second can run
	w1.Stop(t.Context())
	require.False(t, lock.held())
	eventually(t, func() bool { return k1.stopped.Load() == 1 }, "the task of the first worker was not stopped")

	ok, err = w2.Start(t.Context())
	require.NoError(t, err)
	require.True(t, ok)
	eventually(t, func() bool { return k2.started.Load() == 1 }, "the task of the second worker did not start")
	require.Zero(t, k2.stopped.Load())

	w2.Stop(t.Context())
}

func TestWorkerStopsWhenItLosesTheLock(t *testing.T) {
	lock := &fakeLock{}
	var k task
	w := worker.NewRun(quiet, "w", "group", lock.locker(), k.run)

	_, err := w.Start(t.Context())
	require.NoError(t, err)
	eventually(t, func() bool { return k.started.Load() == 1 }, "the task did not start")

	lock.lose()
	eventually(t, func() bool { return !w.IsRunning() }, "the worker kept running without the lock")
	eventually(t, func() bool { return k.stopped.Load() == 1 }, "the task was not stopped")

	// and it can run again when it gets the lock back
	ok, err := w.Start(t.Context())
	require.NoError(t, err)
	require.True(t, ok)
	eventually(t, func() bool { return k.started.Load() == 2 }, "the task did not start again")
	time.Sleep(20 * time.Millisecond)
	require.True(t, w.IsRunning(), "the loss of the previous lock must not stop this execution")

	w.Stop(t.Context())
}

func TestWorkerStopsAndReleasesTheLockWhenItsTaskFails(t *testing.T) {
	lock := &fakeLock{}
	fail := make(chan struct{})
	w := worker.NewRun(quiet, "w", "group", lock.locker(), func(ctx context.Context) error {
		<-fail
		return errors.New("boom")
	})

	_, err := w.Start(t.Context())
	require.NoError(t, err)
	require.True(t, lock.held())

	close(fail)
	eventually(t, func() bool { return !w.IsRunning() }, "the worker should stop when its task fails")
	require.False(t, lock.held(), "the lock should be released for another instance")
}

func TestWorkerReportsALockFailure(t *testing.T) {
	failure := errors.New("lock service is down")
	w := worker.NewRun(quiet, "w", "group", failingLocker{failure}, func(context.Context) error { return nil })

	ok, err := w.Start(t.Context())
	require.ErrorIs(t, err, failure)
	require.False(t, ok)
	require.False(t, w.IsRunning())
}

type failingLocker struct{ err error }

func (l failingLocker) Lock(context.Context) (context.Context, error)        { return nil, l.err }
func (l failingLocker) Unlock(context.Context) error                         { return l.err }
func (l failingLocker) WaitForLock(context.Context) (context.Context, error) { return nil, l.err }

func TestSingleBalancerKeepsItsWorkerRunning(t *testing.T) {
	var starts atomic.Int32
	w := worker.NewRun(quiet, "w", "group", nil, func(ctx context.Context) error {
		// the first execution fails
		if starts.Add(1) == 1 {
			return errors.New("boom")
		}
		<-ctx.Done()
		return nil
	})

	b := worker.NewSingleBalancer(quiet, w, 10*time.Millisecond)
	require.Equal(t, "group", b.Name())

	ctx, cancel := context.WithCancel(t.Context())
	done := b.Start(ctx)
	require.Equal(t, done, b.Start(ctx), "starting twice is the same as starting once")

	// the worker is started again on the next heartbeat
	eventually(t, func() bool { return starts.Load() == 2 && w.IsRunning() }, "the worker was not restarted")

	// cancelling the context stops the balancer and its worker
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "the balancer did not stop")
	}
	require.False(t, w.IsRunning())
}

func TestParseSlots(t *testing.T) {
	slots, err := worker.ParseSlots([]string{"1-4", "5-8", "9"})
	require.NoError(t, err)
	require.Equal(t, []worker.PartitionSlot{{From: 1, To: 4}, {From: 5, To: 8}, {From: 9, To: 9}}, slots)
	require.Equal(t, uint32(4), slots[0].Size())
	require.Equal(t, uint32(1), slots[2].Size())

	for _, invalid := range []string{"", "a", "1-b", "a-2", "1-2-3"} {
		_, err := worker.ParseSlot(invalid)
		require.Error(t, err, "slot %q", invalid)
	}
	_, err = worker.ParseSlots([]string{"1-4", "x"})
	require.Error(t, err)
}

func TestPartitionedEventForwarders(t *testing.T) {
	lock := &fakeLock{}
	var lockNames []string
	lockerFactory := func(name string) dist.Locker {
		lockNames = append(lockNames, name)
		return lock.locker()
	}
	var ranges [][2]uint32
	taskFactory := func(low, high uint32) worker.Task {
		ranges = append(ranges, [2]uint32{low, high})
		return func(context.Context) error { return nil }
	}

	slots := []worker.PartitionSlot{{From: 1, To: 6}, {From: 7, To: 12}}
	workers := worker.PartitionedEventForwarders(quiet, "fw", lockerFactory, taskFactory, slots)

	// one worker for each slot, with its own lock and its range of partitions
	require.Len(t, workers, 2)
	require.Equal(t, "fw-1-6", workers[0].Name())
	require.Equal(t, "fw-7-12", workers[1].Name())
	require.Equal(t, "fw", workers[0].Group())
	require.Equal(t, []string{"fw-lock-1-6", "fw-lock-7-12"}, lockNames)
	require.Equal(t, [][2]uint32{{1, 6}, {7, 12}}, ranges)
	require.True(t, workers[0].IsBalanceable())

	// without a locker factory the workers are not balanced
	workers = worker.PartitionedEventForwarders(quiet, "fw", nil, taskFactory, slots)
	require.False(t, workers[0].IsBalanceable())

	single := worker.EventForwarder(quiet, "fw", lockerFactory, func(context.Context) error { return nil })
	require.Equal(t, "fw", single.Name())
	require.Equal(t, "fw-lock", lockNames[len(lockNames)-1])
}
