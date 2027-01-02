package worker_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing/worker"
)

// slowLedger is a ledger that takes a while to answer, even if the context is canceled.
type slowLedger struct {
	peersDelay, registerDelay time.Duration

	mu         sync.Mutex
	registered bool
}

func (*slowLedger) Name() string { return "me" }

func (l *slowLedger) Peers(context.Context) ([]worker.Peer, error) {
	time.Sleep(l.peersDelay)
	return nil, nil
}

func (l *slowLedger) Register(context.Context, []string) error {
	time.Sleep(l.registerDelay)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.registered = true
	return nil
}

func (l *slowLedger) Close(context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.registered = false
	return nil
}

func (l *slowLedger) isRegistered() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.registered
}

// slowStarter is a worker that takes a while to start.
type slowStarter struct {
	*worker.RunWorker
	delay  time.Duration
	starts atomic.Int32
}

func (s *slowStarter) Start(ctx context.Context) (bool, error) {
	s.starts.Add(1)
	time.Sleep(s.delay)
	return s.RunWorker.Start(ctx)
}

// A round that is in progress when the balancer is stopped must not leave a worker running, or this instance
// registered, because the other instances would not take its workers.
func TestWorkBalancerStopsDuringARound(t *testing.T) {
	const slow = 200 * time.Millisecond

	tests := []struct {
		name                   string
		peers, start, register time.Duration
		// starts is how many times the worker is started before the stop takes effect
		starts int32
	}{
		{name: "listing the peers", peers: slow, starts: 0},
		{name: "starting a worker", start: slow, starts: 1},
		{name: "registering", register: slow, starts: 1},
	}
	for _, tt := range tests {
		for _, canceled := range []bool{false, true} {
			name := tt.name
			if canceled {
				name += ", with the context canceled"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				lock := &fakeLock{}
				var k task
				w := &slowStarter{RunWorker: worker.NewRun(quiet, "w", "group", lock.locker(), k.run), delay: tt.start}
				ledger := &slowLedger{peersDelay: tt.peers, registerDelay: tt.register}
				b := worker.NewWorkBalancer(quiet, "b", ledger, []worker.Worker{w}, worker.WithHeartbeat(slow/10))

				done := b.Start(ctx)
				time.Sleep(slow / 2)
				if canceled {
					cancel()
				}
				b.Stop(context.Background())
				<-done

				check := func() {
					t.Helper()
					require.False(t, w.IsRunning())
					require.False(t, lock.held())
					require.False(t, ledger.isRegistered())
					require.Equal(t, tt.starts, w.starts.Load())
				}
				check()
				time.Sleep(2 * slow) // for an unexpected round
				check()
			})
		}
	}
}

func TestSingleBalancerStopsDuringAStart(t *testing.T) {
	const slow = 200 * time.Millisecond

	var k task
	w := &slowStarter{RunWorker: worker.NewRun(quiet, "w", "group", nil, k.run), delay: slow}
	b := worker.NewSingleBalancer(quiet, w, slow/10)

	done := b.Start(t.Context())
	time.Sleep(slow / 2)
	b.Stop(context.Background())
	<-done
	require.False(t, w.IsRunning())

	time.Sleep(2 * slow) // for an unexpected start
	require.False(t, w.IsRunning())
	require.Equal(t, int32(1), w.starts.Load())

	// it can be started again
	b.Start(t.Context())
	eventually(t, w.IsRunning, "the worker was not started again")
	b.Stop(context.Background())
	require.False(t, w.IsRunning())
}
