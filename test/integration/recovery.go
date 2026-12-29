package integration

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/projection"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/util"
	"github.com/quintans/eventsourcing/util/ids"
)

// stuckRecorder fails to handle live events while it is stuck.
type stuckRecorder struct {
	recorder
	stuck  atomic.Bool
	failed atomic.Int32
}

func (r *stuckRecorder) Handle(ctx context.Context, m projection.Message[ids.AggID]) error {
	if m.Meta.Kind == projection.MessageKindLive && r.stuck.Load() {
		r.failed.Add(1)
		return errors.New("read model is down")
	}
	return r.recorder.Handle(ctx, m)
}

// historyPublisher saves events of an aggregate and publishes them.
func historyPublisher(t *testing.T, hist *history, sinker sink.Sinker[ids.AggID]) func() eventid.EventID {
	aggID := ids.New()
	return func() eventid.EventID {
		t.Helper()
		e := &eventsourcing.Event[ids.AggID]{
			ID:              eventid.New(),
			AggregateID:     aggID,
			AggregateIDHash: uint32(util.HashToInt(aggID.String())),
			AggregateKind:   "Account",
			Kind:            "MoneyDeposited",
			CreatedAt:       time.Now(),
		}
		hist.mu.Lock()
		hist.events = append(hist.events, e)
		hist.mu.Unlock()
		require.NoError(t, sinker.Sink(t.Context(), e, sink.Meta{ResumeToken: []byte("x")}))
		return e.ID
	}
}

// RecoverLostMessages checks that a running projection gets from the event store the messages
// that the bus removed before they were consumed. The function expire removes all the messages from the bus.
// The subscriber must not read ahead more than one message.
func RecoverLostMessages(
	t *testing.T,
	logger *slog.Logger,
	topic string,
	sinker sink.Sinker[ids.AggID],
	subscriber func(context.Context) projection.Consumer[ids.AggID],
	expire func(),
) {
	t.Helper()

	hist := &history{}
	publish := historyPublisher(t, hist, sinker)
	proj := &stuckRecorder{recorder: recorder{name: topic + "-balances", events: map[projection.MessageKind][]eventid.EventID{}}}
	projector := projection.Project(logger, nil, hist, subscriber(t.Context()), proj, &MockKVStore{}, 1)
	_, err := projector.Start(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { projector.Stop(context.Background()) })

	requireHandled := func(kind projection.MessageKind, id eventid.EventID) {
		t.Helper()
		require.Eventually(t, func() bool {
			for _, got := range proj.get(kind) {
				if got == id {
					return true
				}
			}
			return false
		}, 40*time.Second, 50*time.Millisecond, "%s was not handled as %s", id, kind)
	}

	requireHandled(projection.MessageKindLive, publish())

	proj.stuck.Store(true)
	publish()
	require.Eventually(t, func() bool { return proj.failed.Load() > 0 }, 20*time.Second, 10*time.Millisecond)
	// the client can read this one ahead, and then it stops
	publish()
	time.Sleep(time.Second)
	missed := []eventid.EventID{publish(), publish()}
	expire()
	proj.stuck.Store(false)
	for _, id := range missed {
		requireHandled(projection.MessageKindCatchup, id)
	}
	requireHandled(projection.MessageKindLive, publish())

	// when the bus removes messages that were already consumed, nothing is replayed
	time.Sleep(1500 * time.Millisecond)
	reads := hist.readCount()
	expire()
	time.Sleep(11 * time.Second) // for the periodic checks
	requireHandled(projection.MessageKindLive, publish())
	require.Equal(t, reads, hist.readCount(), "the event store must not be read again")
}

// ShareWithoutRecovering checks that the instances of a projection do not take for lost
// the messages that are consumed by the others.
func ShareWithoutRecovering(
	t *testing.T,
	logger *slog.Logger,
	topic string,
	sinker sink.Sinker[ids.AggID],
	subscriber func(context.Context) projection.Consumer[ids.AggID],
) {
	t.Helper()

	hist := &history{}
	publish := historyPublisher(t, hist, sinker)
	tokens := &MockKVStore{}
	var projs []*recorder
	for range 2 {
		proj := &recorder{name: topic + "-shared", events: map[projection.MessageKind][]eventid.EventID{}}
		projs = append(projs, proj)
		projector := projection.Project(logger, nil, hist, subscriber(t.Context()), proj, tokens, 1)
		_, err := projector.Start(t.Context())
		require.NoError(t, err)
		t.Cleanup(func() { projector.Stop(context.Background()) })
		// the second one resumes
		time.Sleep(2 * time.Second)
	}

	reads := hist.readCount()
	const total = 60
	var wg sync.WaitGroup
	wg.Go(func() {
		for range total {
			publish()
			time.Sleep(200 * time.Millisecond) // for longer than the interval of the periodic checks
		}
	})
	wg.Wait()
	count := func(p *recorder) int { return len(p.get(projection.MessageKindLive)) }
	require.Eventually(t, func() bool { return count(projs[0])+count(projs[1]) >= total }, 20*time.Second, 50*time.Millisecond)
	time.Sleep(500 * time.Millisecond)
	require.Equal(t, total, count(projs[0])+count(projs[1]))
	require.Positive(t, count(projs[0]))
	require.Positive(t, count(projs[1]))
	require.Equal(t, reads, hist.readCount(), "nothing was lost")
}
