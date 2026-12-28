package integration

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/projection"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/util"
	"github.com/quintans/eventsourcing/util/ids"
)

// history is an event store that counts how many times it was read.
type history struct {
	mu     sync.Mutex
	events []*eventsourcing.Event[ids.AggID]
	reads  int
}

func (h *history) GetEvents(_ context.Context, after, until eventid.EventID, _ int, _ store.Filter) ([]*eventsourcing.Event[ids.AggID], error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.reads++
	var out []*eventsourcing.Event[ids.AggID]
	for _, e := range h.events {
		if e.ID.Compare(after) > 0 && e.ID.Compare(until) <= 0 {
			out = append(out, e)
		}
	}
	return out, nil
}

func (h *history) readCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.reads
}

// recorder is a projection that records the IDs of the events, by the way they arrived.
type recorder struct {
	name string

	mu     sync.Mutex
	events map[projection.MessageKind][]eventid.EventID
}

func (r *recorder) Name() string { return r.name }

func (*recorder) CatchUpOptions() projection.CatchUpOptions {
	return projection.CatchUpOptions{StartOffset: 100 * time.Millisecond}
}

func (r *recorder) Handle(_ context.Context, m projection.Message[ids.AggID]) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events[m.Meta.Kind] = append(r.events[m.Meta.Kind], m.Message.ID)
	return nil
}

func (r *recorder) get(kind projection.MessageKind) []eventid.EventID {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events[kind])
}

// RestartLongAfterCatchup checks what a projection does when it is restarted long after its catchup.
//
// While the bus has everything since the last position of the projection, it continues from there.
// Otherwise it replays the event store. The function expire removes all the messages from the bus.
func RestartLongAfterCatchup(
	t *testing.T,
	logger *slog.Logger,
	topic string,
	sinker sink.Sinker[ids.AggID],
	subscriber func(context.Context) projection.Consumer[ids.AggID],
	expire func(),
) {
	t.Helper()

	aggID := ids.New()
	newEvent := func(at time.Time) *eventsourcing.Event[ids.AggID] {
		return &eventsourcing.Event[ids.AggID]{
			ID:              eventid.NewWithTime(at),
			AggregateID:     aggID,
			AggregateIDHash: uint32(util.HashToInt(aggID.String())),
			AggregateKind:   "Account",
			Kind:            "MoneyDeposited",
			CreatedAt:       at,
		}
	}
	day := 24 * time.Hour
	old := newEvent(time.Now().Add(-20 * day))
	hist := &history{events: []*eventsourcing.Event[ids.AggID]{old}}
	// publish saves the event and publishes it
	publish := func() eventid.EventID {
		e := newEvent(time.Now())
		hist.mu.Lock()
		hist.events = append(hist.events, e)
		hist.mu.Unlock()
		require.NoError(t, sinker.Sink(t.Context(), e, sink.Meta{ResumeToken: []byte("x")}))
		return e.ID
	}

	proj := &recorder{name: topic + "-balances", events: map[projection.MessageKind][]eventid.EventID{}}
	tokens := &MockKVStore{}
	key, err := projection.NewResumeKey(proj.name, topic, 1)
	require.NoError(t, err)
	start := func() (stop func()) {
		ctx, cancel := context.WithCancel(context.Background())
		projector := projection.Project(logger, nil, hist, subscriber(ctx), proj, tokens, 1)
		_, err := projector.Start(ctx)
		require.NoError(t, err)
		return func() {
			// gives time for the position to be saved in the bus
			time.Sleep(1500 * time.Millisecond)
			cancel()
			time.Sleep(time.Second)
		}
	}
	requireLive := func(expected ...eventid.EventID) {
		t.Helper()
		require.Eventually(t, func() bool { return len(proj.get(projection.MessageKindLive)) >= len(expected) }, 20*time.Second, 50*time.Millisecond)
		time.Sleep(500 * time.Millisecond) // for an unexpected event to show up
		require.Equal(t, expected, proj.get(projection.MessageKindLive))
	}
	ageCatchup := func() {
		token := projection.Token{Done: true, EventID: eventid.NewWithTime(time.Now().Add(-10 * day))}
		require.NoError(t, tokens.Put(t.Context(), key.String(), token.String()))
	}
	caughtUp := func() bool {
		v, err := tokens.Get(t.Context(), key.String())
		if err != nil {
			return false
		}
		token, err := projection.ParseToken(v)
		return err == nil && token.Done
	}

	// a new projection replays the event store and goes live
	stop := start()
	require.Eventually(t, caughtUp, 30*time.Second, 50*time.Millisecond)
	require.Equal(t, []eventid.EventID{old.ID}, proj.get(projection.MessageKindCatchup))
	first := publish()
	requireLive(first)
	stop()

	// long after, it continues from where it was, with what it missed
	ageCatchup()
	reads := hist.readCount()
	second := publish()
	stop = start()
	requireLive(first, second)
	require.Equal(t, reads, hist.readCount(), "the event store must not be replayed")
	stop()

	// stopped for so long that the bus no longer has what it missed
	third := publish()
	expire()
	// the catchup leaves the events newer than StartOffset to the bus
	time.Sleep(500 * time.Millisecond)
	stop = start()
	require.Eventually(t, func() bool {
		return slices.Contains(proj.get(projection.MessageKindCatchup), third)
	}, 30*time.Second, 50*time.Millisecond, "the missed event must come from the event store")
	require.Eventually(t, func() bool {
		v, _ := tokens.Get(t.Context(), key.String())
		token, err := projection.ParseToken(v)
		return err == nil && token.Done && time.Since(token.EventID.Time()) < day
	}, 30*time.Second, 50*time.Millisecond)

	// and it is live again
	fourth := publish()
	requireLive(first, second, fourth)
	stop()
}
