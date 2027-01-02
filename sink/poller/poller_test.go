package poller_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/encoding"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/sink/poller"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/util/ids"
)

var quiet = slog.New(slog.DiscardHandler)

// outbox is an outbox in memory.
type outbox struct {
	mu      sync.Mutex
	pending []*eventsourcing.Event[ids.AggID]
	// failures is the number of calls to PendingEvents that fail
	failures  int
	calls     int
	callTimes []time.Time
	limits    []int
	filters   []store.Filter
}

func (o *outbox) PendingEvents(_ context.Context, batchSize int, filter store.Filter) ([]*eventsourcing.Event[ids.AggID], error) {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.calls++
	o.callTimes = append(o.callTimes, time.Now())
	o.limits = append(o.limits, batchSize)
	o.filters = append(o.filters, filter)
	if o.failures > 0 {
		o.failures--
		return nil, errors.New("database is down")
	}
	n := min(batchSize, len(o.pending))
	return append([]*eventsourcing.Event[ids.AggID]{}, o.pending[:n]...), nil
}

func (o *outbox) AfterSink(_ context.Context, id eventid.EventID) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	for k, e := range o.pending {
		if e.ID == id {
			o.pending = append(o.pending[:k], o.pending[k+1:]...)
			return nil
		}
	}
	return errors.New("not in the outbox")
}

func (o *outbox) size() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.pending)
}

func (o *outbox) callCount() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.calls
}

// recorder is a sink that records what it receives.
type recorder struct {
	mu     sync.Mutex
	events []eventid.EventID
	// fail makes the sink fail for this event
	fail eventid.EventID
}

func (r *recorder) Sink(_ context.Context, e *eventsourcing.Event[ids.AggID], _ sink.Meta) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if e.ID == r.fail {
		return errors.New("message bus is down")
	}
	r.events = append(r.events, e.ID)
	return nil
}

func (r *recorder) ResumeTokens(context.Context, func(encoding.Base64) error) error { return nil }
func (r *recorder) Close()                                                          {}

func (r *recorder) received() []eventid.EventID {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]eventid.EventID{}, r.events...)
}

func newEvents(n int) []*eventsourcing.Event[ids.AggID] {
	events := make([]*eventsourcing.Event[ids.AggID], n)
	for k := range events {
		events[k] = &eventsourcing.Event[ids.AggID]{ID: eventid.New(), AggregateID: ids.New()}
	}
	return events
}

func eventIDs(events []*eventsourcing.Event[ids.AggID]) []eventid.EventID {
	out := make([]eventid.EventID, len(events))
	for k, e := range events {
		out[k] = e.ID
	}
	return out
}

// feed runs the poller until the condition is met.
func feed(t *testing.T, p poller.Poller[ids.AggID], sinker sink.Sinker[ids.AggID], condition func() bool) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- p.Feed(ctx, sinker) }()

	ok := false
	deadline := time.Now().Add(3 * time.Second)
	for !ok && time.Now().Before(deadline) {
		ok = condition()
		time.Sleep(time.Millisecond)
	}
	cancel()
	require.NoError(t, <-done)
	require.True(t, ok, "condition never met")
}

func TestPollerForwardsInOrderAndEmptiesTheOutbox(t *testing.T) {
	events := newEvents(7)
	box := &outbox{pending: append([]*eventsourcing.Event[ids.AggID]{}, events...)}
	sinker := &recorder{}

	p := poller.New(quiet, box,
		poller.WithLimit[ids.AggID](3),
		poller.WithPollInterval[ids.AggID](time.Millisecond),
	)
	feed(t, p, sinker, func() bool { return box.size() == 0 })

	require.Equal(t, eventIDs(events), sinker.received())
	require.Equal(t, 3, box.limits[0], "the outbox is read in batches of the limit")
}

func TestPollerPassesItsFilterToTheOutbox(t *testing.T) {
	box := &outbox{}
	p := poller.New(quiet, box,
		poller.WithPollInterval[ids.AggID](time.Millisecond),
		poller.WithAggregateKinds[ids.AggID]("account"),
		poller.WithDiscriminatorKV[ids.AggID]("tenant", "a", "b"),
		poller.WithSplits[ids.AggID](4, []uint32{1, 2}),
	)
	feed(t, p, &recorder{}, func() bool { return box.callCount() > 0 })

	require.Equal(t, store.Filter{
		AggregateKinds: []eventsourcing.Kind{"account"},
		Discriminator:  store.DiscriminatorFilter{{Key: "tenant", Values: []string{"a", "b"}}},
		Splits:         4,
		SplitIDs:       []uint32{1, 2},
	}, box.filters[0])

	// the whole discriminator filter can be given at once
	box = &outbox{}
	filter := store.DiscriminatorFilter{{Key: "region", Values: []string{"eu"}}}
	p = poller.New(quiet, box, poller.WithPollInterval[ids.AggID](time.Millisecond), poller.WithDiscriminator[ids.AggID](filter))
	feed(t, p, &recorder{}, func() bool { return box.callCount() > 0 })
	require.Equal(t, filter, box.filters[0].Discriminator)
}

// An event that cannot be forwarded stays in the outbox, holding back the ones after it, to keep the order.
func TestPollerKeepsAnEventThatCouldNotBeForwarded(t *testing.T) {
	events := newEvents(3)
	box := &outbox{pending: append([]*eventsourcing.Event[ids.AggID]{}, events...)}
	sinker := &recorder{fail: events[1].ID}

	p := poller.New(quiet, box, poller.WithPollInterval[ids.AggID](time.Millisecond))
	feed(t, p, sinker, func() bool { return box.size() == 2 })

	require.Equal(t, eventIDs(events[:1]), sinker.received())
	require.Equal(t, eventIDs(events[1:]), eventIDs(box.pending))
}

func TestPollerBacksOffOnFailureAndRecovers(t *testing.T) {
	events := newEvents(2)
	box := &outbox{pending: append([]*eventsourcing.Event[ids.AggID]{}, events...), failures: 1_000_000}
	sinker := &recorder{}

	p := poller.New(quiet, box, poller.WithPollInterval[ids.AggID](time.Millisecond))

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- p.Feed(ctx, sinker) }()

	// while the outbox fails, the poller must wait between attempts instead of spinning
	time.Sleep(500 * time.Millisecond)
	require.LessOrEqual(t, box.callCount(), 3, "the poller is not backing off")

	// it recovers once the outbox is back
	box.mu.Lock()
	box.failures = 0
	box.mu.Unlock()
	require.Eventually(t, func() bool { return box.size() == 0 }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, eventIDs(events), sinker.received())

	cancel()
	require.NoError(t, <-done)
}

// The outbox is polled less and less while it is empty, and at the shortest interval again once it has events.
func TestPollerAdaptsItsIntervalToTheOutbox(t *testing.T) {
	const ms = time.Millisecond

	tests := []struct {
		name    string
		options []poller.Option[ids.AggID]
		// idle are the waits between the polls of an empty outbox
		idle []time.Duration
		// active is the wait after events are found, and next the one after the outbox is found empty again
		active, next time.Duration
	}{
		{
			name:   "default",
			idle:   []time.Duration{400 * ms, 800 * ms, 1600 * ms, 2000 * ms, 2000 * ms},
			active: 200 * ms,
			next:   400 * ms,
		},
		{
			name: "custom",
			options: []poller.Option[ids.AggID]{
				poller.WithPollInterval[ids.AggID](100 * ms),
				poller.WithMaxPollInterval[ids.AggID](300 * ms),
			},
			idle:   []time.Duration{200 * ms, 300 * ms, 300 * ms},
			active: 100 * ms,
			next:   200 * ms,
		},
		{
			name: "fixed when the maximum is not greater than the interval",
			options: []poller.Option[ids.AggID]{
				poller.WithPollInterval[ids.AggID](5 * time.Second),
			},
			idle:   []time.Duration{5 * time.Second, 5 * time.Second},
			active: 5 * time.Second,
			next:   5 * time.Second,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				box := &outbox{}
				sinker := &recorder{}
				p := poller.New(quiet, box, tt.options...)

				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan error, 1)
				go func() { done <- p.Feed(ctx, sinker) }()

				synctest.Wait()
				require.Equal(t, 1, box.callCount(), "the first poll does not wait")
				for k, wait := range tt.idle {
					time.Sleep(wait)
					synctest.Wait()
					require.Equal(t, k+2, box.callCount())
				}

				events := newEvents(1)
				box.mu.Lock()
				box.pending = append(box.pending, events...)
				box.callTimes = nil
				box.mu.Unlock()

				time.Sleep(tt.idle[len(tt.idle)-1] + tt.active + tt.next)
				synctest.Wait()
				require.Equal(t, eventIDs(events), sinker.received())

				// the first two are the poll that finds the event and the one that finds the outbox drained
				box.mu.Lock()
				times := box.callTimes
				box.mu.Unlock()
				require.Len(t, times, 4)
				require.Equal(t, tt.active, times[2].Sub(times[1]))
				require.Equal(t, tt.next, times[3].Sub(times[2]))

				cancel()
				require.NoError(t, <-done)
			})
		})
	}
}
