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
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/util/ids"
)

// PositionedConsumer is a consumer that can start from a position of the message bus.
type PositionedConsumer interface {
	projection.Consumer[ids.AggID]
	projection.Positioner
}

// Positions checks the positions of a message bus.
//
// The function publish waits for the message to be in the bus, and expire removes all the messages.
// The bus can have other partitions, which stay empty.
func Positions(
	t *testing.T,
	newConsumer func(context.Context) PositionedConsumer,
	publish func(kind string),
	expire func(),
) {
	t.Helper()

	ctx := t.Context()
	bus := newConsumer(ctx)

	// consume requires that these are the first messages, starting from the position
	consume := func(name, position string, want ...string) {
		t.Helper()
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		var mu sync.Mutex
		var got []string
		err := newConsumer(ctx).StartConsumer(ctx, nil, name, func(_ context.Context, e *sink.Message[ids.AggID], _ uint32, _ uint64) error {
			mu.Lock()
			defer mu.Unlock()
			got = append(got, e.Kind.String())
			return nil
		}, projection.WithStartPosition[ids.AggID](position))
		require.NoError(t, err)
		handled := func() []string {
			mu.Lock()
			defer mu.Unlock()
			return slices.Clone(got)
		}
		require.Eventually(t, func() bool { return len(handled()) >= len(want) }, 30*time.Second, 50*time.Millisecond, "want %v", want)
		time.Sleep(300 * time.Millisecond) // for an unexpected message to show up
		require.Equal(t, want, handled())
	}
	position := func(overlap time.Duration) string {
		t.Helper()
		p, err := bus.Position(ctx, overlap)
		require.NoError(t, err)
		require.NoError(t, bus.CheckPosition(ctx, p))
		return p
	}

	empty := position(time.Minute)
	publish("e1")
	time.Sleep(2 * time.Second)
	afterFirst := position(0)
	// there are no messages since then
	require.Equal(t, afterFirst, position(time.Second))
	publish("e2")
	// the overlap has the second but not the first
	require.Equal(t, afterFirst, position(time.Second))
	publish("e3")
	// Kafka finds a position by time, in milliseconds. In the same one, it would be before the message and not after it
	time.Sleep(10 * time.Millisecond)
	end := position(0)

	consume("first", empty, "e1", "e2", "e3")
	consume("second", afterFirst, "e2", "e3")
	// the position of a consumer that already exists is replaced
	consume("first", afterFirst, "e2", "e3")
	consume("first", empty, "e1", "e2", "e3")

	expire()
	require.NoError(t, bus.CheckPosition(ctx, end), "nothing after it was removed")
	for _, p := range []string{empty, afterFirst, "not a position"} {
		require.ErrorIs(t, bus.CheckPosition(ctx, p), projection.ErrPositionExpired)
		err := bus.StartConsumer(ctx, nil, "expired", func(context.Context, *sink.Message[ids.AggID], uint32, uint64) error {
			return nil
		}, projection.WithStartPosition[ids.AggID](p))
		require.ErrorIs(t, err, projection.ErrPositionExpired)
	}

	publish("e4")
	consume("first", end, "e4")
}

// RequireCaughtUp checks what a projection saved: the position of the message bus, and that its only split is done.
func RequireCaughtUp(t *testing.T, kvStore *MockKVStore, projectionName, topic string) {
	t.Helper()
	data := kvStore.Data()
	require.Len(t, data, 2)
	require.NotEmpty(t, data[projectionName+":"+topic+"#position"])
	token, err := projection.ParseToken(data[projectionName+":"+topic+"#1"])
	require.NoError(t, err)
	require.True(t, token.Done)
}

// EventRepository is the event store of a service.
type EventRepository interface {
	projection.EventsRepository[ids.AggID]
	eventsourcing.EsRepository[ids.AggID]
}

// slowRecorder records the versions of each aggregate, in the order of the first delivery.
type slowRecorder struct {
	recorder
	delay time.Duration

	mu       sync.Mutex
	seen     map[eventid.EventID]bool
	versions map[ids.AggID][]uint32
	catchup  int
}

func (r *slowRecorder) Handle(ctx context.Context, m projection.Message[ids.AggID]) error {
	if m.Meta.Kind == projection.MessageKindCatchup {
		select {
		case <-time.After(r.delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if m.Meta.Kind == projection.MessageKindCatchup {
		r.catchup++
	}
	if !r.seen[m.Message.ID] {
		r.seen[m.Message.ID] = true
		r.versions[m.Message.AggregateID] = append(r.versions[m.Message.AggregateID], m.Message.AggregateVersion)
	}
	return nil
}

func (r *slowRecorder) CatchUpOptions() projection.CatchUpOptions {
	return projection.CatchUpOptions{StartOffset: 2 * time.Second, BatchSize: 20, UpdateResumeInterval: 50 * time.Millisecond}
}

func (r *slowRecorder) counts() (catchup, total int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.catchup, len(r.seen)
}

// ReplayWhileWriting replays an event store that is always being written, stopping the projection in the middle.
// Every event is handled, and the versions of each aggregate are in order. The events are forwarded by the caller.
func ReplayWhileWriting(
	t *testing.T,
	logger *slog.Logger,
	topic string,
	repo EventRepository,
	subscriber func(context.Context) projection.Consumer[ids.AggID],
) {
	t.Helper()

	es, err := eventsourcing.NewEventStore[*test.Account](repo, test.NewJSONCodec())
	require.NoError(t, err)

	const (
		writers  = 4
		deposits = 80
	)
	var accounts []ids.AggID
	var wg sync.WaitGroup
	for range writers {
		acc, err := test.NewAccount("Paulo", 100)
		require.NoError(t, err)
		require.NoError(t, es.Create(t.Context(), acc))
		accounts = append(accounts, acc.GetID())
		wg.Go(func() {
			for range deposits {
				time.Sleep(50 * time.Millisecond)
				err := es.Update(t.Context(), acc.GetID(), func(a *test.Account) (*test.Account, error) {
					return a, a.Deposit(1)
				})
				if err != nil {
					t.Errorf("depositing: %v", err)
					return
				}
			}
		})
	}
	defer wg.Wait()

	proj := &slowRecorder{
		recorder: recorder{name: topic + "-handoff"},
		delay:    10 * time.Millisecond,
		seen:     map[eventid.EventID]bool{},
		versions: map[ids.AggID][]uint32{},
	}
	tokens := &MockKVStore{}
	start := func() (stop func()) {
		ctx, cancel := context.WithCancel(context.Background())
		projector := projection.Project(logger, nil, repo, subscriber(ctx), proj, tokens, 2)
		_, err := projector.Start(ctx)
		require.NoError(t, err)
		return cancel
	}

	// the first events are old enough to be read in pages
	time.Sleep(2500 * time.Millisecond)
	stop := start()
	require.Eventually(t, func() bool { catchup, _ := proj.counts(); return catchup >= 10 }, 20*time.Second, time.Millisecond)
	stop()
	time.Sleep(500 * time.Millisecond)

	stop = start()
	defer stop()
	wg.Wait()
	const total = writers * (deposits + 1)
	require.Eventually(t, func() bool { _, n := proj.counts(); return n >= total }, 60*time.Second, 50*time.Millisecond, "lost events")

	proj.mu.Lock()
	defer proj.mu.Unlock()
	for _, id := range accounts {
		require.Len(t, proj.versions[id], deposits+1)
		for i, version := range proj.versions[id] {
			require.Equal(t, uint32(i+1), version, "out of order: %v", proj.versions[id])
		}
	}
}
