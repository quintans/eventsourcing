package projection

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/util"
)

var quiet = slog.New(slog.DiscardHandler)

// historyRepo is an event store with events from one hour ago, one millisecond apart.
type historyRepo struct {
	mu      sync.Mutex
	events  []*eventsourcing.Event[ulid.ULID]
	filters []store.Filter
	batches []int
}

func newHistoryRepo(n int) *historyRepo {
	start := time.Now().Add(-time.Hour)
	r := &historyRepo{}
	for i := range n {
		r.events = append(r.events, &eventsourcing.Event[ulid.ULID]{
			ID:              eventid.NewWithTime(start.Add(time.Duration(i) * time.Millisecond)),
			AggregateID:     ulid.Make(),
			AggregateIDHash: uint32(i),
			AggregateKind:   "Account",
			Kind:            "MoneyDeposited",
		})
	}
	return r
}

func (r *historyRepo) GetEvents(_ context.Context, after, until eventid.EventID, limit int, filter store.Filter) ([]*eventsourcing.Event[ulid.ULID], error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.filters = append(r.filters, filter)
	r.batches = append(r.batches, limit)

	var out []*eventsourcing.Event[ulid.ULID]
	for _, e := range r.events {
		if e.ID.Compare(after) <= 0 || e.ID.Compare(until) > 0 || !filter.AcceptsSplit(e.AggregateIDHash) {
			continue
		}
		out = append(out, e)
		if limit > 0 && len(out) == limit {
			break
		}
	}
	return out, nil
}

func (r *historyRepo) calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.filters)
}

// liveConsumer is a message bus subscriber that hands its handler to the test.
type liveConsumer struct {
	started   chan struct{}
	startTime *time.Time
	handler   ConsumerHandler[ulid.ULID]
	name      string
}

func newLiveConsumer() *liveConsumer {
	return &liveConsumer{started: make(chan struct{})}
}

func (*liveConsumer) Topic() string { return "accounts" }

func (c *liveConsumer) StartConsumer(_ context.Context, startTime *time.Time, name string, handler ConsumerHandler[ulid.ULID], _ ...ConsumerOption[ulid.ULID]) error {
	c.startTime = startTime
	c.handler = handler
	c.name = name
	close(c.started)
	return nil
}

func (c *liveConsumer) waitStarted(t *testing.T) {
	t.Helper()
	select {
	case <-c.started:
	case <-time.After(5 * time.Second):
		require.Fail(t, "the consumer was not started")
	}
}

// recordingProjection records the messages it handles.
type recordingProjection struct {
	options CatchUpOptions
	// failOn makes the projection fail when it handles this event
	failOn eventid.EventID

	mu       sync.Mutex
	messages []Message[ulid.ULID]
	failed   int
}

func (*recordingProjection) Name() string                     { return "balances" }
func (p *recordingProjection) CatchUpOptions() CatchUpOptions { return p.options }

func (p *recordingProjection) Handle(_ context.Context, m Message[ulid.ULID]) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if m.Message.ID == p.failOn {
		p.failed++
		return errors.New("read model is down")
	}
	p.messages = append(p.messages, m)
	return nil
}

func (p *recordingProjection) setFailOn(id eventid.EventID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failOn = id
}

func (p *recordingProjection) failures() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.failed
}

func (p *recordingProjection) handled() []Message[ulid.ULID] {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.messages)
}

// tokenStore is a key-value store in memory.
type tokenStore struct {
	mu   sync.Mutex
	data map[string]string
}

func (s *tokenStore) Get(_ context.Context, key string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[key]
	if !ok {
		return "", store.ErrResumeTokenNotFound
	}
	return v, nil
}

func (s *tokenStore) Put(_ context.Context, key, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.data == nil {
		s.data = map[string]string{}
	}
	s.data[key] = value
	return nil
}

func (s *tokenStore) token(t *testing.T, key string) (Token, bool) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[key]
	if !ok {
		return Token{}, false
	}
	token, err := ParseToken(v)
	require.NoError(t, err)
	return token, true
}

// A new projection replays the events of the event store, in splits, and then consumes the message bus.
func TestProjectReplaysTheEventStoreAndThenGoesLive(t *testing.T) {
	const splits = 3
	repo := newHistoryRepo(10)
	consumer := newLiveConsumer()
	proj := &recordingProjection{options: CatchUpOptions{
		BatchSize:      2,
		AggregateKinds: []eventsourcing.Kind{"Account"},
	}}
	tokens := &tokenStore{}

	projector := Project(quiet, nil, repo, consumer, proj, tokens, splits)
	ok, err := projector.Start(t.Context())
	require.NoError(t, err)
	require.True(t, ok)
	t.Cleanup(func() { projector.Stop(context.Background()) })

	consumer.waitStarted(t)

	// every event was replayed once, by the split of its aggregate, in order within the split
	handled := proj.handled()
	require.Len(t, handled, len(repo.events))
	last := map[uint32]eventid.EventID{}
	seen := map[eventid.EventID]bool{}
	for _, m := range handled {
		require.Equal(t, MessageKindCatchup, m.Meta.Kind)
		require.Equal(t, "balances:accounts", m.Meta.Name)
		require.False(t, seen[m.Message.ID], "event replayed twice")
		seen[m.Message.ID] = true

		var hash uint32
		for i, e := range repo.events {
			if e.ID == m.Message.ID {
				hash = uint32(i)
			}
		}
		require.Equal(t, util.CalcPartition(hash, splits), m.Meta.Partition)
		require.Positive(t, m.Message.ID.Compare(last[m.Meta.Partition]), "out of order within a split")
		last[m.Meta.Partition] = m.Message.ID
	}

	// the event store was queried with the options of the projection
	repo.mu.Lock()
	for k, f := range repo.filters {
		require.Equal(t, []eventsourcing.Kind{"Account"}, f.AggregateKinds)
		require.Equal(t, uint32(splits), f.Splits)
		require.Len(t, f.SplitIDs, 1)
		require.Equal(t, 2, repo.batches[k])
	}
	repo.mu.Unlock()

	// the bus is consumed from before the end of the replay, so that nothing is missed in between
	require.NotNil(t, consumer.startTime)
	require.WithinDuration(t, time.Now().Add(-2*time.Minute), *consumer.startTime, 10*time.Second)
	require.Equal(t, "balances", consumer.name)

	// every split is marked as done
	require.Eventually(t, func() bool {
		for split := 1; split <= splits; split++ {
			key, err := NewResumeKey("balances", "accounts", uint32(split))
			require.NoError(t, err)
			token, ok := tokens.token(t, key.String())
			if !ok || !token.Done {
				return false
			}
		}
		return true
	}, 5*time.Second, 10*time.Millisecond, "the splits were not marked as done")

	// live messages reach the projection with their partition and sequence
	live := &sink.Message[ulid.ULID]{ID: eventid.New(), AggregateID: ulid.Make()}
	require.NoError(t, consumer.handler(t.Context(), live, 2, 77))
	handled = proj.handled()
	got := handled[len(handled)-1]
	require.Equal(t, Meta{Name: "balances:accounts", Kind: MessageKindLive, Partition: 2, Sequence: 77}, got.Meta)
	require.Equal(t, live, got.Message)
}

// A projection that was live a moment ago goes straight to the message bus.
func TestProjectSkipsTheReplayWhenItIsUpToDate(t *testing.T) {
	repo := newHistoryRepo(5)
	consumer := newLiveConsumer()
	proj := &recordingProjection{}
	tokens := &tokenStore{}
	for split := 1; split <= 2; split++ {
		key, err := NewResumeKey("balances", "accounts", uint32(split))
		require.NoError(t, err)
		require.NoError(t, tokens.Put(t.Context(), key.String(), Token{Done: true, EventID: eventid.New()}.String()))
	}

	projector := Project(quiet, nil, repo, consumer, proj, tokens, 2)
	_, err := projector.Start(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { projector.Stop(context.Background()) })

	consumer.waitStarted(t)
	require.Nil(t, consumer.startTime, "the consumer should continue from where it was")
	require.Zero(t, repo.calls())
	require.Empty(t, proj.handled())
}

// resumableConsumer knows if the message bus still has everything since the last position.
type resumableConsumer struct {
	*liveConsumer
	resumable bool
	err       error
}

func (c resumableConsumer) CanResume(_ context.Context, name string) (bool, error) {
	if name != "balances" {
		return false, errors.New("unexpected projection " + name)
	}
	return c.resumable, c.err
}

// The message bus is what decides if a projection has to catchup again, not the time since the last catchup.
func TestProjectAsksTheMessageBusIfItCanResume(t *testing.T) {
	const window = 30 * time.Minute // the events are from one hour ago
	for name, tc := range map[string]struct {
		caughtUp  time.Duration
		resumable bool
		err       error
		replayed  int
		started   bool
	}{
		"an old catchup is not repeated":              {caughtUp: time.Hour, resumable: true, started: true},
		"a recent catchup is not enough":              {caughtUp: 10 * time.Minute, started: true},
		"the missed events come from the event store": {caughtUp: 2 * time.Hour, replayed: 3, started: true},
		"it does not guess":                           {caughtUp: time.Hour, err: errors.New("bus is down")},
	} {
		t.Run(name, func(t *testing.T) {
			repo := newHistoryRepo(3)
			consumer := newLiveConsumer()
			proj := &recordingProjection{options: CatchUpOptions{CatchUpWindow: window}}
			tokens := &tokenStore{}
			key, err := NewResumeKey("balances", "accounts", 1)
			require.NoError(t, err)
			done := Token{Done: true, EventID: eventid.NewWithTime(time.Now().Add(-tc.caughtUp))}
			require.NoError(t, tokens.Put(t.Context(), key.String(), done.String()))

			projector := Project(quiet, nil, repo, resumableConsumer{consumer, tc.resumable, tc.err}, proj, tokens, 1)
			_, err = projector.Start(t.Context())
			require.NoError(t, err)
			t.Cleanup(func() { projector.Stop(context.Background()) })

			if !tc.started {
				// it keeps asking
				time.Sleep(300 * time.Millisecond)
				require.True(t, projector.IsRunning())
				require.Zero(t, repo.calls())
				select {
				case <-consumer.started:
					require.Fail(t, "the consumer must not start")
				default:
				}
				return
			}
			consumer.waitStarted(t)
			require.Len(t, proj.handled(), tc.replayed)
			require.Equal(t, tc.resumable, consumer.startTime == nil, "only a resumed consumer continues from where it was")
			require.Equal(t, tc.resumable, repo.calls() == 0)
		})
	}
}

// A projection that was stopped for longer than the catchup window replays what it missed,
// if the consumer cannot tell whether the message bus still has it.
func TestProjectReplaysAfterBeingStoppedForTooLong(t *testing.T) {
	repo := newHistoryRepo(6)
	consumer := newLiveConsumer()
	proj := &recordingProjection{options: CatchUpOptions{CatchUpWindow: time.Minute}}
	tokens := &tokenStore{}
	// it had processed the first 4 events, one hour ago
	key, err := NewResumeKey("balances", "accounts", 1)
	require.NoError(t, err)
	require.NoError(t, tokens.Put(t.Context(), key.String(), Token{Done: true, EventID: repo.events[3].ID}.String()))

	projector := Project(quiet, nil, repo, consumer, proj, tokens, 1)
	_, err = projector.Start(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { projector.Stop(context.Background()) })

	consumer.waitStarted(t)
	handled := proj.handled()
	require.Len(t, handled, 2)
	require.Equal(t, repo.events[4].ID, handled[0].Message.ID)
	require.Equal(t, repo.events[5].ID, handled[1].Message.ID)
}

// An event that fails is tried again, and the ones after it wait.
func TestProjectRetriesTheHandlerDuringTheReplay(t *testing.T) {
	repo := newHistoryRepo(5)
	consumer := newLiveConsumer()
	proj := &recordingProjection{failOn: repo.events[3].ID}

	projector := Project(quiet, nil, repo, consumer, proj, &tokenStore{}, 1)
	_, err := projector.Start(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { projector.Stop(context.Background()) })

	require.Eventually(t, func() bool { return proj.failures() >= 2 }, 5*time.Second, 10*time.Millisecond)
	require.True(t, projector.IsRunning())
	require.Len(t, proj.handled(), 3)
	select {
	case <-consumer.started:
		require.Fail(t, "the consumer must not start before the replay ends")
	default:
	}

	proj.setFailOn(eventid.Zero)
	consumer.waitStarted(t)

	var got, want []eventid.EventID
	for _, m := range proj.handled() {
		got = append(got, m.Message.ID)
	}
	for _, e := range repo.events {
		want = append(want, e.ID)
	}
	require.Equal(t, want, got)
}

// If the worker is stopped while an event is failing, the next start resumes from the last saved position.
func TestProjectStoppedWhileTheHandlerFails(t *testing.T) {
	repo := newHistoryRepo(5)
	consumer := newLiveConsumer()
	proj := &recordingProjection{failOn: repo.events[3].ID}
	tokens := &tokenStore{}

	projector := Project(quiet, nil, repo, consumer, proj, tokens, 1)
	_, err := projector.Start(t.Context())
	require.NoError(t, err)
	require.Eventually(t, func() bool { return proj.failures() > 0 }, 5*time.Second, 10*time.Millisecond)
	projector.Stop(context.Background())

	// it stops trying, and does not go live
	var failures int
	require.Eventually(t, func() bool {
		before := failures
		failures = proj.failures()
		return before == failures
	}, 5*time.Second, 500*time.Millisecond)
	select {
	case <-consumer.started:
		require.Fail(t, "the consumer must not start after an interrupted replay")
	default:
	}
	require.Len(t, proj.handled(), 3)

	// the position of the first event was saved, so the next start does not replay it
	key, err := NewResumeKey("balances", "accounts", 1)
	require.NoError(t, err)
	token, ok := tokens.token(t, key.String())
	require.True(t, ok)
	require.False(t, token.Done)
	require.Equal(t, repo.events[0].ID, token.EventID)

	proj.setFailOn(eventid.Zero)
	_, err = projector.Start(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { projector.Stop(context.Background()) })
	consumer.waitStarted(t)

	handled := proj.handled()[3:]
	require.Len(t, handled, 4)
	require.Equal(t, repo.events[1].ID, handled[0].Message.ID)
}

func TestProjectNeedsAtLeastOneSplit(t *testing.T) {
	projector := Project(quiet, nil, newHistoryRepo(1), newLiveConsumer(), &recordingProjection{}, &tokenStore{}, 0)
	_, err := projector.Start(t.Context())
	require.NoError(t, err)
	require.Eventually(t, func() bool { return !projector.IsRunning() }, 5*time.Second, 10*time.Millisecond)
}

func TestPartitionedWorkers(t *testing.T) {
	var keys []string
	factory := func(_ context.Context, key ResumeKey) Consumer[ulid.ULID] {
		keys = append(keys, key.String())
		require.Equal(t, "accounts", key.Topic())
		require.Equal(t, "balances", key.Projection())
		return newLiveConsumer()
	}

	workers, err := PartitionedWorkers(t.Context(), quiet, nil, factory, "accounts", 3, newHistoryRepo(0), &recordingProjection{}, 1, &tokenStore{})
	require.NoError(t, err)
	// one worker for each partition of the topic
	require.Len(t, workers, 3)
	require.Equal(t, []string{"balances:accounts#1", "balances:accounts#2", "balances:accounts#3"}, keys)
	for _, w := range workers {
		require.Equal(t, "balances-accounts", w.Name())
		require.Equal(t, "balances", w.Group())
	}
}

func TestResumeKey(t *testing.T) {
	_, err := NewResumeKey("", "topic", 1)
	require.Error(t, err)
	_, err = NewResumeKey("proj", "topic", 0)
	require.Error(t, err, "partitions start at 1")

	key, err := NewResumeKey("proj", "topic", 2)
	require.NoError(t, err)
	require.Equal(t, "proj:topic#2", key.String())
	require.Equal(t, uint32(2), key.Partition())
}

func TestToken(t *testing.T) {
	token := Token{Done: true, EventID: eventid.New()}
	parsed, err := ParseToken(token.String())
	require.NoError(t, err)
	require.Equal(t, token, parsed)
	require.False(t, parsed.IsEmpty())

	// a token without an event, as when nothing was replayed yet
	parsed, err = ParseToken(Token{}.String())
	require.NoError(t, err)
	require.True(t, parsed.IsEmpty())
	require.False(t, parsed.Done)

	parsed, err = ParseToken("")
	require.NoError(t, err)
	require.True(t, parsed.IsEmpty())

	_, err = ParseToken("not json")
	require.Error(t, err)
}

func TestPlayer(t *testing.T) {
	repo := newHistoryRepo(7)
	until := eventid.NewWithTime(time.Now())

	var replayed []eventid.EventID
	handler := func(_ context.Context, m *sink.Message[ulid.ULID]) error {
		replayed = append(replayed, m.ID)
		return nil
	}

	// all the events, in pages
	player := NewPlayer(repo, WithBatchSize[ulid.ULID](3))
	last, count, err := player.Replay(t.Context(), handler, eventid.Zero, until)
	require.NoError(t, err)
	require.Equal(t, int64(7), count)
	require.Equal(t, repo.events[6].ID, last)
	require.Len(t, replayed, 7)
	require.Equal(t, []int{3, 3, 3}, repo.batches)

	// from a position, with the filter given to the event store
	replayed = nil
	repo.filters = nil
	last, count, err = player.Replay(t.Context(), handler, repo.events[4].ID, until, store.WithAggregateKinds("Account"))
	require.NoError(t, err)
	require.Equal(t, int64(2), count)
	require.Equal(t, repo.events[6].ID, last)
	require.Equal(t, []eventid.EventID{repo.events[5].ID, repo.events[6].ID}, replayed)
	require.Equal(t, []eventsourcing.Kind{"Account"}, repo.filters[0].AggregateKinds)

	// nothing to replay keeps the position
	last, count, err = player.Replay(t.Context(), handler, repo.events[6].ID, until)
	require.NoError(t, err)
	require.Zero(t, count)
	require.Equal(t, repo.events[6].ID, last)

	// a custom filter decides what is handled
	replayed = nil
	odd := false
	player = NewPlayer(repo, WithCustomFilter(func(*eventsourcing.Event[ulid.ULID]) bool {
		odd = !odd
		return odd
	}))
	_, _, err = player.Replay(t.Context(), handler, eventid.Zero, until)
	require.NoError(t, err)
	require.Len(t, replayed, 4)

	// a failing handler stops the replay
	failure := errors.New("boom")
	_, _, err = NewPlayer(repo).Replay(t.Context(), func(context.Context, *sink.Message[ulid.ULID]) error { return failure }, eventid.Zero, until)
	require.ErrorIs(t, err, failure)

	// and so does a cancelled context
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err = NewPlayer(repo).Replay(ctx, handler, eventid.Zero, until)
	require.ErrorIs(t, err, context.Canceled)
}

func TestEventConversions(t *testing.T) {
	e := &eventsourcing.Event[ulid.ULID]{
		ID:               eventid.New(),
		AggregateID:      ulid.Make(),
		AggregateVersion: 3,
		AggregateKind:    "Account",
		Kind:             "MoneyDeposited",
		Body:             []byte("{}"),
		Discriminator:    eventsourcing.Discriminator{"tenant": "a"},
		CreatedAt:        time.Now(),
	}
	fromEvent := FromEvent(e)
	fromMessage := FromMessage(sink.ToMessage(e))
	require.Equal(t, fromEvent, fromMessage)
	require.Equal(t, e.ID, fromEvent.ID)
	require.Equal(t, e.AggregateID, fromEvent.AggregateID)
	require.Equal(t, e.Discriminator, fromEvent.Discriminator)
}
