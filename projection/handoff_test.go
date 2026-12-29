package projection

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/store"
)

const (
	positionKey = "balances:accounts#position"
	tokenKey    = "balances:accounts#1"
)

// virtualTime runs the test with a clock that only advances when everything is waiting.
func virtualTime(t *testing.T, test func(t *testing.T)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		// it starts in 2000, and the IDs of the workers need a date after 2016
		time.Sleep(time.Until(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)))
		test(t)
	})
}

// elapse advances the clock and waits for what was due, so that the test can read the results.
func elapse(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

// writtenRepo is an event store where the events become visible in any order.
type writtenRepo struct {
	mu     sync.Mutex
	events []*eventsourcing.Event[ulid.ULID]
	// onRead is called before each query
	onRead func(after eventid.EventID) error
}

func (r *writtenRepo) commit(events ...*eventsourcing.Event[ulid.ULID]) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, events...)
	slices.SortFunc(r.events, func(a, b *eventsourcing.Event[ulid.ULID]) int { return a.ID.Compare(b.ID) })
}

func (r *writtenRepo) GetEvents(_ context.Context, after, until eventid.EventID, limit int, filter store.Filter) ([]*eventsourcing.Event[ulid.ULID], error) {
	r.mu.Lock()
	onRead := r.onRead
	r.mu.Unlock()
	if onRead != nil {
		if err := onRead(after); err != nil {
			return nil, err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()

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

type busMessage struct {
	at    time.Time
	event *eventsourcing.Event[ulid.ULID]
}

// fakeBus is a message bus with one partition, that keeps the position of its only consumer.
type fakeBus struct {
	mu        sync.Mutex
	messages  []busMessage
	first     int // the ones before were removed
	committed int // next message to consume, or -1
	starts    int
	// onStart is called before starting the consumer
	onStart func()
}

func newFakeBus() *fakeBus { return &fakeBus{committed: -1} }

func (*fakeBus) Topic() string { return "accounts" }

// publish adds a message, with the time of the clock of the forwarder.
func (b *fakeBus) publish(at time.Time, events ...*eventsourcing.Event[ulid.ULID]) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, e := range events {
		b.messages = append(b.messages, busMessage{at: at, event: e})
	}
}

// expire removes the messages from before the given time.
func (b *fakeBus) expire(before time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for b.first < len(b.messages) && b.messages[b.first].at.Before(before) {
		b.first++
	}
}

func (b *fakeBus) since(at time.Time) int {
	for i := b.first; i < len(b.messages); i++ {
		if !b.messages[i].at.Before(at) {
			return i
		}
	}
	return len(b.messages)
}

func (b *fakeBus) Position(_ context.Context, overlap time.Duration) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strconv.Itoa(b.since(time.Now().Add(-overlap))), nil
}

func (b *fakeBus) CheckPosition(_ context.Context, position string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.check(position)
}

func (b *fakeBus) check(position string) error {
	next, err := strconv.Atoi(position)
	if err != nil || next < b.first || next > len(b.messages) {
		return fmt.Errorf("position %s: %w", position, ErrPositionExpired)
	}
	return nil
}

func (b *fakeBus) CanResume(context.Context, string) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.committed >= b.first, nil
}

func (b *fakeBus) End(context.Context) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strconv.Itoa(len(b.messages)), nil
}

func (b *fakeBus) Consumed(_ context.Context, _, end string) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	next, err := strconv.Atoi(end)
	return b.committed >= next, err
}

func (b *fakeBus) StartConsumer(ctx context.Context, startTime *time.Time, _ string, handler ConsumerHandler[ulid.ULID], options ...ConsumerOption[ulid.ULID]) error {
	var opts ConsumerOptions[ulid.ULID]
	for _, o := range options {
		o(&opts)
	}
	if b.onStart != nil {
		b.onStart()
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	b.starts++
	switch {
	case opts.StartPosition != "":
		if err := b.check(opts.StartPosition); err != nil {
			return err
		}
		b.committed, _ = strconv.Atoi(opts.StartPosition)
	case startTime != nil:
		b.committed = b.since(*startTime)
	}

	go func() {
		for ctx.Err() == nil {
			b.mu.Lock()
			if b.committed < b.first {
				b.mu.Unlock()
				opts.Lost(ErrMessagesLost)
				return
			}
			var next *eventsourcing.Event[ulid.ULID]
			if b.committed < len(b.messages) {
				next = b.messages[b.committed].event
			}
			b.mu.Unlock()
			if next == nil || handler(ctx, sink.ToMessage(next), 1, 1) != nil {
				select {
				case <-time.After(500 * time.Millisecond):
				case <-ctx.Done():
				}
				continue
			}
			b.mu.Lock()
			b.committed++
			b.mu.Unlock()
		}
	}()
	return nil
}

func eventAt(at time.Time) *eventsourcing.Event[ulid.ULID] {
	return &eventsourcing.Event[ulid.ULID]{ID: eventid.NewWithTime(at), AggregateID: ulid.Make(), Kind: "MoneyDeposited"}
}

// handoffFixture runs a projection with a virtual clock.
type handoffFixture struct {
	t      *testing.T
	repo   *writtenRepo
	bus    *fakeBus
	proj   *recordingProjection
	tokens *tokenStore
}

func newHandoffFixture(t *testing.T) *handoffFixture {
	t.Helper()
	return &handoffFixture{t: t, repo: &writtenRepo{}, bus: newFakeBus(), proj: &recordingProjection{}, tokens: &tokenStore{}}
}

func (f *handoffFixture) start() (stop func()) {
	f.t.Helper()
	projector := Project(quiet, nil, f.repo, f.bus, f.proj, f.tokens, 1)
	_, err := projector.Start(f.t.Context())
	require.NoError(f.t, err)
	return func() {
		projector.Stop(context.Background())
		elapse(time.Second)
	}
}

func (f *handoffFixture) requireHandled(kind MessageKind, e *eventsourcing.Event[ulid.ULID]) {
	f.t.Helper()
	for _, m := range f.proj.handled() {
		if m.Message.ID == e.ID && m.Meta.Kind == kind {
			return
		}
	}
	require.Failf(f.t, "lost event", "%s was not handled as %s", e.ID, kind)
}

func (f *handoffFixture) requireDone() {
	f.t.Helper()
	token, ok := f.tokens.token(f.t, tokenKey)
	require.True(f.t, ok)
	require.True(f.t, token.Done)
}

func TestHandoffDoesNotDependOnTheClocks(t *testing.T) {
	for name, tc := range map[string]struct{ id, published time.Duration }{
		"the clock of a writer is ahead":         {id: 2 * time.Minute, published: -3 * time.Minute},
		"the clock of the forwarder is behind":   {id: -30 * time.Second, published: -5*time.Minute - 30*time.Second},
		"the clock of the forwarder is ahead":    {id: -30 * time.Second, published: 5 * time.Minute},
		"the event was saved before the overlap": {id: -90 * time.Second, published: -90 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			virtualTime(t, func(t *testing.T) {
				f := newHandoffFixture(t)
				e := eventAt(time.Now().Add(tc.id))
				f.repo.commit(e)
				f.bus.publish(time.Now().Add(tc.published), e)

				defer f.start()()
				elapse(5 * time.Second)
				f.requireHandled(MessageKindCatchup, e)
				f.requireDone()

				live := eventAt(time.Now())
				f.bus.publish(time.Now(), live)
				elapse(time.Second)
				f.requireHandled(MessageKindLive, live)
			})
		})
	}
}

// An event that is published before other sessions can read it is not missed.
func TestHandoffOverlapsTheEndOfTheBus(t *testing.T) {
	virtualTime(t, func(t *testing.T) {
		f := newHandoffFixture(t)
		e := eventAt(time.Now())
		f.bus.publish(time.Now(), e)
		elapse(50 * time.Second)

		defer f.start()()
		elapse(5 * time.Second)
		f.requireHandled(MessageKindLive, e)
	})
}

// interrupt stops the replay of 5 events in the 4th one, and returns the saved progress.
func (f *handoffFixture) interrupt() Token {
	f.t.Helper()
	for i := range 5 {
		f.repo.commit(eventAt(time.Now().Add(-time.Hour + time.Duration(i)*5*time.Minute)))
	}
	f.repo.onRead = func(eventid.EventID) error {
		_, err := f.tokens.Get(context.Background(), positionKey)
		require.NoError(f.t, err, "the position must be saved before reading the event store")
		return nil
	}
	f.proj.setFailOn(f.repo.events[3].ID)
	stop := f.start()
	elapse(time.Minute)
	stop()
	require.NotZero(f.t, f.proj.failures())
	require.Zero(f.t, f.bus.starts)
	f.proj.setFailOn(eventid.Zero)

	token, ok := f.tokens.token(f.t, tokenKey)
	require.True(f.t, ok)
	require.False(f.t, token.Done)
	require.False(f.t, token.EventID.IsZero())
	return token
}

// readsAfter records from where the event store is read.
func (f *handoffFixture) readsAfter() *[]eventid.EventID {
	reads := &[]eventid.EventID{}
	f.repo.mu.Lock()
	defer f.repo.mu.Unlock()
	f.repo.onRead = func(after eventid.EventID) error {
		*reads = append(*reads, after)
		return nil
	}
	return reads
}

// After an interruption, the replay continues exactly from its progress and the bus from the first position.
func TestHandoffContinuesAnInterruptedReplay(t *testing.T) {
	virtualTime(t, func(t *testing.T) {
		f := newHandoffFixture(t)
		f.bus.publish(time.Now().Add(-time.Hour), eventAt(time.Now().Add(-time.Hour)))
		progress := f.interrupt()
		position, err := f.tokens.Get(t.Context(), positionKey)
		require.NoError(t, err)
		require.Equal(t, "1", position)

		// a transaction that took hours is committed when the replay is already after its ID
		late := eventAt(progress.EventID.Time().Add(-10 * time.Minute))
		f.repo.commit(late)
		f.bus.publish(time.Now(), late)
		elapse(3 * time.Hour)

		reads := f.readsAfter()
		defer f.start()()
		elapse(5 * time.Second)
		require.Equal(t, progress.EventID, (*reads)[0])
		f.requireHandled(MessageKindLive, late)
		f.requireDone()
		after, err := f.tokens.Get(t.Context(), positionKey)
		require.NoError(t, err)
		require.Equal(t, position, after)
	})
}

// If the bus no longer has the first position, the replay goes back, also if it is interrupted again right after it.
func TestHandoffGoesBackIfThePositionExpires(t *testing.T) {
	virtualTime(t, func(t *testing.T) {
		f := newHandoffFixture(t)
		progress := f.interrupt()
		late := eventAt(progress.EventID.Time().Add(-30 * time.Second))
		f.repo.commit(late)
		f.bus.publish(time.Now(), late)
		elapse(3 * time.Hour)
		f.bus.expire(time.Now())

		// it is interrupted before reading anything
		f.repo.onRead = func(eventid.EventID) error { return errors.New("database is down") }
		stop := f.start()
		elapse(time.Minute)
		stop()
		position, err := f.tokens.Get(t.Context(), positionKey)
		require.NoError(t, err)
		require.Equal(t, "1", position)

		reads := f.readsAfter()
		defer f.start()()
		elapse(5 * time.Second)
		require.Equal(t, progress.EventID.Time().Add(-time.Minute), (*reads)[0].Time())
		f.requireHandled(MessageKindCatchup, late)
		f.requireDone()
	})
}

// The bus can also remove the messages while the event store is being replayed.
func TestHandoffPositionExpiresDuringTheReplay(t *testing.T) {
	virtualTime(t, func(t *testing.T) {
		f := newHandoffFixture(t)
		f.repo.commit(eventAt(time.Now().Add(-time.Hour)))
		// committed after being replayed, with an ID from 30 seconds before the end of the pages
		late := eventAt(time.Now().Add(-90 * time.Second))
		f.bus.onStart = func() {
			f.bus.onStart = nil
			f.repo.commit(late)
			f.bus.publish(time.Now(), late)
			f.bus.expire(time.Now().Add(time.Second))
		}

		defer f.start()()
		elapse(5 * time.Second)
		require.Equal(t, 2, f.bus.starts)
		f.requireHandled(MessageKindCatchup, late)
		f.requireDone()
	})
}

// A version that is committed late is not handled after the next one, even if the replay is already after its ID.
func TestHandoffKeepsTheOrderOfTheVersions(t *testing.T) {
	virtualTime(t, func(t *testing.T) {
		f := newHandoffFixture(t)
		first, second := eventAt(time.Now().Add(-10*time.Second)), eventAt(time.Now().Add(time.Second))
		reads := 0
		f.repo.onRead = func(eventid.EventID) error {
			reads++
			if reads == 2 { // after the pages
				f.repo.commit(first, second)
				f.bus.publish(time.Now(), first, second)
			}
			return nil
		}
		defer f.start()()
		elapse(5 * time.Second)
		handled := f.proj.handled()
		require.NotEmpty(t, handled)
		require.Equal(t, first.ID, handled[0].Message.ID)
		require.Equal(t, second.ID, handled[1].Message.ID)
	})
}

// A running projection that is so slow that the bus removes messages gets them from the event store.
func TestHandoffRecoversLostMessages(t *testing.T) {
	virtualTime(t, func(t *testing.T) {
		f := newHandoffFixture(t)
		publish := func() *eventsourcing.Event[ulid.ULID] {
			e := eventAt(time.Now())
			f.repo.commit(e)
			f.bus.publish(time.Now(), e)
			time.Sleep(time.Second)
			return e
		}
		defer f.start()()
		elapse(5 * time.Second)
		f.requireDone()

		first := publish()
		stuck := eventAt(time.Now())
		f.proj.setFailOn(stuck.ID)
		f.repo.commit(stuck)
		f.bus.publish(time.Now(), stuck)
		missed := publish()
		f.bus.expire(time.Now())
		elapse(time.Minute)
		f.proj.setFailOn(eventid.Zero)
		elapse(time.Minute)

		f.requireHandled(MessageKindLive, first)
		f.requireHandled(MessageKindCatchup, stuck)
		f.requireHandled(MessageKindCatchup, missed)
		f.requireDone()
		require.Equal(t, 2, f.bus.starts)

		live := publish()
		elapse(time.Second)
		f.requireHandled(MessageKindLive, live)
		require.Equal(t, 2, f.bus.starts)
	})
}

// write saves an event and publishes it.
func (f *handoffFixture) write(id time.Time) *eventsourcing.Event[ulid.ULID] {
	e := eventAt(id)
	f.repo.commit(e)
	f.bus.publish(time.Now(), e)
	return e
}

func (f *handoffFixture) liveProgress() eventid.EventID {
	f.t.Helper()
	id, err := savedLiveProgress(f.t.Context(), f.tokens, "balances", "accounts")
	require.NoError(f.t, err)
	return id
}

// A projection that has been live for long recovers from a recent point, and not from its last catchup.
func TestLiveProgressIsWhereTheRecoveryStarts(t *testing.T) {
	for name, restart := range map[string]bool{"running": false, "restarted": true} {
		t.Run(name, func(t *testing.T) {
			virtualTime(t, func(t *testing.T) {
				f := newHandoffFixture(t)
				stop := f.start()
				elapse(time.Minute)
				old := f.write(time.Now())
				for range 48 {
					time.Sleep(30 * time.Minute)
					f.write(time.Now())
				}
				elapse(5 * time.Minute)
				last := f.repo.events[len(f.repo.events)-1]
				require.Equal(t, last.ID.Time().Add(-time.Minute), f.liveProgress().Time())
				require.Len(t, f.proj.handled(), 49)

				stuck := eventAt(time.Now())
				f.proj.setFailOn(stuck.ID)
				f.repo.commit(stuck)
				f.bus.publish(time.Now(), stuck)
				time.Sleep(3 * time.Hour)
				// it took 30 seconds longer to be published, after others with later IDs
				late := f.write(last.ID.Time().Add(-30 * time.Second))
				time.Sleep(time.Minute)
				if restart {
					stop()
				}
				f.bus.expire(time.Now())
				reads := f.readsAfter()
				f.proj.setFailOn(eventid.Zero)
				if restart {
					stop = f.start()
				}
				elapse(time.Minute)
				defer stop()

				f.requireHandled(MessageKindCatchup, stuck)
				f.requireHandled(MessageKindCatchup, late)
				f.requireDone()
				require.WithinDuration(t, last.ID.Time().Add(-time.Minute), (*reads)[0].Time(), time.Minute)
				for _, m := range f.proj.handled() {
					require.False(t, m.Message.ID == old.ID && m.Meta.Kind == MessageKindCatchup, "it was too long ago")
				}
			})
		})
	}
}

// The progress does not go past an event that is waiting, whatever was handled.
func TestLiveProgressWaitsForWhatIsNotConsumed(t *testing.T) {
	virtualTime(t, func(t *testing.T) {
		f := newHandoffFixture(t)
		defer f.start()()
		f.write(time.Now())
		elapse(5 * time.Minute)
		progress := f.liveProgress()
		require.False(t, progress.IsZero())

		// as when another partition continues
		f.write(time.Now())
		stuck := eventAt(time.Now().Add(time.Second))
		f.proj.setFailOn(stuck.ID)
		f.repo.commit(stuck)
		f.bus.publish(time.Now(), stuck)
		elapse(5 * time.Hour)
		require.Equal(t, progress, f.liveProgress())

		f.proj.setFailOn(eventid.Zero)
		elapse(5 * time.Minute)
		require.Equal(t, stuck.ID.Time().Add(-time.Minute), f.liveProgress().Time())
	})
}

// The clock of a writer cannot move the progress to the future.
func TestLiveProgressIsNotInTheFuture(t *testing.T) {
	virtualTime(t, func(t *testing.T) {
		f := newHandoffFixture(t)
		defer f.start()()
		f.write(time.Now().AddDate(1, 0, 0))
		elapse(5 * time.Minute)
		require.False(t, f.liveProgress().IsZero())
		require.True(t, f.liveProgress().Time().Before(time.Now().Add(-time.Minute)))
	})
}

// lossyConsumer reports that it lost messages in its first start, and cannot tell if it can resume.
type lossyConsumer struct {
	mu     sync.Mutex
	starts int
}

func (*lossyConsumer) Topic() string { return "accounts" }

func (c *lossyConsumer) StartConsumer(_ context.Context, _ *time.Time, _ string, _ ConsumerHandler[ulid.ULID], options ...ConsumerOption[ulid.ULID]) error {
	var opts ConsumerOptions[ulid.ULID]
	for _, o := range options {
		o(&opts)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.starts++
	if c.starts == 1 {
		go opts.Lost(ErrMessagesLost)
	}
	return nil
}

// After losing messages, a catchup from a moment ago is not a reason to skip the replay.
func TestProjectReplaysAfterLosingMessagesWithoutResumer(t *testing.T) {
	virtualTime(t, func(t *testing.T) {
		missed := eventAt(time.Now().Add(-90 * time.Second))
		repo, consumer, proj, tokens := &writtenRepo{}, &lossyConsumer{}, &recordingProjection{}, &tokenStore{}
		repo.commit(missed)
		done := Token{Done: true, EventID: eventid.NewWithTime(time.Now().Add(-2 * time.Minute))}
		require.NoError(t, tokens.Put(t.Context(), tokenKey, done.String()))

		projector := Project(quiet, nil, repo, consumer, proj, tokens, 1)
		_, err := projector.Start(t.Context())
		require.NoError(t, err)
		elapse(10 * time.Second)
		projector.Stop(context.Background())

		require.Equal(t, 2, consumer.starts)
		require.Len(t, proj.handled(), 1)
		require.Equal(t, missed.ID, proj.handled()[0].Message.ID)
	})
}

// A failure of the event store does not stop the projection.
func TestHandoffRetriesTheEventStore(t *testing.T) {
	virtualTime(t, func(t *testing.T) {
		f := newHandoffFixture(t)
		e := eventAt(time.Now().Add(-time.Hour))
		f.repo.commit(e)
		var reads int
		f.repo.onRead = func(eventid.EventID) error {
			reads++
			if reads <= 5 {
				return errors.New("database is down")
			}
			return nil
		}
		defer f.start()()
		elapse(time.Minute)
		f.requireHandled(MessageKindCatchup, e)
		f.requireDone()
	})
}

// slowProjection takes time to handle each event.
type slowProjection struct {
	*recordingProjection
	delay func() time.Duration
}

func (p slowProjection) Handle(ctx context.Context, m Message[ulid.ULID]) error {
	select {
	case <-time.After(p.delay()):
		return p.recordingProjection.Handle(ctx, m)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Whatever the commit delays, the clocks and the interruptions, all the events are handled.
// If no transaction takes longer than the start offset, also with messages expiring, and the versions are in order.
func TestHandoffSimulation(t *testing.T) {
	for seed := range uint64(40) {
		for _, long := range []bool{false, true} {
			for _, retention := range []time.Duration{0, 10 * time.Minute} {
				if long && retention > 0 {
					continue // it can lose events, as documented
				}
				t.Run(fmt.Sprintf("seed=%d,long=%t,retention=%s", seed, long, retention), func(t *testing.T) {
					t.Parallel()
					virtualTime(t, func(t *testing.T) { simulateHandoff(t, seed, long, retention) })
				})
			}
		}
	}
}

func simulateHandoff(t *testing.T, seed uint64, long bool, retention time.Duration) {
	var rmu sync.Mutex
	rnd := rand.New(rand.NewPCG(seed, 1))
	upTo := func(d time.Duration) time.Duration {
		rmu.Lock()
		defer rmu.Unlock()
		return time.Duration(rnd.Int64N(int64(d)))
	}

	const (
		aggregates = 4
		splits     = 2
	)
	repo, bus, tokens := &writtenRepo{}, newFakeBus(), &tokenStore{}
	proj := slowProjection{
		recordingProjection: &recordingProjection{options: CatchUpOptions{BatchSize: 3, RecoveryMargin: 2 * time.Minute}},
		delay:               func() time.Duration { return upTo(8 * time.Second) },
	}
	forwarderClock := upTo(20*time.Minute) - 10*time.Minute

	var writers sync.WaitGroup
	for a := range aggregates {
		// ahead, or slightly behind, because the start offset has to be longer than the delay and the difference
		clock := upTo(5*time.Minute) - 10*time.Second
		maxDelay := 20 * time.Second
		if long {
			clock = upTo(10*time.Minute) - 5*time.Minute
			maxDelay = 20 * time.Minute
		}
		id := ulid.Make()
		version := uint32(0)
		newEvent := func(at time.Time) *eventsourcing.Event[ulid.ULID] {
			version++
			return &eventsourcing.Event[ulid.ULID]{
				ID: eventid.NewWithTime(at), AggregateID: id, AggregateIDHash: uint32(a), AggregateVersion: version, Kind: "MoneyDeposited",
			}
		}
		for i := range 10 {
			repo.commit(newEvent(time.Now().Add(clock - time.Hour + time.Duration(i)*time.Minute)))
		}
		writers.Go(func() {
			for range 40 {
				time.Sleep(time.Millisecond + upTo(time.Minute))
				e := newEvent(time.Now().Add(clock))
				write := func() {
					time.Sleep(upTo(maxDelay))
					// it can be published slightly before it is visible
					if upTo(4) == 0 {
						bus.publish(time.Now().Add(forwarderClock), e)
						time.Sleep(upTo(20 * time.Second))
						repo.commit(e)
						return
					}
					repo.commit(e)
					time.Sleep(upTo(10 * time.Second))
					bus.publish(time.Now().Add(forwarderClock), e)
				}
				if long {
					// the other events do not wait for it
					writers.Go(write)
					continue
				}
				write()
			}
		})
	}

	var stop func()
	start := func() {
		projector := Project(quiet, nil, repo, bus, proj, tokens, splits)
		_, err := projector.Start(t.Context())
		require.NoError(t, err)
		stop = func() { projector.Stop(context.Background()) }
	}
	// so that a replay can be interrupted while reading events whose neighbours are not committed yet
	time.Sleep(upTo(20 * time.Minute))
	for range 12 {
		start()
		for range 4 {
			time.Sleep(upTo(time.Minute))
			// also while it is running
			if retention > 0 {
				bus.expire(time.Now().Add(forwarderClock - retention))
			}
		}
		stop()
		time.Sleep(time.Second + upTo(5*time.Minute))
		if retention > 0 {
			bus.expire(time.Now().Add(forwarderClock - retention))
		}
	}
	writers.Wait()
	start()
	time.Sleep(3 * time.Hour)
	stop()
	elapse(time.Second)

	last := map[ulid.ULID]uint32{}
	seen := map[eventid.EventID]bool{}
	for _, m := range proj.handled() {
		if seen[m.Message.ID] {
			continue
		}
		seen[m.Message.ID] = true
		if !long && retention == 0 {
			require.Equal(t, last[m.Message.AggregateID]+1, m.Message.AggregateVersion, "first deliveries out of order")
		}
		last[m.Message.AggregateID] = m.Message.AggregateVersion
	}
	lost := 0
	for _, e := range repo.events {
		if !seen[e.ID] {
			lost++
		}
	}
	require.Zero(t, lost, "lost events, of %d", len(repo.events))
}
