//go:build unit

package transfer

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/projection"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/memory"
	"github.com/quintans/eventsourcing/util/ids"
)

var errCrash = errors.New("crash")

// unreliable fails some of the saves, before or after the events are saved.
type unreliable struct {
	*memory.EsRepository[ids.AggID]
	crash func() (before, after bool)
	// the store in memory has no transactions, nor handlers for them
	handler store.InTxHandler[ids.AggID]
}

func (r *unreliable) SaveEvent(ctx context.Context, rec *eventsourcing.EventRecord[ids.AggID]) (eventid.EventID, uint32, error) {
	var before, after bool
	if r.crash != nil {
		before, after = r.crash()
	}
	if before {
		return eventid.Zero, 0, errCrash
	}
	id, version, err := r.EsRepository.SaveEvent(ctx, rec)
	if err == nil {
		for _, d := range rec.Details {
			err := r.handler(store.NewInTxHandlerContext(ctx, &eventsourcing.Event[ids.AggID]{
				ID: d.ID, AggregateID: rec.AggregateID, AggregateKind: rec.AggregateKind, Kind: d.Kind, CreatedAt: rec.CreatedAt,
				Discriminator: eventsourcing.DiscriminatorFromCtx(ctx), Metadata: rec.Metadata,
			}))
			if err != nil {
				return eventid.Zero, 0, err
			}
		}
	}
	if err == nil && after {
		return eventid.Zero, 0, errCrash
	}
	return id, version, err
}

const timeLimit = time.Hour

type memoryDeadlines struct{ *sync.Map }

func (m memoryDeadlines) Set(_ context.Context, d Deadline) error {
	m.Store(d.TransferID, d)
	return nil
}

func (m memoryDeadlines) Clear(_ context.Context, id ids.AggID) error {
	m.Delete(id)
	return nil
}

func (m memoryDeadlines) Overdue(_ context.Context, now time.Time) ([]Deadline, error) {
	var overdue []Deadline
	for _, v := range m.Range {
		if d := v.(Deadline); !d.Due.After(now) {
			overdue = append(overdue, d)
		}
	}
	return overdue, nil
}

type fixture struct {
	*Process
	t    *testing.T
	repo *unreliable
	due  memoryDeadlines
	done map[eventid.EventID]bool
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	repo := &unreliable{EsRepository: memory.NewStore[ids.AggID](memory.WithDiscriminatorKeys("tenant"))}
	due := memoryDeadlines{&sync.Map{}}
	repo.handler = DeadlineHandler(due, timeLimit)
	p, err := NewProcess(repo)
	require.NoError(t, err)
	return &fixture{Process: p, t: t, repo: repo, due: due, done: map[eventid.EventID]bool{}}
}

func (f *fixture) open(ctx context.Context, money int64) ids.AggID {
	f.t.Helper()
	a, err := OpenAccount(money)
	require.NoError(f.t, err)
	require.NoError(f.t, f.accounts.Create(ctx, a))
	return a.GetID()
}

func (f *fixture) close(ctx context.Context, id ids.AggID) {
	f.t.Helper()
	require.NoError(f.t, f.accounts.Update(ctx, id, func(a *Account) (*Account, error) { return a, a.Close() }))
}

func (f *fixture) request(ctx context.Context, from, to ids.AggID, money int64) ids.AggID {
	f.t.Helper()
	id, err := f.Request(ctx, from, to, money)
	require.NoError(f.t, err)
	return id
}

func (f *fixture) events() []*eventsourcing.Event[ids.AggID] {
	f.t.Helper()
	events, err := f.repo.GetEvents(f.t.Context(), eventid.Zero, eventid.NewWithTime(time.Now().Add(time.Hour)), 0, store.Filter{})
	require.NoError(f.t, err)
	return events
}

func message(e *eventsourcing.Event[ids.AggID]) projection.Message[ids.AggID] {
	return projection.Message[ids.AggID]{Message: sink.ToMessage(e)}
}

// run delivers the events until there are no more, like a message bus.
// pick chooses the next one from the events that were not handled yet, and deliver handles it.
func (f *fixture) run(pick func(n int) int, deliver func(e *eventsourcing.Event[ids.AggID]) error) {
	f.t.Helper()
	for range 100_000 {
		var pending []*eventsourcing.Event[ids.AggID]
		for _, e := range f.events() {
			if !f.done[e.ID] {
				pending = append(pending, e)
			}
		}
		if len(pending) == 0 {
			return
		}
		e := pending[pick(len(pending))]
		if err := deliver(e); err == nil {
			f.done[e.ID] = true
		} else {
			require.ErrorIs(f.t, err, errCrash)
		}
	}
	f.t.Fatal("the process does not end")
}

func (f *fixture) inOrder() {
	f.t.Helper()
	f.run(func(int) int { return 0 }, func(e *eventsourcing.Event[ids.AggID]) error { return f.Handle(f.t.Context(), message(e)) })
}

func (f *fixture) balance(id ids.AggID) int64 {
	f.t.Helper()
	a, err := f.accounts.Retrieve(f.t.Context(), id)
	require.NoError(f.t, err)
	return a.Balance()
}

func (f *fixture) requireTransfer(id ids.AggID, status Status, reason string) {
	f.t.Helper()
	tr, err := f.transfers.Retrieve(f.t.Context(), id)
	require.NoError(f.t, err)
	require.Equal(f.t, status, tr.Status())
	require.Equal(f.t, reason, tr.Reason())
}

func TestTransfer(t *testing.T) {
	f := newFixture(t)
	from, to := f.open(t.Context(), 100), f.open(t.Context(), 0)

	id := f.request(t.Context(), from, to, 30)
	f.requireTransfer(id, Requested, "")
	f.inOrder()

	f.requireTransfer(id, Completed, "")
	require.Equal(t, int64(70), f.balance(from))
	require.Equal(t, int64(30), f.balance(to))
}

func TestInsufficientBalance(t *testing.T) {
	f := newFixture(t)
	from, to := f.open(t.Context(), 10), f.open(t.Context(), 0)

	id := f.request(t.Context(), from, to, 30)
	f.inOrder()

	f.requireTransfer(id, Failed, "insufficient balance")
	require.Equal(t, int64(10), f.balance(from))
	require.Equal(t, int64(0), f.balance(to))
}

func TestRefusedCreditIsRefunded(t *testing.T) {
	f := newFixture(t)
	from, to := f.open(t.Context(), 30), f.open(t.Context(), 0)
	f.close(t.Context(), to)

	id := f.request(t.Context(), from, to, 30)
	// the account is closed when it has no money, before the refund
	f.run(func(int) int { return 0 }, func(e *eventsourcing.Event[ids.AggID]) error {
		if e.Kind == "MoneyDebited" {
			f.close(t.Context(), from)
		}
		return f.Handle(t.Context(), message(e))
	})

	f.requireTransfer(id, Failed, "the destination is closed")
	require.Equal(t, int64(30), f.balance(from))
	require.Equal(t, int64(0), f.balance(to))
}

func TestInvalidRequests(t *testing.T) {
	f := newFixture(t)
	from, to := f.open(t.Context(), 100), f.open(t.Context(), 0)

	_, err := f.Request(t.Context(), from, ids.New(), 10)
	require.ErrorIs(t, err, eventsourcing.ErrUnknownAggregateID)
	_, err = f.Request(t.Context(), from, from, 10)
	require.ErrorContains(t, err, "two different accounts")
	_, err = f.Request(t.Context(), from, to, 0)
	require.ErrorContains(t, err, "must be positive")
}

// The events are delivered in any order, repeated, and with crashes before and after saving.
func TestNoMoneyIsLostOrCreated(t *testing.T) {
	reasons := map[string]int{}
	for seed := range int64(200) {
		rnd := rand.New(rand.NewSource(seed))
		f := newFixture(t)
		ctx := t.Context()

		accounts := []ids.AggID{f.open(ctx, 100), f.open(ctx, 50), f.open(ctx, 0), f.open(ctx, 0)}
		f.close(ctx, accounts[3])
		want := map[ids.AggID]int64{accounts[0]: 100, accounts[1]: 50}
		type request struct {
			from, to ids.AggID
			money    int64
		}
		requests := map[ids.AggID]request{}
		for range 6 {
			p := rnd.Perm(len(accounts))
			r := request{accounts[p[0]], accounts[p[1]], 1 + rnd.Int63n(80)}
			requests[f.request(ctx, r.from, r.to, r.money)] = r
		}

		f.repo.crash = func() (bool, bool) { return rnd.Intn(5) == 0, rnd.Intn(5) == 0 }
		f.run(rnd.Intn, func(e *eventsourcing.Event[ids.AggID]) error {
			// the time of all the transfers can be over at any moment
			if rnd.Intn(10) == 0 {
				if err := f.ExpireOverdue(ctx, f.due, time.Now().Add(2*timeLimit)); err != nil {
					return errCrash
				}
			}
			// an older event is delivered again
			all := f.events()
			if old := all[rnd.Intn(len(all))]; f.done[old.ID] {
				if err := f.Handle(ctx, message(old)); err != nil {
					return err
				}
			}
			return f.Handle(ctx, message(e))
		})

		for id, r := range requests {
			tr, err := f.transfers.Retrieve(ctx, id)
			require.NoError(t, err)
			switch tr.Status() {
			case Completed:
				want[r.from] -= r.money
				want[r.to] += r.money
			case Failed:
			default:
				require.Fail(t, "the transfer did not end", "seed %d: %s", seed, tr.Status())
			}
			reasons[tr.Reason()]++
		}
		for _, id := range accounts {
			require.Equal(t, want[id], f.balance(id), "seed %d", seed)
		}
		overdue, err := f.due.Overdue(ctx, time.Now().Add(2*timeLimit))
		require.NoError(t, err)
		require.Empty(t, overdue)
	}
	// all the endings were tested
	for _, reason := range []string{"", reasonExpired, "insufficient balance", "the destination is closed"} {
		require.NotZero(t, reasons[reason], reason)
	}
}

func TestSimultaneousDeliveries(t *testing.T) {
	f := newFixture(t)
	from, to := f.open(t.Context(), 100), f.open(t.Context(), 0)
	id := f.request(t.Context(), from, to, 30)

	f.run(func(int) int { return 0 }, func(e *eventsourcing.Event[ids.AggID]) error {
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() { assert.NoError(t, f.Handle(t.Context(), message(e))) })
		}
		wg.Wait()
		return nil
	})

	f.requireTransfer(id, Completed, "")
	require.Equal(t, int64(70), f.balance(from))
	require.Equal(t, int64(30), f.balance(to))
}

func TestEventsOfAMigrationAndOfOtherAggregates(t *testing.T) {
	f := newFixture(t)
	from, to := f.open(t.Context(), 100), f.open(t.Context(), 0)
	id := f.request(t.Context(), from, to, 30)
	f.inOrder()
	saved := f.events()

	// the events that replace others are delivered with another ID
	for _, e := range saved {
		e.ID = eventid.New()
		require.NoError(t, f.Handle(t.Context(), message(e)))
	}
	// there are markers, and events of other aggregates, that the codec does not know
	for _, e := range []eventsourcing.Event[ids.AggID]{
		{AggregateKind: KindAccount, Kind: eventsourcing.KindNoOpEvent},
		{AggregateKind: KindTransfer, Kind: eventsourcing.InvalidatedKind},
		{AggregateKind: "Customer", Kind: "CustomerCreated"},
	} {
		e.ID, e.AggregateID = eventid.New(), from
		require.NoError(t, f.Handle(t.Context(), message(&e)))
	}

	require.Len(t, f.events(), len(saved))
	f.requireTransfer(id, Completed, "")
	require.Equal(t, int64(70), f.balance(from))
}

func TestWhatIsSavedCanBeTraced(t *testing.T) {
	f := newFixture(t)
	ctx := eventsourcing.SetCtxDiscriminator(t.Context(), eventsourcing.Discriminator{"tenant": "acme"})
	from, to := f.open(ctx, 100), f.open(ctx, 0)
	ctx = eventsourcing.SetCtxMetadata(ctx, eventsourcing.Metadata{"correlation_id": "request-1"})
	f.request(ctx, from, to, 30)
	f.inOrder()

	// leaving out the ones that opened the accounts
	var chain []eventsourcing.Kind
	cause := ""
	for {
		var next *eventsourcing.Event[ids.AggID]
		for _, e := range f.events() {
			require.Equal(t, eventsourcing.Discriminator{"tenant": "acme"}, e.Discriminator)
			if e.Kind != "AccountOpened" && e.Metadata["causation_id"] == cause {
				require.Equal(t, "request-1", e.Metadata["correlation_id"])
				require.Nil(t, next)
				next = e
			}
		}
		if next == nil {
			break
		}
		chain = append(chain, next.Kind)
		cause = next.ID.String()
	}
	require.Equal(t, []eventsourcing.Kind{"TransferRequested", "MoneyDebited", "CreditApproved", "MoneyCredited", "TransferCompleted"}, chain)
}

func (f *fixture) expire(after time.Duration) {
	f.t.Helper()
	require.NoError(f.t, f.ExpireOverdue(f.t.Context(), f.due, time.Now().Add(after)))
}

func (f *fixture) deliver(kind eventsourcing.Kind) {
	f.t.Helper()
	for _, e := range f.events() {
		if e.Kind == kind {
			require.NoError(f.t, f.Handle(f.t.Context(), message(e)))
			return
		}
	}
	f.t.Fatalf("there is no %s", kind)
}

func TestExpiredBeforeTheDebit(t *testing.T) {
	f := newFixture(t)
	from, to := f.open(t.Context(), 100), f.open(t.Context(), 0)
	id := f.request(t.Context(), from, to, 30)

	saved := len(f.events())
	f.expire(timeLimit / 2)
	require.Len(t, f.events(), saved, "there is still time")
	f.expire(2 * timeLimit)
	f.expire(2 * timeLimit)
	require.Len(t, f.events(), saved+1)

	// the debit that was requested comes later and is not done
	f.inOrder()
	f.requireTransfer(id, Failed, reasonExpired)
	require.Equal(t, int64(100), f.balance(from))
	require.Equal(t, int64(0), f.balance(to))
}

func TestExpiredBeforeTheCredit(t *testing.T) {
	f := newFixture(t)
	from, to := f.open(t.Context(), 100), f.open(t.Context(), 0)
	id := f.request(t.Context(), from, to, 30)
	f.deliver("TransferRequested")

	// the account already did it, although the transfer does not know
	saved := len(f.events())
	f.expire(2 * timeLimit)
	require.Len(t, f.events(), saved)

	f.deliver("MoneyDebited")
	f.requireTransfer(id, Crediting, "")
	f.expire(2 * timeLimit)
	f.inOrder()
	f.requireTransfer(id, Failed, reasonExpired)
	require.Equal(t, int64(100), f.balance(from))
	require.Equal(t, int64(0), f.balance(to))
}

func TestExpiredAfterTheCredit(t *testing.T) {
	f := newFixture(t)
	from, to := f.open(t.Context(), 100), f.open(t.Context(), 0)
	id := f.request(t.Context(), from, to, 30)
	f.deliver("TransferRequested")
	f.deliver("MoneyDebited")
	f.deliver("CreditApproved")

	f.expire(2 * timeLimit)
	f.inOrder()
	f.requireTransfer(id, Completed, "")
	require.Equal(t, int64(70), f.balance(from))
	require.Equal(t, int64(30), f.balance(to))
}

func TestWatchDeadlines(t *testing.T) {
	f := newFixture(t)
	from, to := f.open(t.Context(), 100), f.open(t.Context(), 0)
	id := f.request(t.Context(), from, to, 30)
	d, _ := f.due.Load(id)
	overdue := d.(Deadline)
	overdue.Due = time.Now().Add(-time.Second)
	f.due.Store(id, overdue)
	// one that always fails does not stop the others
	f.due.Store(ids.Zero, Deadline{TransferID: ids.New(), Due: overdue.Due})

	ctx, cancel := context.WithCancel(t.Context())
	failures := make(chan error, 100)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		f.WatchDeadlines(ctx, f.due, time.Millisecond, func(err error) {
			select {
			case failures <- err:
			default:
			}
		})
	}()
	for range 2 {
		require.ErrorIs(t, <-failures, eventsourcing.ErrUnknownAggregateID)
	}
	cancel()
	<-ended
	f.inOrder()
	f.requireTransfer(id, Failed, reasonExpired)
}
