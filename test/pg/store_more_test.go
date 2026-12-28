//go:build pg

package pg

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/sink/poller"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/postgresql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/test/storetests"
	"github.com/quintans/eventsourcing/util"
	"github.com/quintans/eventsourcing/util/ids"
)

const tenantKey = "tenant"

func withTenant(ctx context.Context, tenant string) context.Context {
	return eventsourcing.SetCtxDiscriminator(ctx, eventsourcing.Discriminator{tenantKey: tenant})
}

func depositMoney(money int64) func(*test.Account) (*test.Account, error) {
	return func(a *test.Account) (*test.Account, error) {
		return a, a.Deposit(money)
	}
}

// future is an ID after every event saved by a test.
func future() eventid.EventID {
	return eventid.NewWithTime(time.Now().Add(time.Hour))
}

func eventIDs(events []*eventsourcing.Event[ids.AggID]) []string {
	out := make([]string, len(events))
	for k, e := range events {
		out[k] = e.ID.String()
	}
	return out
}

func TestConcurrentModification(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	r, err := postgresql.NewStoreWithURL(dbConfig.URL(), postgresql.WithEventsTable[ids.AggID](test.RandStr("events")))
	require.NoError(t, err)
	es, err := eventsourcing.NewEventStore[*test.Account](r, test.NewJSONCodec())
	require.NoError(t, err)

	acc, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	require.NoError(t, es.Create(ctx, acc))

	// the aggregate is changed by someone else between being loaded and being saved
	err = es.Update(ctx, acc.GetID(), func(a *test.Account) (*test.Account, error) {
		require.NoError(t, es.Update(ctx, acc.GetID(), depositMoney(1)))
		return a, a.Deposit(2)
	})
	require.ErrorIs(t, err, eventsourcing.ErrConcurrentModification)

	got, err := es.Retrieve(ctx, acc.GetID())
	require.NoError(t, err)
	require.Equal(t, int64(101), got.Balance(), "only the first change is saved")

	// when one of several events conflicts, none of them is saved
	stale := test.DehydratedAccount(acc.GetID())
	require.NoError(t, stale.Deposit(10))
	require.NoError(t, stale.Deposit(20))
	require.ErrorIs(t, es.Create(ctx, stale), eventsourcing.ErrConcurrentModification)

	events, err := r.GetAggregateEvents(ctx, acc.GetID(), -1)
	require.NoError(t, err)
	require.Len(t, events, 2)
}

func TestGetEventsFilters(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	r, err := postgresql.NewStoreWithURL(
		dbConfig.URL(),
		postgresql.WithEventsTable[ids.AggID](test.RandStr("events")),
		postgresql.WithDiscriminatorKeys[ids.AggID](tenantKey),
	)
	require.NoError(t, err)

	storetests.RunFilters(t, r)

	// a key is part of the query, so it cannot be anything
	bad := store.Filter{}
	bad.Discriminator.Add("tenant = '' OR 1=1 --", "x")
	_, err = r.GetEvents(ctx, eventid.Zero, future(), 0, bad)
	require.Error(t, err)
}

func TestRepositoryDiscriminator(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	r, err := postgresql.NewStoreWithURL(
		dbConfig.URL(),
		postgresql.WithEventsTable[ids.AggID](test.RandStr("events")),
		postgresql.WithSnapshotsTable[ids.AggID](test.RandStr("snapshots")),
		postgresql.WithDiscriminatorKeys[ids.AggID](tenantKey, "region"),
		// the keys are lowered, and the ones that were not declared are ignored
		postgresql.WithDiscriminator[ids.AggID](eventsourcing.Discriminator{"Tenant": "acme", "Region": "eu", "other": "x"}),
	)
	require.NoError(t, err)
	es, err := eventsourcing.NewEventStore[*test.Account](r, test.NewJSONCodec(), eventsourcing.EsSnapshotThreshold(2))
	require.NoError(t, err)

	acc, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	require.NoError(t, acc.Deposit(10))
	require.NoError(t, es.Create(ctx, acc))

	events, err := r.GetEvents(ctx, eventid.Zero, future(), 0, store.Filter{})
	require.NoError(t, err)
	require.Len(t, events, 2)
	for _, e := range events {
		require.Equal(t, eventsourcing.Discriminator{tenantKey: "acme", "region": "eu"}, e.Discriminator)
	}

	// the snapshot is saved and found with the same discriminator
	snap, err := r.GetSnapshot(ctx, acc.GetID())
	require.NoError(t, err)
	require.Equal(t, uint32(2), snap.AggregateVersion)
	require.Equal(t, eventsourcing.Discriminator{tenantKey: "acme", "region": "eu"}, snap.Discriminator)

	got, err := es.Retrieve(ctx, acc.GetID())
	require.NoError(t, err)
	require.Equal(t, int64(110), got.Balance())

	// the context overrides the repository
	require.NoError(t, es.Update(withTenant(ctx, "acme"), acc.GetID(), depositMoney(1)))
	_, err = es.Retrieve(withTenant(ctx, "globex"), acc.GetID())
	require.ErrorIs(t, err, eventsourcing.ErrUnknownAggregateID)
}

// A failing transaction handler rolls back the events being saved.
func TestTransactionHandlerFailureRollsBackTheEvents(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	failure := errors.New("consistent projection failed")
	var handled []eventsourcing.Kind
	fail := false
	r, err := postgresql.NewStoreWithURL(
		dbConfig.URL(),
		postgresql.WithEventsTable[ids.AggID](test.RandStr("events")),
		postgresql.WithTxHandler(func(c *store.InTxHandlerContext[ids.AggID]) error {
			// the handler runs in the transaction that saves the event
			if store.TxFromContext(c.Context()) == nil {
				return errors.New("no transaction")
			}
			handled = append(handled, c.Event().Kind)
			if fail && c.Event().Kind == test.KindMoneyDeposited {
				return failure
			}
			return nil
		}),
	)
	require.NoError(t, err)
	es, err := eventsourcing.NewEventStore[*test.Account](r, test.NewJSONCodec())
	require.NoError(t, err)

	acc, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	require.NoError(t, es.Create(ctx, acc))
	require.Equal(t, []eventsourcing.Kind{test.KindAccountCreated}, handled)

	fail = true
	err = es.Update(ctx, acc.GetID(), func(a *test.Account) (*test.Account, error) {
		_, _ = a.Withdraw(5)
		return a, a.Deposit(10)
	})
	require.ErrorIs(t, err, failure)

	// neither the withdrawal nor the deposit was saved
	got, err := es.Retrieve(ctx, acc.GetID())
	require.NoError(t, err)
	require.Equal(t, int64(100), got.Balance())
}

// TxRunner lets the events be saved in the same transaction as other writes.
func TestTxRunner(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	r, err := postgresql.NewStoreWithURL(dbConfig.URL(), postgresql.WithEventsTable[ids.AggID](test.RandStr("events")))
	require.NoError(t, err)
	es, err := eventsourcing.NewEventStore[*test.Account](r, test.NewJSONCodec())
	require.NoError(t, err)
	runInTx := r.TxRunner()

	rolledBack, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	failure := errors.New("something else failed")
	err = runInTx(ctx, func(ctx context.Context) error {
		require.NoError(t, es.Create(ctx, rolledBack))
		return failure
	})
	require.ErrorIs(t, err, failure)
	_, err = es.Retrieve(ctx, rolledBack.GetID())
	require.ErrorIs(t, err, eventsourcing.ErrUnknownAggregateID)

	committed, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	err = runInTx(ctx, func(ctx context.Context) error {
		if err := es.Create(ctx, committed); err != nil {
			return err
		}
		// the aggregate can be read inside the transaction that created it
		return es.Update(ctx, committed.GetID(), depositMoney(5))
	})
	require.NoError(t, err)
	got, err := es.Retrieve(ctx, committed.GetID())
	require.NoError(t, err)
	require.Equal(t, int64(105), got.Balance())
}

// Pollers sharing an outbox take only their events, and leave the others for the poller they belong to.
func TestPollersShareAnOutbox(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	db := connect(t, dbConfig)
	outboxTable := test.RandStr("outbox")
	r, err := postgresql.NewStore(
		db.DB,
		postgresql.WithEventsTable[ids.AggID](test.RandStr("events")),
		postgresql.WithDiscriminatorKeys[ids.AggID](tenantKey),
		postgresql.WithTxHandler(postgresql.OutboxInsertHandler[ids.AggID](outboxTable)),
	)
	require.NoError(t, err)
	outbox, err := postgresql.NewOutboxStore(db.DB, outboxTable, r)
	require.NoError(t, err)
	es, err := eventsourcing.NewEventStore[*test.Account](r, test.NewJSONCodec())
	require.NoError(t, err)

	// 6 accounts with 2 events each, for two tenants
	for i := range 6 {
		acc, err := test.NewAccount("Paulo", 100)
		require.NoError(t, err)
		require.NoError(t, acc.Deposit(int64(i)))
		require.NoError(t, es.Create(withTenant(ctx, []string{"acme", "globex"}[i%2]), acc))
	}

	pending := func() int {
		t.Helper()
		var count int
		require.NoError(t, db.Get(&count, fmt.Sprintf("SELECT count(*) FROM %s", outboxTable)))
		return count
	}
	require.Equal(t, 12, pending())

	// poll runs a poller until the outbox has what is expected, and returns what it forwarded
	poll := func(expectedPending int, options ...poller.Option[ids.AggID]) []*eventsourcing.Event[ids.AggID] {
		t.Helper()

		var forwarded []*eventsourcing.Event[ids.AggID]
		sinker := test.NewMockSink(test.NewMockSinkData[ids.AggID](), 1, 1, 1)
		sinker.OnSink(func(_ context.Context, e *eventsourcing.Event[ids.AggID]) error {
			forwarded = append(forwarded, e)
			return nil
		})

		options = append(options, poller.WithPollInterval[ids.AggID](10*time.Millisecond), poller.WithLimit[ids.AggID](3))
		p := poller.New(logger, outbox, options...)
		ctx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- p.Feed(ctx, sinker) }()

		require.Eventually(t, func() bool { return pending() == expectedPending }, 10*time.Second, 20*time.Millisecond, "pending: %d", pending())
		// gives time for an event that should stay in the outbox to be taken by mistake
		time.Sleep(200 * time.Millisecond)
		cancel()
		require.NoError(t, <-done)
		require.Equal(t, expectedPending, pending())

		return forwarded
	}

	// a poller for one tenant
	forwarded := poll(6, poller.WithDiscriminatorKV[ids.AggID](tenantKey, "acme"))
	require.Len(t, forwarded, 6)
	for k, e := range forwarded {
		require.Equal(t, "acme", e.Discriminator[tenantKey])
		if k > 0 {
			require.Negative(t, forwarded[k-1].ID.Compare(e.ID), "events must be forwarded in order")
		}
	}

	// the rest is taken by two pollers, one for each split
	remaining, err := r.GetPendingEvents(ctx, outboxTable, 0, store.Filter{})
	require.NoError(t, err)
	require.Len(t, remaining, 6)
	inSplit1 := 0
	for _, e := range remaining {
		if util.CalcPartition(e.AggregateIDHash, 2) == 1 {
			inSplit1++
		}
	}

	forwarded = poll(6-inSplit1, poller.WithSplits[ids.AggID](2, []uint32{1}))
	require.Len(t, forwarded, inSplit1)
	for _, e := range forwarded {
		require.Equal(t, uint32(1), util.CalcPartition(e.AggregateIDHash, 2))
	}

	forwarded = poll(0, poller.WithSplits[ids.AggID](2, []uint32{2}))
	require.Len(t, forwarded, 6-inSplit1)
}

func TestKVStore(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	kv, err := postgresql.NewKVStoreWithURL(dbConfig.URL(), test.RandStr("keyvalue"))
	require.NoError(t, err)

	// an empty value is not saved
	require.NoError(t, kv.Put(ctx, "empty", ""))
	_, err = kv.Get(ctx, "empty")
	require.ErrorIs(t, err, store.ErrResumeTokenNotFound)

	// keys are independent
	require.NoError(t, kv.Put(ctx, "a", "1"))
	require.NoError(t, kv.Put(ctx, "b", "2"))
	require.NoError(t, kv.Put(ctx, "a", "3"))
	v, err := kv.Get(ctx, "a")
	require.NoError(t, err)
	require.Equal(t, "3", v)
	v, err = kv.Get(ctx, "b")
	require.NoError(t, err)
	require.Equal(t, "2", v)
}

func TestMigrationKeepsTheDiscriminators(t *testing.T) {
	t.Parallel()

	r, err := postgresql.NewStoreWithURL(
		dbConfig.URL(),
		postgresql.WithEventsTable[ids.AggID](test.RandStr("events")),
		postgresql.WithSnapshotsTable[ids.AggID](test.RandStr("snapshots")),
		postgresql.WithDiscriminatorKeys[ids.AggID](tenantKey),
	)
	require.NoError(t, err)
	storetests.RunMigrationDiscriminators(t, r)
}

// A key that was not declared is not read, so the migration would lose it.
func TestMigrationNeedsAllTheDiscriminatorKeys(t *testing.T) {
	t.Parallel()

	eventsTable := postgresql.WithEventsTable[ids.AggID](test.RandStr("events"))
	_, err := postgresql.NewStoreWithURL(dbConfig.URL(), eventsTable, postgresql.WithDiscriminatorKeys[ids.AggID](tenantKey))
	require.NoError(t, err)
	r, err := postgresql.NewStoreWithURL(dbConfig.URL(), eventsTable)
	require.NoError(t, err)

	err = r.MigrateInPlaceCopyReplace(t.Context(), 1, 0, nil, nil, nil, test.KindAccount, test.KindAccount, test.KindAccountCreated)
	require.ErrorContains(t, err, "'tenant' must be declared")
}
