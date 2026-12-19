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
	es, err := eventsourcing.NewEventStore[*test.Account](r, test.NewJSONCodec())
	require.NoError(t, err)
	esV2, err := eventsourcing.NewEventStore[*test.AccountV2](r, test.NewJSONCodecWithUpcaster())
	require.NoError(t, err)

	// 8 accounts with 2 events each, for two tenants
	byTenant := map[string]int{}
	for i := range 8 {
		tenant := []string{"acme", "globex"}[i%2]
		acc, err := test.NewAccount("Paulo", 100)
		require.NoError(t, err)
		require.NoError(t, acc.Deposit(int64(i)))
		require.NoError(t, es.Create(withTenant(ctx, tenant), acc))
		byTenant[tenant] += 2
	}
	// and one aggregate of another kind
	name, err := test.NewName("Paulo", "Pereira")
	require.NoError(t, err)
	v2, err := test.NewAccountV2(name, 100)
	require.NoError(t, err)
	require.NoError(t, esV2.Create(withTenant(ctx, "acme"), v2))
	byTenant["acme"]++
	const total = 17

	get := func(after, until eventid.EventID, limit int, filter store.Filter) []*eventsourcing.Event[ids.AggID] {
		t.Helper()
		events, err := r.GetEvents(ctx, after, until, limit, filter)
		require.NoError(t, err)
		return events
	}

	all := get(eventid.Zero, future(), 0, store.Filter{})
	require.Len(t, all, total)
	for k := 1; k < len(all); k++ {
		require.Negative(t, all[k-1].ID.Compare(all[k].ID), "events must come ordered by ID")
	}
	for _, e := range all {
		require.Equal(t, uint32(util.HashToInt(e.AggregateID.String())), e.AggregateIDHash)
	}

	t.Run("range and limit", func(t *testing.T) {
		// after is exclusive, until is inclusive
		page := get(all[2].ID, all[6].ID, 0, store.Filter{})
		require.Equal(t, eventIDs(all[3:7]), eventIDs(page))

		page = get(eventid.Zero, future(), 5, store.Filter{})
		require.Equal(t, eventIDs(all[:5]), eventIDs(page))

		require.Empty(t, get(all[total-1].ID, future(), 0, store.Filter{}))
	})

	t.Run("aggregate kinds", func(t *testing.T) {
		require.Len(t, get(eventid.Zero, future(), 0, store.Filter{AggregateKinds: []eventsourcing.Kind{test.KindAccount}}), total-1)
		require.Len(t, get(eventid.Zero, future(), 0, store.Filter{AggregateKinds: []eventsourcing.Kind{test.KindAccountV2}}), 1)
		require.Len(t, get(eventid.Zero, future(), 0, store.Filter{AggregateKinds: []eventsourcing.Kind{test.KindAccount, test.KindAccountV2}}), total)
		require.Empty(t, get(eventid.Zero, future(), 0, store.Filter{AggregateKinds: []eventsourcing.Kind{"Other"}}))
	})

	t.Run("discriminators", func(t *testing.T) {
		filter := store.Filter{}
		filter.Discriminator.Add(tenantKey, "acme")
		require.Len(t, get(eventid.Zero, future(), 0, filter), byTenant["acme"])

		filter.Discriminator.Add(tenantKey, "globex")
		require.Len(t, get(eventid.Zero, future(), 0, filter), total)

		// the discriminator of the context narrows what is returned, and the events carry it
		events, err := r.GetEvents(withTenant(ctx, "globex"), eventid.Zero, future(), 0, store.Filter{})
		require.NoError(t, err)
		require.Len(t, events, byTenant["globex"])
		for _, e := range events {
			require.Equal(t, eventsourcing.Discriminator{tenantKey: "globex"}, e.Discriminator)
		}

		// a key is part of the query, so it cannot be anything
		bad := store.Filter{}
		bad.Discriminator.Add("tenant = '' OR 1=1 --", "x")
		_, err = r.GetEvents(ctx, eventid.Zero, future(), 0, bad)
		require.Error(t, err)
	})

	t.Run("splits", func(t *testing.T) {
		const splits = 3
		seen := map[string]bool{}
		for split := uint32(1); split <= splits; split++ {
			events := get(eventid.Zero, future(), 0, store.Filter{Splits: splits, SplitIDs: []uint32{split}})
			for _, e := range events {
				require.Equal(t, split, util.CalcPartition(e.AggregateIDHash, splits), "event in the wrong split")
				require.False(t, seen[e.ID.String()], "event in two splits")
				seen[e.ID.String()] = true
			}
		}
		require.Len(t, seen, total, "the splits together must have every event")

		// several splits, all the splits, and none
		two := get(eventid.Zero, future(), 0, store.Filter{Splits: splits, SplitIDs: []uint32{1, 3}})
		for _, e := range two {
			require.NotEqual(t, uint32(2), util.CalcPartition(e.AggregateIDHash, splits))
		}
		require.Len(t, get(eventid.Zero, future(), 0, store.Filter{Splits: splits, SplitIDs: []uint32{1, 2, 3}}), total)
		require.Empty(t, get(eventid.Zero, future(), 0, store.Filter{Splits: splits}))
	})

	t.Run("aggregates keep their discriminator", func(t *testing.T) {
		// an aggregate is only found with the discriminator it was saved with
		first := all[0]
		_, err := es.Retrieve(withTenant(ctx, "acme"), first.AggregateID)
		require.NoError(t, err)
		_, err = es.Retrieve(withTenant(ctx, "globex"), first.AggregateID)
		require.ErrorIs(t, err, eventsourcing.ErrUnknownAggregateID)
	})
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
