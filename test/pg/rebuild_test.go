//go:build pg

package pg

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/examples/rebuild"
	"github.com/quintans/eventsourcing/examples/transfer"
	"github.com/quintans/eventsourcing/projection"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/postgresql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/util/ids"
)

// pollingBus is a message bus that delivers what is in the event store, a bit after it is saved.
type pollingBus struct {
	repo projection.EventsRepository[ids.AggID]
}

func (*pollingBus) Topic() string { return "accounts" }

func (b *pollingBus) StartConsumer(ctx context.Context, startTime *time.Time, _ string, handle projection.ConsumerHandler[ids.AggID], _ ...projection.ConsumerOption[ids.AggID]) error {
	after := eventid.Zero
	if startTime != nil {
		after = eventid.TimeOnly(*startTime)
	}
	go func() {
		// an event can be committed after one with a higher ID, so it always looks at all of them
		done := map[eventid.EventID]bool{}
		for ctx.Err() == nil {
			events, _ := b.repo.GetEvents(ctx, after, eventid.Max, 0, store.Filter{})
			for _, e := range events {
				for !done[e.ID] && ctx.Err() == nil {
					done[e.ID] = handle(ctx, sink.ToMessage(e), 1, 0) == nil
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	return nil
}

// The readers of the example do not notice that the projection was replaced while the accounts are changing.
func TestRebuildAProjectionWithoutDowntime(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	db := connect(t, dbConfig)
	repo, err := postgresql.NewStoreWithURL(dbConfig.URL(), postgresql.WithEventsTable[ids.AggID](test.RandStr("events")))
	require.NoError(t, err)
	accounts, err := eventsourcing.NewEventStore[*transfer.Account](repo, transfer.NewCodec())
	require.NoError(t, err)
	kv, err := postgresql.NewKVStore(db.DB, test.RandStr("progress"))
	require.NoError(t, err)

	const initial = 100
	var accountIDs []ids.AggID
	for range 4 {
		acc, err := transfer.OpenAccount(initial)
		require.NoError(t, err)
		// refused, which only the second version is interested in
		require.NoError(t, acc.Debit(ids.New(), 2*initial))
		require.NoError(t, accounts.Create(ctx, acc))
		accountIDs = append(accountIDs, acc.GetID())
	}

	view := strings.ToLower(test.RandStr("balances"))
	start := func(version rebuild.Version) (*rebuild.Balances, context.CancelFunc) {
		t.Helper()
		p, err := rebuild.New(ctx, db, view, version)
		require.NoError(t, err)
		pctx, cancel := context.WithCancel(ctx)
		ok, err := projection.Project(logger, nil, repo, &pollingBus{repo}, p, kv, 1).Start(pctx)
		require.NoError(t, err)
		require.True(t, ok)
		return p, cancel
	}
	requireBalance := func(want int64) {
		t.Helper()
		for _, id := range accountIDs {
			require.Eventually(t, func() bool {
				got, err := rebuild.Balance(ctx, db, view, id)
				return err == nil && got == want
			}, 20*time.Second, 20*time.Millisecond)
		}
	}

	v1, stopV1 := start(rebuild.V1())
	require.NoError(t, v1.Publish(ctx))
	require.NoError(t, v1.Publish(ctx))
	requireBalance(initial)

	// the accounts only receive money, so a reader never sees less than before
	deposits := make([]int64, len(accountIDs))
	busy, rest := context.WithCancel(ctx)
	defer rest()
	var writers, readers sync.WaitGroup
	for i, id := range accountIDs {
		writers.Go(func() {
			for busy.Err() == nil {
				err := accounts.Update(ctx, id, func(a *transfer.Account) (*transfer.Account, error) { return a, a.Credit(ids.New(), 1) })
				if err != nil {
					t.Errorf("changing account: %v", err)
					return
				}
				deposits[i]++
			}
		})
	}
	reading, stopReading := context.WithCancel(ctx)
	defer stopReading()
	for _, id := range accountIDs {
		readers.Go(func() {
			last := int64(initial)
			for reading.Err() == nil {
				got, err := rebuild.Balance(ctx, db, view, id)
				if err != nil || got < last {
					t.Errorf("the balance went from %d to %d: %v", last, got, err)
					return
				}
				last = got
			}
		})
	}

	// the new version is not running yet
	stopped, err := rebuild.New(ctx, db, view, rebuild.V2())
	require.NoError(t, err)
	require.ErrorIs(t, v1.ReplaceWith(ctx, stopped, 50*time.Millisecond), rebuild.ErrBehind)
	require.ErrorIs(t, stopped.ReplaceWith(ctx, v1, time.Second), rebuild.ErrNotInUse)
	for range 20 {
		require.ErrorIs(t, v1.Retire(ctx), rebuild.ErrInUse)
	}

	v2, stopV2 := start(rebuild.V2())
	defer stopV2()
	require.Eventually(t, func() bool {
		err := v1.ReplaceWith(ctx, v2, 2*time.Second)
		if err != nil {
			require.ErrorIs(t, err, rebuild.ErrBehind)
		}
		return err == nil
	}, 30*time.Second, 100*time.Millisecond)

	// the old one is not needed anymore
	require.ErrorIs(t, v1.ReplaceWith(ctx, v2, time.Second), rebuild.ErrNotInUse)
	require.ErrorIs(t, v2.Retire(ctx), rebuild.ErrInUse)
	stopV1()
	require.NoError(t, v1.Retire(ctx))

	time.Sleep(200 * time.Millisecond)
	rest()
	writers.Wait()
	for i, id := range accountIDs {
		require.NotZero(t, deposits[i])
		require.Eventually(t, func() bool {
			got, err := rebuild.Balance(ctx, db, view, id)
			return err == nil && got == initial+deposits[i]
		}, 20*time.Second, 20*time.Millisecond)

		var count int
		require.NoError(t, db.Get(&count, fmt.Sprintf("SELECT refusals FROM %s WHERE account_id = $1", view), id.String()))
		require.Equal(t, 1, count)
	}
	stopReading()
	readers.Wait()

	// the first version does not come back when an old instance starts
	old, err := rebuild.New(ctx, db, view, rebuild.V1())
	require.NoError(t, err)
	require.NoError(t, old.Publish(ctx))
	require.NoError(t, old.Retire(ctx))
}
