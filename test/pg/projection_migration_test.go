//go:build pg

package pg

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/postgresql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/util/ids"
)

// freeLock is a lock that nobody else wants.
type freeLock struct {
	mu     sync.Mutex
	locked bool
	locks  int
}

func (l *freeLock) Lock(ctx context.Context) (context.Context, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.locked = true
	l.locks++
	return ctx, nil
}

func (l *freeLock) Unlock(context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.locked = false
	return nil
}

func (l *freeLock) WaitForLock(ctx context.Context) (context.Context, error) { return l.Lock(ctx) }
func (l *freeLock) WaitForUnlock(context.Context) error                      { return nil }

func (l *freeLock) state() (locked bool, locks int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.locked, l.locks
}

// balances is a projection rebuilt from the current state of every account.
type balances struct {
	name string

	mu      sync.Mutex
	flushed map[ids.AggID]int64
}

func (b *balances) Name() string { return b.name }

func (b *balances) Steps() []postgresql.ProjectionMigrationStep[ids.AggID] {
	return []postgresql.ProjectionMigrationStep[ids.AggID]{{AggregateKind: test.KindAccount}}
}

func (b *balances) Flush(_ context.Context, meta store.AggregateMetadata[ids.AggID], agg eventsourcing.Aggregater[ids.AggID]) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.flushed[meta.ID] = agg.(*test.Account).Balance()
	return nil
}

func (b *balances) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.flushed)
}

func TestMigrateConsistentProjection(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	db := connect(t, dbConfig)
	r, err := postgresql.NewStoreWithURL(dbConfig.URL(), postgresql.WithEventsTable[ids.AggID](test.RandStr("events")))
	require.NoError(t, err)
	es, err := eventsourcing.NewEventStore[*test.Account](r, test.NewJSONCodec())
	require.NoError(t, err)

	// more aggregates than a page of the migration
	const accounts = 105
	want := map[ids.AggID]int64{}
	for i := range accounts {
		acc, err := test.NewAccount("Paulo", 100)
		require.NoError(t, err)
		require.NoError(t, acc.Deposit(int64(i)))
		require.NoError(t, es.Create(ctx, acc))
		want[acc.GetID()] = 100 + int64(i)
	}

	getByID := func(ctx context.Context, aggregateID string) (eventsourcing.Aggregater[ids.AggID], store.AggregateMetadata[ids.AggID], error) {
		id, err := ids.Parse(aggregateID)
		if err != nil {
			return nil, store.AggregateMetadata[ids.AggID]{}, err
		}
		acc, err := es.Retrieve(ctx, id)
		if err != nil {
			return nil, store.AggregateMetadata[ids.AggID]{}, err
		}
		events, err := r.GetAggregateEvents(ctx, id, -1)
		if err != nil {
			return nil, store.AggregateMetadata[ids.AggID]{}, err
		}
		last := events[len(events)-1]
		return acc, store.AggregateMetadata[ids.AggID]{
			Type:      test.KindAccount,
			ID:        id,
			Version:   last.AggregateVersion,
			UpdatedAt: last.CreatedAt,
		}, nil
	}

	done := func(name string) bool {
		var count int
		// the table is created by the migration
		if err := db.Get(&count, "SELECT count(*) FROM projection_migration WHERE name = $1", name); err != nil {
			return false
		}
		return count == 1
	}

	lock := &freeLock{}
	proj := &balances{name: test.RandStr("balances"), flushed: map[ids.AggID]int64{}}
	require.NoError(t, r.MigrateConsistentProjection(ctx, logger, lock, proj, getByID))
	require.Eventually(t, func() bool { return done(proj.name) }, 30*time.Second, 50*time.Millisecond, "flushed %d of %d", proj.count(), accounts)

	// every aggregate was flushed with its state, under the lock, which was released in the end
	require.Equal(t, want, proj.flushed)
	locked, locks := lock.state()
	require.False(t, locked)
	require.Equal(t, 1, locks)

	// each aggregate got a marker event, which blocks a concurrent change made from an older version
	for id := range want {
		events, err := r.GetAggregateEvents(ctx, id, -1)
		require.NoError(t, err)
		require.Len(t, events, 3)
		require.Equal(t, eventsourcing.KindNoOpEvent, events[2].Kind)
		require.Equal(t, uint32(3), events[2].AggregateVersion)
		require.Positive(t, events[2].ID.Compare(events[1].ID))
		break
	}

	// the aggregates are still usable
	for id, balance := range want {
		require.NoError(t, es.Update(ctx, id, func(a *test.Account) (*test.Account, error) {
			return a, a.Deposit(1)
		}))
		acc, err := es.Retrieve(ctx, id)
		require.NoError(t, err)
		require.Equal(t, balance+1, acc.Balance())
		break
	}

	// a projection that was migrated is not migrated again
	again := &balances{name: proj.name, flushed: map[ids.AggID]int64{}}
	require.NoError(t, r.MigrateConsistentProjection(ctx, logger, lock, again, getByID))
	time.Sleep(500 * time.Millisecond)
	require.Zero(t, again.count())
	_, locks = lock.state()
	require.Equal(t, 1, locks, "it should not even take the lock")
}
