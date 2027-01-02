//go:build pg

package pg

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/postgresql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/test/storetests"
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
	// onFlush is optional
	onFlush func(meta store.AggregateMetadata[ids.AggID])

	mu      sync.Mutex
	flushed map[ids.AggID]int64
}

func (b *balances) Name() string { return b.name }

func (b *balances) Steps() []postgresql.ProjectionMigrationStep[ids.AggID] {
	return []postgresql.ProjectionMigrationStep[ids.AggID]{{AggregateKind: test.KindAccount}}
}

func (b *balances) Flush(_ context.Context, meta store.AggregateMetadata[ids.AggID], agg eventsourcing.Aggregater[ids.AggID]) error {
	if b.onFlush != nil {
		b.onFlush(meta)
	}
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

// accountByID returns the function that gives the current state of an account to the migration.
func accountByID(
	es eventsourcing.EventStore[*test.Account, ids.AggID, *ids.AggID],
	r *postgresql.EsRepository[ids.AggID, *ids.AggID],
) func(context.Context, string) (eventsourcing.Aggregater[ids.AggID], store.AggregateMetadata[ids.AggID], error) {
	return func(ctx context.Context, aggregateID string) (eventsourcing.Aggregater[ids.AggID], store.AggregateMetadata[ids.AggID], error) {
		var meta store.AggregateMetadata[ids.AggID]
		id, err := ids.Parse(aggregateID)
		if err != nil {
			return nil, meta, err
		}
		acc, err := es.Retrieve(ctx, id)
		if err != nil {
			return nil, meta, err
		}
		events, err := r.GetAggregateEvents(ctx, id, -1)
		if err != nil {
			return nil, meta, err
		}
		last := events[len(events)-1]
		meta = store.AggregateMetadata[ids.AggID]{
			Type:      test.KindAccount,
			ID:        id,
			Version:   last.AggregateVersion,
			UpdatedAt: last.CreatedAt,
		}
		return acc, meta, nil
	}
}

func waitMigrated(t *testing.T, db *sqlx.DB, proj *balances) {
	t.Helper()
	require.Eventually(t, func() bool {
		var count int
		// the table is created by the migration
		err := db.Get(&count, "SELECT count(*) FROM projection_migration WHERE name = $1", proj.name)
		return err == nil && count == 1
	}, 30*time.Second, 50*time.Millisecond, "projection %s was not migrated", proj.name)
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

	getByID := accountByID(es, r)
	lock := &freeLock{}
	proj := &balances{name: test.RandStr("balances"), flushed: map[ids.AggID]int64{}}
	require.NoError(t, r.MigrateConsistentProjection(ctx, logger, lock, proj, getByID))
	waitMigrated(t, db, proj)

	// every aggregate was flushed with its state, under the lock, which was released in the end
	// the lock is released after the projection is marked as migrated
	require.Eventually(t, func() bool {
		locked, _ := lock.state()
		return !locked
	}, 10*time.Second, 10*time.Millisecond, "the lock was not released")
	require.Equal(t, want, proj.flushed)
	_, locks := lock.state()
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

func TestMigrateConsistentProjectionKeepsTheStreamUsable(t *testing.T) {
	t.Parallel()

	db := connect(t, dbConfig)
	table := test.RandStr("events")
	r, err := postgresql.NewStoreWithURL(
		dbConfig.URL(),
		postgresql.WithEventsTable[ids.AggID](table),
		postgresql.WithDiscriminatorKeys[ids.AggID](storetests.TenantKey),
	)
	require.NoError(t, err)
	es, err := eventsourcing.NewEventStore[*test.Account](r, test.NewJSONCodec())
	require.NoError(t, err)

	tenant := eventsourcing.Discriminator{storetests.TenantKey: "acme"}
	acme := eventsourcing.SetCtxDiscriminator(t.Context(), tenant)
	create := func(ctx context.Context) ids.AggID {
		t.Helper()
		acc, err := test.NewAccount("Paulo", 100)
		require.NoError(t, err)
		require.NoError(t, es.Create(ctx, acc))
		return acc.GetID()
	}
	withTenant, without := create(acme), create(t.Context())

	// an ID can be later than the creation time of its event
	ahead := eventid.NewWithTime(time.Now().Add(time.Hour))
	_, err = db.Exec("UPDATE "+table+" SET id = $1 WHERE aggregate_id = $2", ahead.String(), withTenant.String())
	require.NoError(t, err)

	proj := &balances{name: test.RandStr("balances"), flushed: map[ids.AggID]int64{}}
	require.NoError(t, r.MigrateConsistentProjection(t.Context(), logger, &freeLock{}, proj, accountByID(es, r)))
	waitMigrated(t, db, proj)

	for _, tt := range []struct {
		name string
		ctx  context.Context
		id   ids.AggID
		disc eventsourcing.Discriminator
	}{
		{"with a tenant", acme, withTenant, tenant},
		{"without a tenant", t.Context(), without, eventsourcing.Discriminator{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			events, err := r.GetAggregateEvents(t.Context(), tt.id, -1)
			require.NoError(t, err)
			require.Len(t, events, 2)
			created, noop := events[0], events[1]
			require.Equal(t, eventsourcing.KindNoOpEvent, noop.Kind)
			assert.Equal(t, tt.disc, noop.Discriminator)
			assert.Positive(t, noop.ID.Compare(created.ID), "the marker must come after the event before it")
			assert.WithinDuration(t, created.CreatedAt, noop.CreatedAt, time.Minute)

			assert.NoError(t, es.Update(tt.ctx, tt.id, func(a *test.Account) (*test.Account, error) {
				return a, a.Deposit(1)
			}))
			acc, err := es.Retrieve(tt.ctx, tt.id)
			require.NoError(t, err)
			assert.Equal(t, int64(101), acc.Balance())
		})
	}
}

func TestMigrateConsistentProjectionWithAConcurrentChange(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	db := connect(t, dbConfig)
	r, err := postgresql.NewStoreWithURL(dbConfig.URL(), postgresql.WithEventsTable[ids.AggID](test.RandStr("events")))
	require.NoError(t, err)
	es, err := eventsourcing.NewEventStore[*test.Account](r, test.NewJSONCodec())
	require.NoError(t, err)
	acc, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	require.NoError(t, es.Create(ctx, acc))

	// the account changes after its state was read, but before the marker is added
	var flushes int
	var updateErr error
	proj := &balances{name: test.RandStr("balances"), flushed: map[ids.AggID]int64{}}
	proj.onFlush = func(meta store.AggregateMetadata[ids.AggID]) {
		flushes++
		if flushes == 1 {
			updateErr = es.Update(ctx, meta.ID, func(a *test.Account) (*test.Account, error) { return a, a.Deposit(10) })
		}
	}
	require.NoError(t, r.MigrateConsistentProjection(ctx, logger, &freeLock{}, proj, accountByID(es, r)))
	waitMigrated(t, db, proj)

	require.NoError(t, updateErr)
	require.Equal(t, 2, flushes, "it must be flushed again with the new state")
	require.Equal(t, int64(110), proj.flushed[acc.GetID()])
}

func TestMigrateConsistentProjectionRefusesUndeclaredDiscriminators(t *testing.T) {
	t.Parallel()

	table := test.RandStr("events")
	_, err := postgresql.NewStoreWithURL(
		dbConfig.URL(),
		postgresql.WithEventsTable[ids.AggID](table),
		postgresql.WithDiscriminatorKeys[ids.AggID](storetests.TenantKey),
	)
	require.NoError(t, err)
	r, err := postgresql.NewStoreWithURL(dbConfig.URL(), postgresql.WithEventsTable[ids.AggID](table))
	require.NoError(t, err)
	es, err := eventsourcing.NewEventStore[*test.Account](r, test.NewJSONCodec())
	require.NoError(t, err)

	proj := &balances{name: test.RandStr("balances"), flushed: map[ids.AggID]int64{}}
	err = r.MigrateConsistentProjection(t.Context(), logger, &freeLock{}, proj, accountByID(es, r))
	require.ErrorContains(t, err, "'tenant' must be declared")
}
