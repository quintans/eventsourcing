package memory_test

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/memory"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/test/storetests"
	"github.com/quintans/eventsourcing/util/ids"
)

func TestStore(t *testing.T) {
	repo := memory.NewStore[ids.AggID](memory.WithSnapshots())
	storetests.Run(t, repo)
	storetests.RunMigration(t, repo)
}

func TestFilters(t *testing.T) {
	repo := memory.NewStore[ids.AggID](memory.WithDiscriminatorKeys(storetests.TenantKey))
	storetests.RunFilters(t, repo)

	filter := store.Filter{}
	filter.Discriminator.Add("other", "x")
	_, err := repo.GetEvents(t.Context(), eventid.Zero, eventid.New(), 0, filter)
	require.ErrorContains(t, err, "'other' was not declared")
}

func newAccount(t *testing.T, es eventsourcing.EventStore[*test.Account, ids.AggID, *ids.AggID]) ids.AggID {
	t.Helper()
	acc, err := test.NewAccount("Paulo Pereira", 100)
	require.NoError(t, err)
	require.NoError(t, acc.Deposit(10))
	require.NoError(t, es.Create(t.Context(), acc))
	return acc.GetID()
}

func TestSnapshotsAreOptional(t *testing.T) {
	repo := memory.NewStore[ids.AggID]()
	_, err := eventsourcing.NewEventStore[*test.Account](repo, test.NewJSONCodec(), eventsourcing.EsSnapshotThreshold(1))
	require.Error(t, err)
	require.Error(t, repo.SaveSnapshot(t.Context(), &eventsourcing.Snapshot[ids.AggID]{}))
}

func TestRepositoryDiscriminator(t *testing.T) {
	repo := memory.NewStore[ids.AggID](
		memory.WithDiscriminatorKeys("tenant", "region"),
		// the keys are lowered, and the ones that were not declared are ignored
		memory.WithDiscriminator(eventsourcing.Discriminator{"Tenant": "acme", "other": "x"}),
		memory.WithDiscriminatorHook(func(c *store.DiscriminatorHookContext) eventsourcing.Discriminator {
			return eventsourcing.Discriminator{"region": "eu"}
		}),
	)
	es, err := eventsourcing.NewEventStore[*test.Account](repo, test.NewJSONCodec())
	require.NoError(t, err)
	id := newAccount(t, es)

	events, err := repo.GetAggregateEvents(t.Context(), id, -1)
	require.NoError(t, err)
	require.Len(t, events, 2)
	require.Equal(t, eventsourcing.Discriminator{"tenant": "acme", "region": "eu"}, events[0].Discriminator)
}

// Changing what goes in or comes out must not change what is saved.
func TestNothingIsSharedWithTheOutside(t *testing.T) {
	repo := memory.NewStore[ids.AggID](memory.WithSnapshots(), memory.WithDiscriminatorKeys("tenant"))
	ctx := eventsourcing.SetCtxDiscriminator(t.Context(), eventsourcing.Discriminator{"tenant": "acme"})
	id := ids.New()
	body, meta := []byte("body"), eventsourcing.Metadata{"actor": "u-1"}
	eid, _, err := repo.SaveEvent(ctx, &eventsourcing.EventRecord[ids.AggID]{
		AggregateID: id, Metadata: meta,
		Details: []eventsourcing.EventRecordDetail{{ID: eventid.New(), Kind: "A", Body: body}},
	})
	require.NoError(t, err)
	require.NoError(t, repo.SaveSnapshot(ctx, &eventsourcing.Snapshot[ids.AggID]{ID: eid, AggregateID: id, Body: body}))
	body[0], meta["actor"] = 'X', "X"

	for range 2 {
		one, err := repo.GetAggregateEvents(ctx, id, -1)
		require.NoError(t, err)
		all, err := repo.GetEvents(ctx, eventid.Zero, eid, 0, store.Filter{})
		require.NoError(t, err)
		for _, e := range append(one, all...) {
			require.Equal(t, "body", string(e.Body))
			require.Equal(t, "u-1", e.Metadata["actor"])
			require.Equal(t, "acme", e.Discriminator["tenant"])
			e.Body[0], e.Metadata["actor"], e.Discriminator["tenant"] = 'X', "X", "X"
		}
		snap, err := repo.GetSnapshot(ctx, id)
		require.NoError(t, err)
		require.Equal(t, "body", string(snap.Body))
		snap.Body[0], snap.Discriminator["tenant"] = 'X', "X"
	}
}

func TestCanceledContext(t *testing.T) {
	repo := memory.NewStore[ids.AggID]()
	es, err := eventsourcing.NewEventStore[*test.Account](repo, test.NewJSONCodec())
	require.NoError(t, err)
	id := newAccount(t, es)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = es.Retrieve(ctx, id)
	require.ErrorIs(t, err, context.Canceled)
	acc, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	require.ErrorIs(t, es.Create(ctx, acc), context.Canceled)
	_, err = es.Retrieve(t.Context(), acc.GetID())
	require.ErrorIs(t, err, eventsourcing.ErrUnknownAggregateID)
}

func TestMigrationWithSnapshots(t *testing.T) {
	repo := memory.NewStore[ids.AggID](memory.WithSnapshots())
	es, err := eventsourcing.NewEventStore[*test.Account](repo, test.NewJSONCodec(), eventsourcing.EsSnapshotThreshold(2))
	require.NoError(t, err)
	accounts := []ids.AggID{newAccount(t, es), newAccount(t, es), newAccount(t, es)}

	codec := test.NewJSONCodecWithUpcaster()
	es2, err := eventsourcing.NewEventStore[*test.AccountV2](repo, codec, eventsourcing.EsSnapshotThreshold(2))
	require.NoError(t, err)
	changed := false
	handler := func(events []*eventsourcing.Event[ids.AggID]) ([]*eventsourcing.EventMigration, error) {
		if !changed {
			// the aggregate changes during its migration, which starts again. The repository can be used here
			changed = true
			require.NoError(t, es.Update(t.Context(), events[0].AggregateID, func(a *test.Account) (*test.Account, error) {
				return a, a.Deposit(5)
			}))
		}
		var out []*eventsourcing.EventMigration
		for _, e := range events {
			m := eventsourcing.DefaultEventMigration(e)
			if e.Kind == test.KindAccountCreated {
				m, err = test.MigrateAccountCreated(e, codec)
				if err != nil {
					return nil, err
				}
			}
			out = append(out, m)
		}
		return out, nil
	}
	require.NoError(t, es2.MigrateInPlaceCopyReplace(t.Context(), 1, 2, handler,
		test.KindAccountV2, test.KindAccount, []eventsourcing.Kind{test.KindAccountCreated}))

	var total int64
	for _, id := range accounts {
		acc, err := es2.Retrieve(t.Context(), id)
		require.NoError(t, err)
		total += acc.Balance()
		snap, err := repo.GetSnapshot(t.Context(), id)
		require.NoError(t, err)
		require.Equal(t, test.KindAccountV2, snap.AggregateKind)
		events, err := repo.GetAggregateEvents(t.Context(), id, -1)
		require.NoError(t, err)
		require.True(t, events[0].Migrated)
		require.Equal(t, test.KindAccountV2, events[0].AggregateKind)
		require.Equal(t, events[len(events)-1].ID, snap.ID)
	}
	require.Equal(t, int64(335), total)
}

func TestMigrationThatKeepsTheMigratedKindFails(t *testing.T) {
	repo := memory.NewStore[ids.AggID]()
	es, err := eventsourcing.NewEventStore[*test.Account](repo, test.NewJSONCodec())
	require.NoError(t, err)
	newAccount(t, es)
	err = es.MigrateInPlaceCopyReplace(t.Context(), 1, 0,
		func(events []*eventsourcing.Event[ids.AggID]) ([]*eventsourcing.EventMigration, error) {
			var out []*eventsourcing.EventMigration
			for _, e := range events {
				out = append(out, eventsourcing.DefaultEventMigration(e))
			}
			return out, nil
		},
		test.KindAccount, test.KindAccount, []eventsourcing.Kind{test.KindAccountCreated})
	require.ErrorContains(t, err, "already migrated")
}

func TestConcurrentUse(t *testing.T) {
	repo := memory.NewStore[ids.AggID](memory.WithSnapshots())
	es, err := eventsourcing.NewEventStore[*test.Account](repo, test.NewJSONCodec(), eventsourcing.EsSnapshotThreshold(2))
	require.NoError(t, err)
	id := newAccount(t, es)

	var wg sync.WaitGroup
	var mu sync.Mutex
	saved := int64(0)
	for range 8 {
		wg.Go(func() {
			for range 50 {
				err := es.Update(t.Context(), id, func(a *test.Account) (*test.Account, error) { return a, a.Deposit(1) })
				if err == nil {
					mu.Lock()
					saved++
					mu.Unlock()
				}
				_, _ = repo.GetEvents(t.Context(), eventid.Zero, eventid.New(), 0, store.Filter{})
				_ = es.Forget(t.Context(), eventsourcing.ForgetRequest[ids.AggID]{AggregateID: id, EventKind: test.KindAccountCreated},
					func(k eventsourcing.Kinder) (eventsourcing.Kinder, error) { return k, nil })
			}
		})
	}
	wg.Wait()
	acc, err := es.Retrieve(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, 110+saved, acc.Balance())
}

func TestMigrationKeepsTheDiscriminators(t *testing.T) {
	repo := memory.NewStore[ids.AggID](memory.WithSnapshots(), memory.WithDiscriminatorKeys(storetests.TenantKey))
	storetests.RunMigrationDiscriminators(t, repo)
}
