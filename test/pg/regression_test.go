//go:build pg

package pg

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/postgresql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/util/ids"
)

// Every stream with events to migrate must be migrated in a single call, with or without snapshots.
func TestMigrationOfSeveralAggregatesWithoutSnapshots(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	eventsTable := test.RandStr("events")
	r, err := postgresql.NewStoreWithURL(
		dbConfig.URL(),
		postgresql.WithEventsTable[ids.AggID](eventsTable),
	)
	require.NoError(t, err)

	es1, err := eventsourcing.NewEventStore[*test.Account](r, test.NewJSONCodec())
	require.NoError(t, err)

	var aggIDs []ids.AggID
	for _, owner := range []string{"Paulo Pereira", "Maria Silva", "Ana Costa"} {
		acc, err := test.NewAccount(owner, 100)
		require.NoError(t, err)
		acc.Deposit(20)
		require.NoError(t, es1.Create(ctx, acc))
		aggIDs = append(aggIDs, acc.GetID())
	}

	codec := test.NewJSONCodecWithUpcaster()
	es2, err := eventsourcing.NewEventStore[*test.AccountV2](r, codec)
	require.NoError(t, err)

	err = es2.MigrateInPlaceCopyReplace(ctx,
		1,
		0,
		func(events []*eventsourcing.Event[ids.AggID]) ([]*eventsourcing.EventMigration, error) {
			var migration []*eventsourcing.EventMigration
			for _, e := range events {
				m := eventsourcing.DefaultEventMigration(e)
				if e.Kind == test.KindAccountCreated {
					var er error
					m, er = test.MigrateAccountCreated(e, codec)
					if er != nil {
						return nil, er
					}
				}
				migration = append(migration, m)
			}
			return migration, nil
		},
		test.KindAccountV2,
		test.KindAccount,
		[]eventsourcing.Kind{test.KindAccountCreated},
	)
	require.NoError(t, err)

	db := connect(t, dbConfig)
	var pending int
	err = db.Get(&pending, fmt.Sprintf("SELECT count(*) FROM %s WHERE migration = 0 AND kind = 'AccountCreated'", eventsTable))
	require.NoError(t, err)
	require.Zero(t, pending, "all the streams should have been migrated")

	for _, id := range aggIDs {
		acc, err := es2.Retrieve(ctx, id)
		require.NoError(t, err)
		require.Equal(t, int64(120), acc.Balance())
	}
}

// A migration handler that gives back the events it was asked to replace can never finish.
func TestMigrationThatKeepsTheMigratedKindFails(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	r, err := postgresql.NewStoreWithURL(
		dbConfig.URL(),
		postgresql.WithEventsTable[ids.AggID](test.RandStr("events")),
	)
	require.NoError(t, err)

	es, err := eventsourcing.NewEventStore[*test.Account](r, test.NewJSONCodec())
	require.NoError(t, err)
	acc, err := test.NewAccount("Paulo Pereira", 100)
	require.NoError(t, err)
	require.NoError(t, es.Create(ctx, acc))

	err = es.MigrateInPlaceCopyReplace(ctx,
		1,
		0,
		func(events []*eventsourcing.Event[ids.AggID]) ([]*eventsourcing.EventMigration, error) {
			var migration []*eventsourcing.EventMigration
			for _, e := range events {
				migration = append(migration, eventsourcing.DefaultEventMigration(e))
			}
			return migration, nil
		},
		test.KindAccount,
		test.KindAccount,
		[]eventsourcing.Kind{test.KindAccountCreated},
	)
	require.ErrorContains(t, err, "already migrated")
}

// The schema is checked on every start, so opening an existing store must not try to recreate it.
func TestReopenStoreWithDiscriminatorKeys(t *testing.T) {
	t.Parallel()

	eventsTable := test.RandStr("events")
	snapshotsTable := test.RandStr("snapshots")
	for range 2 {
		_, err := postgresql.NewStoreWithURL(
			dbConfig.URL(),
			postgresql.WithEventsTable[ids.AggID](eventsTable),
			postgresql.WithSnapshotsTable[ids.AggID](snapshotsTable),
			postgresql.WithDiscriminatorKeys[ids.AggID]("tenant"),
		)
		require.NoError(t, err)
	}
}

func TestKVGetOfMissingKey(t *testing.T) {
	t.Parallel()

	kvStore, err := postgresql.NewKVStoreWithURL(dbConfig.URL(), test.RandStr("keyvalue"))
	require.NoError(t, err)

	_, err = kvStore.Get(context.Background(), "missing")
	require.ErrorIs(t, err, store.ErrResumeTokenNotFound)
}
