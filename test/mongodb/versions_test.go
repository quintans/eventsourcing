//go:build mongo

package mongodb

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/store/mongodb"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/test/storetests"
	"github.com/quintans/eventsourcing/util/ids"
)

func TestSnapshotVersionsIdempotencyKeysAndMetadata(t *testing.T) {
	t.Parallel()

	events, snapshots := test.RandStr("events"), test.RandStr("snapshots")
	open := func() eventsourcing.EsRepository[ids.AggID] {
		r, err := mongodb.NewStoreWithURI(
			context.Background(),
			dbConfig.URL(), dbConfig.Database,
			mongodb.WithEventsCollection[ids.AggID](events),
			mongodb.WithSnapshotsCollection[ids.AggID](snapshots),
		)
		if err != nil {
			t.Error(err) // it can run in another goroutine
		}
		return r
	}

	repo := open()
	storetests.Run(t, repo)
	storetests.RunMigration(t, repo)
}

func TestUpgradeOfAStoreFromAnOlderRelease(t *testing.T) {
	t.Parallel()

	events, snapshots := test.RandStr("events"), test.RandStr("snapshots")
	open := func() eventsourcing.EsRepository[ids.AggID] {
		r, err := mongodb.NewStoreWithURI(
			context.Background(),
			dbConfig.URL(), dbConfig.Database,
			mongodb.WithEventsCollection[ids.AggID](events),
			mongodb.WithSnapshotsCollection[ids.AggID](snapshots),
		)
		if err != nil {
			t.Error(err) // it can run in another goroutine
		}
		return r
	}

	storetests.RunUpgrade(t, open, func() {
		r, err := mongodb.NewStoreWithURI[ids.AggID](context.Background(), dbConfig.URL(), dbConfig.Database)
		require.NoError(t, err)
		defer r.Close(context.Background())
		_, err = r.Client().Database(dbConfig.Database).Collection(events).Indexes().DropOne(context.Background(), "unique_idempotency_key")
		require.NoError(t, err)
	})
}
