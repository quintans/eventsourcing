//go:build mysql

package mysql

import (
	"database/sql"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/store/mysql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/test/storetests"
	"github.com/quintans/eventsourcing/util/ids"
)

func TestSnapshotVersionsIdempotencyKeysAndMetadata(t *testing.T) {
	t.Parallel()

	events, snapshots := test.RandStr("events"), test.RandStr("snapshots")
	open := func() eventsourcing.EsRepository[ids.AggID] {
		r, err := mysql.NewStoreWithURL(
			dbConfig.URL(),
			mysql.WithEventsTable[ids.AggID](events),
			mysql.WithSnapshotsTable[ids.AggID](snapshots),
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
		r, err := mysql.NewStoreWithURL(
			dbConfig.URL(),
			mysql.WithEventsTable[ids.AggID](events),
			mysql.WithSnapshotsTable[ids.AggID](snapshots),
		)
		if err != nil {
			t.Error(err) // it can run in another goroutine
		}
		return r
	}

	storetests.RunUpgrade(t, open, func() {
		db := connect(t, dbConfig)
		defer db.Close()
		for _, stmt := range []string{
			"DROP INDEX evt_idem_key_uk ON " + events,
			"ALTER TABLE " + events + " DROP COLUMN idempotency_key",
			"ALTER TABLE " + events + " DROP COLUMN metadata",
			"ALTER TABLE " + snapshots + " DROP COLUMN state_version",
		} {
			_, err := db.Exec(stmt)
			require.NoError(t, err)
		}
	})
}

func TestSeveralInstancesCreateTheStore(t *testing.T) {
	t.Parallel()

	for range 5 {
		events, snapshots := test.RandStr("events"), test.RandStr("snapshots")
		var wg sync.WaitGroup
		for range 6 {
			wg.Go(func() {
				db, err := sql.Open("mysql", dbConfig.URL())
				if err != nil {
					t.Error(err)
					return
				}
				defer db.Close()
				_, err = mysql.NewStore(
					db,
					mysql.WithEventsTable[ids.AggID](events),
					mysql.WithSnapshotsTable[ids.AggID](snapshots),
					mysql.WithDiscriminatorKeys[ids.AggID](tenantKey),
				)
				if err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
	}
}
