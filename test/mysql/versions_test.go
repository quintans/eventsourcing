//go:build mysql

package mysql

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/store/mysql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/test/storetests"
	"github.com/quintans/eventsourcing/util/ids"
)

func TestSnapshotVersionsAndIdempotencyKeys(t *testing.T) {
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

	storetests.Run(t, open())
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
			"ALTER TABLE " + snapshots + " DROP COLUMN state_version",
		} {
			_, err := db.Exec(stmt)
			require.NoError(t, err)
		}
	})
}
