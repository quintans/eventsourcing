//go:build mysql

package mysql

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/encoding"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/util/ids"
)

// The feed delivers the creation time that the store returns, whatever the time zones of the server and of the process are.
// TestMain sets the one of the process. It is not parallel because it changes the one of the server.
func TestFeedDeliversTheCreationTime(t *testing.T) {
	db := connect(t, dbConfig)
	defer db.Close()
	var original string
	require.NoError(t, db.Get(&original, "SELECT @@GLOBAL.time_zone"))
	defer func() {
		_, err := db.Exec("SET GLOBAL time_zone = ?", original)
		require.NoError(t, err)
	}()

	for _, zone := range []string{"+00:00", "+09:00", "-03:30"} {
		t.Run(zone, func(t *testing.T) {
			// for the new connections
			_, err := db.Exec("SET GLOBAL time_zone = ?", zone)
			require.NoError(t, err)

			f := newRecoveryFixture(t)
			// one from the table and the other from the binlog
			id := f.create(t, t.Context())
			stop := f.run(t, nil)
			f.requireVersions(t, 1)
			f.deposit(t, id)
			f.requireVersions(t, 1, 2)
			stop()

			want, err := f.repo.GetEvents(t.Context(), eventid.Zero, eventid.Max, 0, store.Filter{})
			require.NoError(t, err)
			require.Len(t, want, 2)
			for i, e := range f.data.GetEvents() {
				require.WithinDuration(t, e.ID.Time(), want[i].CreatedAt, 2*time.Second)
				require.True(t, want[i].CreatedAt.Equal(e.CreatedAt), "event %d: stored %s, delivered %s", i+1, want[i].CreatedAt, e.CreatedAt)
			}
		})
	}
}

// The offset of a server with daylight saving time depends on when the event was saved.
func TestFeedDeliversTheCreationTimeWithDaylightSaving(t *testing.T) {
	db := connect(t, dbConfig)
	defer db.Close()
	var original string
	require.NoError(t, db.Get(&original, "SELECT @@GLOBAL.time_zone"))
	_, err := db.Exec("SET GLOBAL time_zone = 'Europe/Lisbon'")
	require.NoError(t, err)
	defer func() {
		_, err := db.Exec("SET GLOBAL time_zone = ?", original)
		require.NoError(t, err)
	}()

	f := newRecoveryFixture(t)
	f.data.SetLastResumes(map[uint32]encoding.Base64{1: binlogEnd(t, f.db)})
	// around the change of 2026-03-29 01:00 UTC, when 01:00 becomes 02:00, and in the summer
	times := []time.Time{
		time.Date(2026, 3, 29, 0, 59, 59, 0, time.UTC),
		time.Date(2026, 3, 29, 2, 0, 0, 0, time.UTC),
		time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC),
		time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC),
	}
	id := f.create(t, t.Context())
	for i, at := range times {
		_, _, err := f.repo.SaveEvent(t.Context(), &eventsourcing.EventRecord[ids.AggID]{
			AggregateID:   id,
			Version:       uint32(i + 1),
			AggregateKind: test.KindAccount,
			CreatedAt:     at,
			Details:       []eventsourcing.EventRecordDetail{{ID: eventid.New(), Kind: "MoneyDeposited", Body: []byte("{}")}},
		})
		require.NoError(t, err)
	}

	stop := f.run(t, nil)
	f.requireVersions(t, 1, 2, 3, 4, 5)
	stop()
	for i, at := range times {
		require.True(t, at.Equal(f.data.GetEvents()[i+1].CreatedAt), "saved %s, delivered %s", at, f.data.GetEvents()[i+1].CreatedAt)
	}
}
