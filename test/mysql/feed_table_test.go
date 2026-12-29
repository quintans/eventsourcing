//go:build mysql

package mysql

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/encoding"
	"github.com/quintans/eventsourcing/store/mysql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/util/ids"
)

// The binlog has the changes of all the tables of the server. The feed only delivers the events of its table.
func TestFeedIgnoresTheOtherTables(t *testing.T) {
	f := newRecoveryFixture(t)
	otherDB := test.RandStr("other")
	_, err := f.db.Exec("CREATE DATABASE " + otherDB)
	require.NoError(t, err)
	defer func() {
		_, err := f.db.Exec("DROP DATABASE " + otherDB)
		require.NoError(t, err)
	}()

	newOther := func(database, table string) recoveryFixture {
		cfg := dbConfig
		cfg.Database = database
		repo, err := mysql.NewStoreWithURL(cfg.URL(), mysql.WithEventsTable[ids.AggID](table))
		require.NoError(t, err)
		es, err := eventsourcing.NewEventStore[*test.Account](repo, test.NewJSONCodec())
		require.NoError(t, err)
		return recoveryFixture{repo: repo, es: es}
	}
	longer := newOther(dbConfig.Database, f.table+"_old")
	other := newOther(otherDB, f.table)

	// so that the feed reads all of them from the binlog
	f.data.SetLastResumes(map[uint32]encoding.Base64{1: binlogEnd(t, f.db)})
	longer.create(t, t.Context())
	other.create(t, t.Context())
	id := f.create(t, t.Context())

	stop := f.run(t, nil)
	f.requireVersions(t, 1)
	require.Equal(t, id, f.data.GetEvents()[0].AggregateID)
	stop()
}
