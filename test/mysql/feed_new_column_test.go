//go:build mysql

package mysql

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/encoding"
	"github.com/quintans/eventsourcing/store/mysql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/util/ids"
)

// The binlog can have rows from before a column was added to the events table, which have fewer columns than the table.
func TestFeedReadsRowsFromBeforeAColumnWasAdded(t *testing.T) {
	eventsTable := test.RandStr("events")
	repository, err := mysql.NewStoreWithURL(dbConfig.URL(), mysql.WithEventsTable[ids.AggID](eventsTable))
	require.NoError(t, err)
	es, err := eventsourcing.NewEventStore[*test.Account](repository, test.NewJSONCodec())
	require.NoError(t, err)
	// the feed reads the events from the binlog, instead of from the table
	db := connect(t, dbConfig)
	defer db.Close()
	start := binlogEnd(t, db)
	acc, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	require.NoError(t, es.Create(t.Context(), acc))

	// adds a column
	repository, err = mysql.NewStoreWithURL(
		dbConfig.URL(),
		mysql.WithEventsTable[ids.AggID](eventsTable),
		mysql.WithDiscriminatorKeys[ids.AggID](tenantKey),
	)
	require.NoError(t, err)
	es, err = eventsourcing.NewEventStore[*test.Account](repository, test.NewJSONCodec())
	require.NoError(t, err)
	acc, err = test.NewAccount("Pereira", 100)
	require.NoError(t, err)
	require.NoError(t, es.Create(withTenant(t.Context(), "acme"), acc))

	f := feedFixture{data: test.NewMockSinkData[ids.AggID](), feedErr: make(chan error, 1)}
	f.data.SetLastResumes(map[uint32]encoding.Base64{1: start})
	feed, err := mysql.NewFeed[ids.AggID](
		slog.New(slog.DiscardHandler),
		mysql.DBConfig{
			Host:     dbConfig.Host,
			Port:     dbConfig.Port,
			Database: dbConfig.Database,
			Username: dbConfig.Username,
			Password: dbConfig.Password,
		},
		test.NewMockSink(f.data, 1, 1, 1),
		mysql.WithFeedEventsTable[ids.AggID](eventsTable),
		mysql.WithFlavour[ids.AggID](Flavour()),
	)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { f.feedErr <- feed.Run(ctx) }()

	f.requireEvents(t, "AccountCreated", "AccountCreated")
	require.Empty(t, f.data.GetEvents()[0].Discriminator)
	require.Equal(t, eventsourcing.Discriminator{tenantKey: "acme"}, f.data.GetEvents()[1].Discriminator)
	cancel()
	require.NoError(t, <-f.feedErr)
}
