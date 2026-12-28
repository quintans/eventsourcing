//go:build mysql

package mysql

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/store/mysql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/test/storetests"
	"github.com/quintans/eventsourcing/util/ids"
)

func TestFeedDeliversTheMetadata(t *testing.T) {
	eventsTable := test.RandStr("events")
	repository, err := mysql.NewStoreWithURL(dbConfig.URL(), mysql.WithEventsTable[ids.AggID](eventsTable))
	require.NoError(t, err)
	es, err := eventsourcing.NewEventStore[*test.Account](repository, test.NewJSONCodec())
	require.NoError(t, err)
	acc, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	require.NoError(t, es.Create(eventsourcing.SetCtxMetadata(t.Context(), storetests.Metadata), acc))
	require.NoError(t, es.Update(t.Context(), acc.GetID(), func(a *test.Account) (*test.Account, error) {
		return a, a.Deposit(1)
	}))

	f := feedFixture{data: test.NewMockSinkData[ids.AggID](), feedErr: make(chan error, 1)}
	feed, err := mysql.NewFeed[ids.AggID](
		logger,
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

	f.requireEvents(t, "AccountCreated", "MoneyDeposited")
	require.Equal(t, storetests.Metadata, f.data.GetEvents()[0].Metadata)
	require.Nil(t, f.data.GetEvents()[1].Metadata)
	cancel()
	require.NoError(t, <-f.feedErr)
}
