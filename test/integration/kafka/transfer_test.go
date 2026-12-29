//go:build integration

package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/examples/transfer"
	"github.com/quintans/eventsourcing/projection"
	pkafka "github.com/quintans/eventsourcing/projection/kafka"
	"github.com/quintans/eventsourcing/sink/kafka"
	"github.com/quintans/eventsourcing/store/mysql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/test/integration"
	"github.com/quintans/eventsourcing/util/ids"
)

// TestTransferProcess runs the example of the process manager with a database and a message bus.
func TestTransferProcess(t *testing.T) {
	t.Parallel()

	eventsTable := test.RandStr("events")
	db, err := sqlx.Open("mysql", dbConfig.URL())
	require.NoError(t, err)
	defer db.Close()
	deadlines, err := transfer.NewSQLDeadlines(t.Context(), db, test.RandStr("deadlines"))
	require.NoError(t, err)
	repo, err := mysql.NewStoreWithURL(
		dbConfig.URL(),
		mysql.WithEventsTable[ids.AggID](eventsTable),
		mysql.WithTxHandler(transfer.DeadlineHandler(deadlines, time.Hour)),
	)
	require.NoError(t, err)
	accounts, err := eventsourcing.NewEventStore[*transfer.Account](repo, transfer.NewCodec())
	require.NoError(t, err)
	transfers, err := eventsourcing.NewEventStore[*transfer.Transfer](repo, transfer.NewCodec())
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	topic := test.RandStr("transfers")
	sinker, err := kafka.NewSink[ids.AggID](logger, &integration.MockKVStore{}, topic, kafkaUris, nil)
	require.NoError(t, err)
	defer func() {
		cancel()
		time.Sleep(time.Second)
		sinker.Close()
	}()
	integration.EventForwarderWorker(t, ctx, logger, dbConfig.DBConfig, sinker, mysql.WithFeedEventsTable[ids.AggID](eventsTable))

	process, err := transfer.NewProcess(repo)
	require.NoError(t, err)
	open := func(money int64) ids.AggID {
		t.Helper()
		a, err := transfer.OpenAccount(money)
		require.NoError(t, err)
		require.NoError(t, accounts.Create(ctx, a))
		return a.GetID()
	}
	from, to, closed := open(100), open(0), open(0)
	require.NoError(t, accounts.Update(ctx, closed, func(a *transfer.Account) (*transfer.Account, error) { return a, a.Close() }))

	// the process took too long to start for this one
	expired, err := process.Request(ctx, from, to, 10)
	require.NoError(t, err)
	require.NoError(t, process.ExpireOverdue(ctx, deadlines, time.Now().Add(2*time.Hour)))

	// one is requested before the process starts
	first, err := process.Request(ctx, from, to, 30)
	require.NoError(t, err)

	sub, err := pkafka.NewSubscriberWithBrokers[ids.AggID](ctx, logger, kafkaUris, topic, nil)
	require.NoError(t, err)
	projector := projection.Project(logger, nil, repo, sub, process, &integration.MockKVStore{}, 1)
	ok, err := projector.Start(ctx)
	require.NoError(t, err)
	require.True(t, ok)

	refunded, err := process.Request(ctx, from, closed, 20)
	require.NoError(t, err)
	refused, err := process.Request(ctx, from, to, 1000)
	require.NoError(t, err)

	for id, want := range map[ids.AggID]transfer.Status{
		first:    transfer.Completed,
		expired:  transfer.Failed,
		refunded: transfer.Failed,
		refused:  transfer.Failed,
	} {
		require.Eventually(t, func() bool {
			tr, err := transfers.Retrieve(ctx, id)
			return err == nil && tr.Status() == want
		}, time.Minute, 100*time.Millisecond, "transfer %s should be %s", id, want)
	}
	for id, want := range map[ids.AggID]int64{from: 70, to: 30, closed: 0} {
		a, err := accounts.Retrieve(ctx, id)
		require.NoError(t, err)
		require.Equal(t, want, a.Balance())
	}
	overdue, err := deadlines.Overdue(ctx, time.Now().Add(2*time.Hour))
	require.NoError(t, err)
	require.Empty(t, overdue)
}
