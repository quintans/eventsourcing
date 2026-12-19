//go:build pg

package wal

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/store/postgresql"
	"github.com/quintans/eventsourcing/test"
	tpg "github.com/quintans/eventsourcing/test/pg"
	"github.com/quintans/eventsourcing/util/ids"
)

type feedFixture struct {
	es          eventsourcing.EventStore[*test.Account, ids.AggID, *ids.AggID]
	data        *test.MockSinkData[ids.AggID]
	eventsTable string
	// feedErr receives what the feed returns when it stops
	feedErr chan error
}

// startFeed creates a store and a feed for it, connected through feedConfig, and waits for the feed to be streaming.
func startFeed(t *testing.T, ctx context.Context, feedConfig tpg.DBConfig) feedFixture {
	t.Helper()

	f := feedFixture{
		data:        test.NewMockSinkData[ids.AggID](),
		eventsTable: test.RandStr("events"),
		feedErr:     make(chan error, 1),
	}

	repository, err := postgresql.NewStoreWithURL(dbConfig.URL(), postgresql.WithEventsTable[ids.AggID](f.eventsTable))
	require.NoError(t, err)
	f.es, err = eventsourcing.NewEventStore[*test.Account](repository, test.NewJSONCodec())
	require.NoError(t, err)

	feed, err := postgresql.NewFeed[ids.AggID](
		feedConfig.ReplicationURL(), 1, 1,
		test.NewMockSink(f.data, 1, 1, 1),
		postgresql.WithFeedEventsTable[ids.AggID](f.eventsTable),
		postgresql.WithFeedBackoffMaxElapsedTime[ids.AggID](30*time.Second),
	)
	require.NoError(t, err)
	go func() { f.feedErr <- feed.Run(ctx) }()

	require.Eventually(t, func() bool { return f.replicationPID(t) != 0 }, 10*time.Second, 50*time.Millisecond, "the feed did not start streaming")

	return f
}

// replicationPID returns the server process streaming to the feed, or 0 if there is none.
func (f feedFixture) replicationPID(t *testing.T) int {
	t.Helper()

	db := connect(t)
	defer db.Close()

	var pid sql.NullInt64
	err := db.QueryRow("SELECT active_pid FROM pg_replication_slots WHERE slot_name = $1", f.eventsTable+"_pub_1").Scan(&pid)
	if err == sql.ErrNoRows {
		return 0
	}
	require.NoError(t, err)

	return int(pid.Int64)
}

// requireEvents waits for exactly these events, in this order.
func (f feedFixture) requireEvents(t *testing.T, kinds ...string) {
	t.Helper()

	got := func() []string {
		var out []string
		for _, e := range f.data.GetEvents() {
			out = append(out, e.Kind.String())
		}
		return out
	}
	require.Eventually(t, func() bool { return len(got()) >= len(kinds) }, 20*time.Second, 50*time.Millisecond, "got only %v", got())
	// gives time for an event delivered twice to show up
	time.Sleep(500 * time.Millisecond)
	require.Equal(t, kinds, got())
}

func connect(t *testing.T) *sql.DB {
	t.Helper()

	db, err := sql.Open("postgres", dbConfig.URL())
	require.NoError(t, err)
	return db
}

func TestFeedReconnectsAfterItsConnectionIsKilled(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := startFeed(t, ctx, dbConfig)

	acc, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	acc.Deposit(10)
	require.NoError(t, f.es.Create(ctx, acc))
	f.requireEvents(t, "AccountCreated", "MoneyDeposited")

	// the server drops the connection of the feed
	pid := f.replicationPID(t)
	db := connect(t)
	defer db.Close()
	var terminated bool
	require.NoError(t, db.QueryRow("SELECT pg_terminate_backend($1)", pid).Scan(&terminated))
	require.True(t, terminated)

	// saved while the feed is disconnected
	require.NoError(t, f.es.Update(ctx, acc.GetID(), func(a *test.Account) (*test.Account, error) {
		a.Withdraw(20)
		return a, nil
	}))

	// the feed comes back with another connection and delivers what it missed, without repeating what it delivered
	require.Eventually(t, func() bool {
		newPID := f.replicationPID(t)
		return newPID != 0 && newPID != pid
	}, 20*time.Second, 50*time.Millisecond, "the feed did not reconnect")
	f.requireEvents(t, "AccountCreated", "MoneyDeposited", "MoneyWithdrawn")

	// and it keeps streaming
	require.NoError(t, f.es.Update(ctx, acc.GetID(), func(a *test.Account) (*test.Account, error) {
		a.Deposit(5)
		return a, nil
	}))
	f.requireEvents(t, "AccountCreated", "MoneyDeposited", "MoneyWithdrawn", "MoneyDeposited")

	cancel()
	require.ErrorIs(t, <-f.feedErr, context.Canceled)
}

func TestFeedReconnectsAfterANetworkOutage(t *testing.T) {
	t.Parallel()

	// only the feed goes through the proxy. The test writes directly to the database.
	proxy, err := test.NewTCPProxy(net.JoinHostPort(dbConfig.Host, strconv.Itoa(dbConfig.Port)))
	require.NoError(t, err)
	require.NoError(t, proxy.Start())
	defer proxy.Stop()

	feedConfig := dbConfig
	feedConfig.Host = proxy.Addr().IP.String()
	feedConfig.Port = proxy.Addr().Port

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := startFeed(t, ctx, feedConfig)

	acc, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	require.NoError(t, f.es.Create(ctx, acc))
	f.requireEvents(t, "AccountCreated")

	proxy.Stop()

	// saved during the outage, in more than one transaction
	for i := range 3 {
		require.NoError(t, f.es.Update(ctx, acc.GetID(), func(a *test.Account) (*test.Account, error) {
			a.Deposit(int64(i + 1))
			return a, nil
		}), fmt.Sprintf("update #%d", i))
	}

	// long enough for the feed to fail to reconnect a few times
	time.Sleep(3 * time.Second)
	require.Len(t, f.data.GetEvents(), 1, "nothing can arrive during the outage")
	require.NoError(t, proxy.Start())

	f.requireEvents(t, "AccountCreated", "MoneyDeposited", "MoneyDeposited", "MoneyDeposited")

	cancel()
	require.ErrorIs(t, <-f.feedErr, context.Canceled)
}
