//go:build mysql

package mysql

import (
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/store/mysql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/util/ids"
)

// These tests are not parallel, because they look at, and kill, every binlog connection of the server.

type feedFixture struct {
	es    eventsourcing.EventStore[*test.Account, ids.AggID, *ids.AggID]
	data  *test.MockSinkData[ids.AggID]
	db    *sqlx.DB
	proxy *test.TCPProxy
	logs  *logBuffer
	// feedErr receives what the feed returns when it stops
	feedErr chan error
}

// startFeed creates a store and a feed for it. The feed connects through a proxy, which starts stopped.
func startFeed(t *testing.T, ctx context.Context) feedFixture {
	t.Helper()

	f := feedFixture{
		data:    test.NewMockSinkData[ids.AggID](),
		db:      connect(t, dbConfig),
		logs:    &logBuffer{},
		feedErr: make(chan error, 1),
	}
	t.Cleanup(func() { f.db.Close() })

	eventsTable := test.RandStr("events")
	repository, err := mysql.NewStoreWithURL[ids.AggID](dbConfig.URL(), mysql.WithEventsTable[ids.AggID](eventsTable))
	require.NoError(t, err)
	f.es, err = eventsourcing.NewEventStore[*test.Account](repository, test.NewJSONCodec())
	require.NoError(t, err)

	// only the feed goes through the proxy. The test writes directly to the database.
	f.proxy, err = test.NewTCPProxy(net.JoinHostPort(dbConfig.Host, strconv.Itoa(dbConfig.Port)))
	require.NoError(t, err)
	t.Cleanup(f.proxy.Stop)

	feed, err := mysql.NewFeed[ids.AggID](
		slog.New(slog.NewTextHandler(io.MultiWriter(os.Stdout, f.logs), nil)),
		mysql.DBConfig{
			Host:     f.proxy.Addr().IP.String(),
			Port:     f.proxy.Addr().Port,
			Database: dbConfig.Database,
			Username: dbConfig.Username,
			Password: dbConfig.Password,
		},
		test.NewMockSink(f.data, 1, 1, 1),
		mysql.WithFeedEventsTable[ids.AggID](eventsTable),
		mysql.WithFlavour[ids.AggID](Flavour()),
		mysql.WithBackoffMaxElapsedTime[ids.AggID](30*time.Second),
	)
	require.NoError(t, err)
	go func() { f.feedErr <- feed.Run(ctx) }()

	return f
}

// logBuffer keeps what the feed logs.
type logBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// starts returns how many times the feed started reading the binlog.
func (f feedFixture) starts() int {
	f.logs.mu.Lock()
	defer f.logs.mu.Unlock()
	return strings.Count(f.logs.buf.String(), `msg="Starting feeding`)
}

// binlogConnections returns the server threads sending the binlog to a client.
func (f feedFixture) binlogConnections(t *testing.T) []int64 {
	t.Helper()

	var connIDs []int64
	err := f.db.Select(&connIDs, "SELECT id FROM information_schema.processlist WHERE command = 'Binlog Dump'")
	require.NoError(t, err)

	return connIDs
}

func (f feedFixture) waitForStreaming(t *testing.T) {
	t.Helper()

	require.Eventually(t, func() bool { return len(f.binlogConnections(t)) > 0 }, 20*time.Second, 50*time.Millisecond, "the feed did not start streaming")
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

func (f feedFixture) requireRunning(t *testing.T) {
	t.Helper()

	select {
	case err := <-f.feedErr:
		require.Fail(t, "the feed stopped", "error: %v", err)
	default:
	}
}

// A feed that cannot reach the database when it starts keeps trying, and streams once it can.
func TestFeedStartsOnceTheDatabaseIsReachable(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := startFeed(t, ctx)

	// long enough for the feed to fail to connect a few times
	time.Sleep(3 * time.Second)
	f.requireRunning(t)
	require.Empty(t, f.binlogConnections(t))

	require.NoError(t, f.proxy.Start())
	f.waitForStreaming(t)

	acc, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	acc.Deposit(10)
	require.NoError(t, f.es.Create(ctx, acc))
	f.requireEvents(t, "AccountCreated", "MoneyDeposited")

	cancel()
	require.NoError(t, <-f.feedErr)
}

// A feed that loses its connection delivers what was saved in the meantime, without repeating what it delivered.
func TestFeedReconnectsAfterLosingItsConnection(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := startFeed(t, ctx)
	require.NoError(t, f.proxy.Start())
	f.waitForStreaming(t)

	acc, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	acc.Deposit(10)
	require.NoError(t, f.es.Create(ctx, acc))
	f.requireEvents(t, "AccountCreated", "MoneyDeposited")

	deposit := func(money int64) {
		t.Helper()
		require.NoError(t, f.es.Update(ctx, acc.GetID(), func(a *test.Account) (*test.Account, error) {
			a.Deposit(money)
			return a, nil
		}))
	}

	// the server drops the connection of the feed
	killed := f.binlogConnections(t)
	for _, id := range killed {
		_, err := f.db.Exec("KILL " + strconv.FormatInt(id, 10))
		require.NoError(t, err)
	}
	deposit(20)

	require.Eventually(t, func() bool {
		current := f.binlogConnections(t)
		return len(current) > 0 && current[0] != killed[0]
	}, 20*time.Second, 50*time.Millisecond, "the feed did not reconnect")
	f.requireEvents(t, "AccountCreated", "MoneyDeposited", "MoneyDeposited")

	// a network outage, with events saved in more than one transaction
	f.proxy.Stop()
	deposit(30)
	deposit(40)
	time.Sleep(3 * time.Second)
	require.Len(t, f.data.GetEvents(), 3, "nothing can arrive during the outage")
	require.NoError(t, f.proxy.Start())

	f.requireEvents(t, "AccountCreated", "MoneyDeposited", "MoneyDeposited", "MoneyDeposited", "MoneyDeposited")
	f.requireRunning(t)
	// the outage is longer than what the binlog client recovers from by itself, so the feed had to start again
	require.Equal(t, 2, f.starts(), "the feed should have resumed with a new binlog client")

	cancel()
	require.NoError(t, <-f.feedErr)
}
