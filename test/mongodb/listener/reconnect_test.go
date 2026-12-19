//go:build mongo

package listener

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/store/mongodb"
	"github.com/quintans/eventsourcing/test"
	tmg "github.com/quintans/eventsourcing/test/mongodb"
	"github.com/quintans/eventsourcing/util/ids"
)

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

type feedFixture struct {
	es    eventsourcing.EventStore[*test.Account, ids.AggID, *ids.AggID]
	data  *test.MockSinkData[ids.AggID]
	proxy *test.TCPProxy
	logs  *logBuffer
	// feedErr receives what the feed returns when it stops
	feedErr chan error
}

// startFeed creates a store and a feed for it. The feed connects through a proxy.
func startFeed(t *testing.T, ctx context.Context) feedFixture {
	t.Helper()

	f := feedFixture{
		data:    test.NewMockSinkData[ids.AggID](),
		logs:    &logBuffer{},
		feedErr: make(chan error, 1),
	}

	eventsCollection := test.RandStr(tmg.CollEvents)
	repository, err := mongodb.NewStoreWithURI(
		context.Background(),
		dbConfig.URL(),
		dbConfig.Database,
		mongodb.WithEventsCollection[ids.AggID](eventsCollection),
		mongodb.WithSnapshotsCollection[ids.AggID](""),
	)
	require.NoError(t, err)
	t.Cleanup(func() { repository.Close(context.Background()) })
	f.es, err = eventsourcing.NewEventStore[*test.Account](repository, test.NewJSONCodec())
	require.NoError(t, err)

	// only the feed goes through the proxy. The test writes directly to the database.
	f.proxy, err = test.NewTCPProxy(net.JoinHostPort(dbConfig.Host, strconv.Itoa(dbConfig.Port)))
	require.NoError(t, err)
	require.NoError(t, f.proxy.Start())
	t.Cleanup(f.proxy.Stop)

	// The driver waits for the server for as long as the server selection timeout before failing.
	// A short one makes an outage of a few seconds reach the feed.
	feedURL := fmt.Sprintf("mongodb://%s/%s?directConnection=true&serverSelectionTimeoutMS=1000", f.proxy.Addr(), dbConfig.Database)

	feed, err := mongodb.NewFeed(
		slog.New(slog.NewTextHandler(io.MultiWriter(os.Stdout, f.logs), nil)),
		feedURL,
		dbConfig.Database,
		test.NewMockSink(f.data, 1, 1, 1),
		mongodb.WithFeedEventsCollection[ids.AggID](eventsCollection),
	)
	require.NoError(t, err)
	go func() { f.feedErr <- feed.Run(ctx) }()

	return f
}

// starts returns how many times the feed opened the change stream.
func (f feedFixture) starts() int {
	f.logs.mu.Lock()
	defer f.logs.mu.Unlock()
	return strings.Count(f.logs.buf.String(), `msg="Starting feeding`)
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

// A feed that loses its connection delivers what was saved in the meantime, without repeating what it delivered.
func TestFeedReconnectsAfterLosingItsConnection(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := startFeed(t, ctx)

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

	// the connections of the feed are dropped, but the database can be reached again at once
	f.proxy.Stop()
	require.NoError(t, f.proxy.Start())
	deposit(20)
	f.requireEvents(t, "AccountCreated", "MoneyDeposited", "MoneyDeposited")
	f.requireRunning(t)

	// a network outage, longer than what the driver recovers from by itself, with events saved meanwhile
	startsBefore := f.starts()
	f.proxy.Stop()
	deposit(30)
	deposit(40)
	time.Sleep(4 * time.Second)
	require.Len(t, f.data.GetEvents(), 3, "nothing can arrive during the outage")
	f.requireRunning(t)
	require.NoError(t, f.proxy.Start())

	f.requireEvents(t, "AccountCreated", "MoneyDeposited", "MoneyDeposited", "MoneyDeposited", "MoneyDeposited")
	f.requireRunning(t)
	require.Greater(t, f.starts(), startsBefore, "the feed should have opened the change stream again")

	cancel()
	require.ErrorIs(t, <-f.feedErr, context.Canceled)
}
