//go:build mysql

package mysql

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/encoding"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/mysql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/test/storetests"
	"github.com/quintans/eventsourcing/util/ids"
)

// These tests are not parallel, because they remove the binlog files of the server.

type recoveryFixture struct {
	repo    *mysql.EsRepository[ids.AggID, *ids.AggID]
	es      eventsourcing.EventStore[*test.Account, ids.AggID, *ids.AggID]
	data    *test.MockSinkData[ids.AggID]
	db      *sqlx.DB
	table   string
	feedErr chan error
}

func newRecoveryFixture(t *testing.T) recoveryFixture {
	t.Helper()

	f := recoveryFixture{
		data:    test.NewMockSinkData[ids.AggID](),
		db:      connect(t, dbConfig),
		table:   test.RandStr("events"),
		feedErr: make(chan error, 1),
	}
	t.Cleanup(func() { f.db.Close() })
	var err error
	f.repo, err = mysql.NewStoreWithURL(
		dbConfig.URL(),
		mysql.WithEventsTable[ids.AggID](f.table),
		mysql.WithDiscriminatorKeys[ids.AggID]("tenant"),
	)
	require.NoError(t, err)
	f.es, err = eventsourcing.NewEventStore[*test.Account](f.repo, test.NewJSONCodec())
	require.NoError(t, err)
	return f
}

// run starts a feed and returns the function that stops it.
func (f recoveryFixture) run(t *testing.T, onSink func(context.Context, *eventsourcing.Event[ids.AggID]) error, options ...mysql.FeedOption[ids.AggID, *ids.AggID]) func() {
	t.Helper()

	sinker := test.NewMockSink(f.data, 1, 1, 1)
	sinker.OnSink(onSink)
	options = append(options, mysql.WithFeedEventsTable[ids.AggID](f.table), mysql.WithFlavour[ids.AggID](Flavour()))
	feed, err := mysql.NewFeed(logger, dbConfig.DBConfig, sinker, options...)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { f.feedErr <- feed.Run(ctx) }()

	return func() {
		t.Helper()
		cancel()
		require.NoError(t, <-f.feedErr)
	}
}

func (f recoveryFixture) create(t *testing.T, ctx context.Context) ids.AggID {
	t.Helper()
	acc, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	require.NoError(t, f.es.Create(ctx, acc))
	return acc.GetID()
}

func (f recoveryFixture) deposit(t *testing.T, id ids.AggID) {
	t.Helper()
	require.NoError(t, f.es.Update(t.Context(), id, func(a *test.Account) (*test.Account, error) {
		return a, a.Deposit(1)
	}))
}

// purge removes everything that is in the binlog.
func (f recoveryFixture) purge(t *testing.T) {
	t.Helper()

	files := func() []string {
		rows, err := f.db.Queryx("SHOW BINARY LOGS")
		require.NoError(t, err)
		defer rows.Close()
		var out []string
		for rows.Next() {
			cols, err := rows.SliceScan()
			require.NoError(t, err)
			out = append(out, asString(cols[0]))
		}
		require.NoError(t, rows.Err())
		return out
	}
	_, err := f.db.Exec("FLUSH BINARY LOGS")
	require.NoError(t, err)
	all := files()
	last := all[len(all)-1]
	// the server keeps the files that a stopped feed was reading, until it notices that the feed is gone
	require.Eventually(t, func() bool {
		_, err := f.db.Exec("PURGE BINARY LOGS TO '" + last + "'")
		return err == nil && len(files()) == 1
	}, 20*time.Second, 100*time.Millisecond, "the binlog was not purged")
}

func (f recoveryFixture) versions() []uint32 {
	var out []uint32
	for _, e := range f.data.GetEvents() {
		out = append(out, e.AggregateVersion)
	}
	return out
}

func (f recoveryFixture) requireVersions(t *testing.T, versions ...uint32) {
	t.Helper()
	require.Eventually(t, func() bool { return len(f.versions()) >= len(versions) }, 20*time.Second, 50*time.Millisecond)
	// gives time for an unexpected event to show up
	time.Sleep(500 * time.Millisecond)
	require.Equal(t, versions, f.versions())
}

func TestNewFeedForwardsTheEventsThatAreNotInTheBinlog(t *testing.T) {
	f := newRecoveryFixture(t)
	id := f.create(t, t.Context())
	f.purge(t)
	f.deposit(t, id)

	stop := f.run(t, nil)
	f.requireVersions(t, 1, 2)

	// and then it streams
	f.deposit(t, id)
	f.requireVersions(t, 1, 2, 3)
	stop()

	// nothing is repeated after a restart
	f.deposit(t, id)
	stop = f.run(t, nil)
	f.requireVersions(t, 1, 2, 3, 4)
	stop()
}

// The position in the binlog is saved with the last stored event, so a restart without new events does not repeat any.
func TestFeedDoesNotRepeatTheStoredEventsAfterARestart(t *testing.T) {
	f := newRecoveryFixture(t)
	id := f.create(t, t.Context())
	f.deposit(t, id)

	stop := f.run(t, nil)
	f.requireVersions(t, 1, 2)
	stop()
	stop = f.run(t, nil)
	f.requireVersions(t, 1, 2)
	stop()
}

func TestFeedForwardsTheEventsMissedWithoutItsPosition(t *testing.T) {
	f := newRecoveryFixture(t)
	noMargin := mysql.WithFeedSafetyMargin[ids.AggID](0)
	stop := f.run(t, nil, noMargin)
	id := f.create(t, t.Context())
	f.deposit(t, id)
	f.requireVersions(t, 1, 2)
	stop()

	f.deposit(t, id)
	f.purge(t)
	f.deposit(t, id)

	// without a margin, only the missed events are forwarded
	stop = f.run(t, nil, noMargin)
	f.requireVersions(t, 1, 2, 3, 4)
	f.deposit(t, id)
	f.requireVersions(t, 1, 2, 3, 4, 5)
	stop()

	// the default margin repeats the recent ones
	f.purge(t)
	stop = f.run(t, nil)
	f.requireVersions(t, 1, 2, 3, 4, 5, 1, 2, 3, 4, 5)
	stop()
}

// A token saved by a previous release only has the position in the binlog, which says nothing about the stored events.
func TestFeedWithTheTokenOfAnOlderRelease(t *testing.T) {
	f := newRecoveryFixture(t)
	id := f.create(t, t.Context())

	// the server has the position
	token := binlogEnd(t, f.db)
	f.data.SetLastResumes(map[uint32]encoding.Base64{1: token})
	f.deposit(t, id)
	stop := f.run(t, nil)
	f.requireVersions(t, 2)
	stop()

	// the server does not have it
	f.purge(t)
	f.data.SetLastResumes(map[uint32]encoding.Base64{1: token})
	stop = f.run(t, nil)
	f.requireVersions(t, 2, 1, 2)
	stop()
}

func TestFeedResumesTheInterruptedForwardOfTheStoredEvents(t *testing.T) {
	f := newRecoveryFixture(t)
	noMargin := mysql.WithFeedSafetyMargin[ids.AggID](0)
	id := f.create(t, t.Context())
	f.deposit(t, id)
	f.deposit(t, id)
	f.purge(t)

	// fails after delivering the second event
	failure := errors.New("bus down")
	f.run(t, func(_ context.Context, e *eventsourcing.Event[ids.AggID]) error {
		if e.AggregateVersion == 2 {
			return failure
		}
		return nil
	}, noMargin)
	require.ErrorIs(t, <-f.feedErr, failure)
	require.Equal(t, []uint32{1, 2}, f.versions())

	// saved between the runs
	f.deposit(t, id)

	stop := f.run(t, nil, noMargin)
	f.requireVersions(t, 1, 2, 3, 4)
	stop()
}

// The events saved while the stored ones are being forwarded come from the binlog, once.
func TestFeedForwardsTheEventsSavedDuringTheForwardOfTheStoredOnes(t *testing.T) {
	f := newRecoveryFixture(t)
	id := f.create(t, t.Context())
	f.deposit(t, id)

	reached, proceed := make(chan struct{}), make(chan struct{})
	stop := f.run(t, func(_ context.Context, e *eventsourcing.Event[ids.AggID]) error {
		if e.AggregateVersion == 1 {
			close(reached)
			<-proceed
		}
		return nil
	})
	<-reached
	f.deposit(t, id)
	close(proceed)

	f.requireVersions(t, 1, 2, 3)
	stop()
}

// An event that is inserted but not committed is waited for, however long it takes. It is also in the binlog
// after the position where the feed starts, and must not be delivered twice.
func TestFeedWaitsForTheEventsBeingSaved(t *testing.T) {
	f := newRecoveryFixture(t)
	f.create(t, t.Context())
	// the IDs of events saved separately in the same millisecond have no order
	nextMillisecond := func() { time.Sleep(5 * time.Millisecond) }
	nextMillisecond()

	// longer than the feed waits for a lock at a time, and than its backoff
	const hold = 7 * time.Second
	inserted, saved := make(chan struct{}), make(chan error, 1)
	acc, err := test.NewAccount("Pereira", 100)
	require.NoError(t, err)
	go func() {
		saved <- f.repo.WithTx(context.Background(), func(ctx context.Context, _ store.Session) error {
			err := f.es.Create(ctx, acc)
			close(inserted)
			time.Sleep(hold)
			return err
		})
	}()
	<-inserted
	nextMillisecond()
	// not blocked, and newer than the one being saved
	last := f.create(t, t.Context())

	stop := f.run(t, nil, mysql.WithBackoffMaxElapsedTime[ids.AggID](3*time.Second))
	time.Sleep(time.Second)
	f.create(t, t.Context())
	select {
	case <-saved:
		require.Fail(t, "saving an event must not wait for the feed or for the other transaction")
	default:
	}
	require.NoError(t, <-saved)

	f.requireVersions(t, 1, 1, 1, 1)
	require.Equal(t, acc.GetID(), f.data.GetEvents()[1].AggregateID)
	require.Equal(t, last, f.data.GetEvents()[2].AggregateID)
	stop()
}

// The server writes a transaction to the binlog before the other sessions can see it. An event in between is before
// the position where a new feed starts to read the binlog, and is not visible in the table.
func TestFeedForwardsTheEventsInTheBinlogThatAreNotVisible(t *testing.T) {
	f := newRecoveryFixture(t)
	f.create(t, t.Context())

	// Semi-synchronous replication, waiting for a replica that does not exist, keeps the event in that state for a while.
	exec := func(query string) {
		t.Helper()
		_, err := f.db.Exec(query)
		require.NoError(t, err, query)
	}
	prefix, install, uninstall := "rpl_semi_sync_master", "INSTALL SONAME 'semisync_master'", "UNINSTALL SONAME 'semisync_master'"
	if Flavour() == "mysql" {
		prefix, install, uninstall = "rpl_semi_sync_source", "INSTALL PLUGIN rpl_semi_sync_source SONAME 'semisync_source.so'", "UNINSTALL PLUGIN rpl_semi_sync_source"
	}
	exec(install)
	defer func() {
		exec("SET GLOBAL " + prefix + "_enabled = OFF")
		exec(uninstall)
	}()
	exec("SET GLOBAL " + prefix + "_wait_point = AFTER_SYNC")
	exec("SET GLOBAL " + prefix + "_timeout = 4000")
	exec("SET GLOBAL " + prefix + "_enabled = ON")

	before := binlogEnd(t, f.db)
	saved := make(chan error, 1)
	acc, err := test.NewAccount("Pereira", 100)
	require.NoError(t, err)
	go func() { saved <- f.es.Create(context.Background(), acc) }()
	require.Eventually(t, func() bool { return string(binlogEnd(t, f.db)) != string(before) }, 3*time.Second, 10*time.Millisecond)
	var visible int
	require.NoError(t, f.db.Get(&visible, "SELECT count(*) FROM "+f.table))
	require.Equal(t, 1, visible, "the new event must be in the binlog but not visible")

	stop := f.run(t, nil)
	require.NoError(t, <-saved)
	f.requireVersions(t, 1, 1)
	require.Equal(t, acc.GetID(), f.data.GetEvents()[1].AggregateID)
	stop()
}

// Feeds that start while events are being saved deliver all of them, once, with the ones of an aggregate in order.
func TestFeedStartsWhileEventsAreBeingSaved(t *testing.T) {
	f := newRecoveryFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var wg sync.WaitGroup
	for range 8 {
		id := f.create(t, t.Context())
		wg.Go(func() {
			for ctx.Err() == nil {
				err := f.es.Update(context.Background(), id, func(a *test.Account) (*test.Account, error) {
					return a, a.Deposit(1)
				})
				if err != nil {
					t.Errorf("saving: %v", err)
					return
				}
			}
		})
	}

	var feeds []recoveryFixture
	var stops []func()
	for range 10 {
		time.Sleep(100 * time.Millisecond)
		feed := f
		feed.data = test.NewMockSinkData[ids.AggID]()
		feed.feedErr = make(chan error, 1)
		stops = append(stops, feed.run(t, nil))
		feeds = append(feeds, feed)
	}
	time.Sleep(500 * time.Millisecond)
	cancel()
	wg.Wait()

	var total int
	require.NoError(t, f.db.Get(&total, "SELECT count(*) FROM "+f.table))
	for i, feed := range feeds {
		require.Eventually(t, func() bool { return len(feed.data.GetEvents()) >= total }, 30*time.Second, 50*time.Millisecond, "feed %d missed events", i)
		time.Sleep(100 * time.Millisecond)
		versions := map[ids.AggID]uint32{}
		for _, e := range feed.data.GetEvents() {
			require.Equal(t, versions[e.AggregateID]+1, e.AggregateVersion, "feed %d, aggregate %s", i, e.AggregateID)
			versions[e.AggregateID]++
		}
		require.Len(t, feed.data.GetEvents(), total)
		stops[i]()
	}
}

// An event has the same content when it comes from the events table and when it comes from the binlog.
func TestFeedForwardsTheStoredEventsAsTheyAre(t *testing.T) {
	f := newRecoveryFixture(t)
	acme := eventsourcing.SetCtxDiscriminator(t.Context(), eventsourcing.Discriminator{"tenant": "acme"})
	other := eventsourcing.SetCtxDiscriminator(t.Context(), eventsourcing.Discriminator{"tenant": "other"})
	f.create(t, other)
	acme = eventsourcing.SetCtxMetadata(acme, storetests.Metadata)
	stored := f.create(t, acme)

	filter := &store.Filter{}
	filter.Discriminator.Add("tenant", "acme")
	stop := f.run(t, nil, mysql.WithFilter[ids.AggID](filter))
	f.requireVersions(t, 1)
	f.create(t, other)
	streamed := f.create(t, acme)
	f.requireVersions(t, 1, 1)
	stop()

	want, err := f.repo.GetEvents(t.Context(), eventid.Zero, eventid.Max, 0, *filter)
	require.NoError(t, err)
	require.Len(t, want, 2)
	for i, id := range []ids.AggID{stored, streamed} {
		got := f.data.GetEvents()[i]
		require.Equal(t, id, got.AggregateID)
		require.Equal(t, want[i].ID, got.ID)
		require.Equal(t, want[i].AggregateKind, got.AggregateKind)
		require.Equal(t, want[i].Kind, got.Kind)
		require.Equal(t, string(want[i].Body), string(got.Body))
		require.Equal(t, eventsourcing.Discriminator{"tenant": "acme"}, got.Discriminator)
		require.Equal(t, storetests.Metadata, got.Metadata)
		t.Logf("created at: stored %s, delivered %s", want[i].CreatedAt, got.CreatedAt)
	}
}

func TestFeedStartTime(t *testing.T) {
	f := newRecoveryFixture(t)
	id := f.create(t, t.Context())
	time.Sleep(10 * time.Millisecond)
	start := time.Now()
	time.Sleep(10 * time.Millisecond)
	f.deposit(t, id)

	stop := f.run(t, nil, mysql.WithFeedStartTime[ids.AggID](start))
	f.requireVersions(t, 2)
	f.deposit(t, id)
	f.requireVersions(t, 2, 3)
	stop()
}

// binlogEnd returns the end of the binlog, as the resume token of an older release.
func binlogEnd(t *testing.T, db *sqlx.DB) encoding.Base64 {
	t.Helper()

	rows, err := db.Queryx("SHOW BINARY LOGS")
	require.NoError(t, err)
	defer rows.Close()
	var token string
	for rows.Next() {
		cols, err := rows.SliceScan()
		require.NoError(t, err)
		token = asString(cols[0]) + ":" + asString(cols[1])
	}
	require.NoError(t, rows.Err())
	return encoding.Base64(token)
}

func asString(v any) string {
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return fmt.Sprint(v)
}
