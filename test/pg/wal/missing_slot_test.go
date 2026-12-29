//go:build pg

package wal

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/encoding"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/postgresql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/test/storetests"
	"github.com/quintans/eventsourcing/util/ids"
)

// newFixture creates a store without a feed.
func newFixture(t *testing.T) feedFixture {
	t.Helper()

	f := feedFixture{
		data:        test.NewMockSinkData[ids.AggID](),
		eventsTable: test.RandStr("events"),
		feedErr:     make(chan error, 1),
	}
	repository, err := postgresql.NewStoreWithURL(
		dbConfig.URL(),
		postgresql.WithEventsTable[ids.AggID](f.eventsTable),
		postgresql.WithDiscriminatorKeys[ids.AggID]("tenant"),
	)
	require.NoError(t, err)
	f.es, err = eventsourcing.NewEventStore[*test.Account](repository, test.NewJSONCodec())
	require.NoError(t, err)

	return f
}

// run starts a feed and returns the function that stops it.
func (f feedFixture) run(t *testing.T, onSink func(context.Context, *eventsourcing.Event[ids.AggID]) error, options ...postgresql.FeedOption[ids.AggID, *ids.AggID]) func() {
	t.Helper()

	sinker := test.NewMockSink(f.data, 1, 1, 1)
	sinker.OnSink(onSink)
	options = append(options, postgresql.WithFeedEventsTable[ids.AggID](f.eventsTable))
	feed, err := postgresql.NewFeed[ids.AggID](dbConfig.ReplicationURL(), 1, 1, sinker, options...)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	go func() { f.feedErr <- feed.Run(ctx) }()

	return func() {
		t.Helper()
		cancel()
		require.ErrorIs(t, <-f.feedErr, context.Canceled)
	}
}

func (f feedFixture) waitStreaming(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool { return f.replicationPID(t) != 0 }, 10*time.Second, 50*time.Millisecond, "the feed did not start streaming")
}

func (f feedFixture) create(t *testing.T, ctx context.Context) ids.AggID {
	t.Helper()
	acc, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	require.NoError(t, f.es.Create(ctx, acc))
	return acc.GetID()
}

func (f feedFixture) deposit(t *testing.T, id ids.AggID) {
	t.Helper()
	require.NoError(t, f.es.Update(t.Context(), id, func(a *test.Account) (*test.Account, error) {
		return a, a.Deposit(1)
	}))
}

func (f feedFixture) slotExists(t *testing.T) bool {
	t.Helper()
	db := connect(t)
	defer db.Close()
	var n int
	require.NoError(t, db.QueryRow("SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1", f.eventsTable+"_pub_1").Scan(&n))
	return n == 1
}

func (f feedFixture) dropSlot(t *testing.T) {
	t.Helper()
	db := connect(t)
	defer db.Close()
	// the server can take a moment to release the slot of a stopped feed
	require.Eventually(t, func() bool {
		_, err := db.Exec("SELECT pg_drop_replication_slot($1)", f.eventsTable+"_pub_1")
		return err == nil
	}, 10*time.Second, 50*time.Millisecond)
}

func (f feedFixture) versions() []uint32 {
	var out []uint32
	for _, e := range f.data.GetEvents() {
		out = append(out, e.AggregateVersion)
	}
	return out
}

func (f feedFixture) requireVersions(t *testing.T, versions ...uint32) {
	t.Helper()
	require.Eventually(t, func() bool { return len(f.versions()) >= len(versions) }, 20*time.Second, 50*time.Millisecond, "got only %v", f.versions())
	// gives time for an unexpected event to show up
	time.Sleep(500 * time.Millisecond)
	require.Equal(t, versions, f.versions())
}

func TestFeedForwardsTheEventsSavedBeforeItsFirstRun(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	id := f.create(t, t.Context())
	f.deposit(t, id)

	stop := f.run(t, nil)
	f.requireVersions(t, 1, 2)

	// and then it streams
	f.waitStreaming(t)
	f.deposit(t, id)
	f.requireVersions(t, 1, 2, 3)
	stop()

	// with the slot in place, nothing is repeated after a restart
	f.deposit(t, id)
	stop = f.run(t, nil)
	f.requireVersions(t, 1, 2, 3, 4)
	stop()
}

func TestFeedForwardsTheEventsMissedWithoutItsSlot(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	stop := f.run(t, nil, postgresql.WithFeedSafetyMargin[ids.AggID](0))
	f.waitStreaming(t)
	id := f.create(t, t.Context())
	f.deposit(t, id)
	f.requireVersions(t, 1, 2)
	stop()

	f.dropSlot(t)
	f.deposit(t, id)
	f.deposit(t, id)

	// without a margin, only the missed events are forwarded
	stop = f.run(t, nil, postgresql.WithFeedSafetyMargin[ids.AggID](0))
	f.requireVersions(t, 1, 2, 3, 4)
	f.waitStreaming(t)
	f.deposit(t, id)
	f.requireVersions(t, 1, 2, 3, 4, 5)
	stop()

	// the default margin repeats the recent ones
	f.dropSlot(t)
	stop = f.run(t, nil)
	f.requireVersions(t, 1, 2, 3, 4, 5, 1, 2, 3, 4, 5)
	stop()
}

// A token saved by a previous release only has the position in the log, which says nothing about the stored events.
func TestFeedForwardsEverythingWithAnOldTokenAndNoSlot(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	id := f.create(t, t.Context())
	f.deposit(t, id)
	f.data.SetLastResumes(map[uint32]encoding.Base64{1: encoding.Base64("0/16B3748")})

	stop := f.run(t, nil)
	f.requireVersions(t, 1, 2)
	stop()
}

func TestFeedResumesAnInterruptedBackfill(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	id := f.create(t, t.Context())
	f.deposit(t, id)
	f.deposit(t, id)

	// fails after delivering the second event
	failure := errors.New("bus down")
	f.run(t, func(_ context.Context, e *eventsourcing.Event[ids.AggID]) error {
		if e.AggregateVersion == 2 {
			return failure
		}
		return nil
	}, postgresql.WithFeedSafetyMargin[ids.AggID](0))
	require.ErrorIs(t, <-f.feedErr, failure)
	require.Equal(t, []uint32{1, 2}, f.versions())
	require.False(t, f.slotExists(t), "the slot must not exist before the events are forwarded, otherwise the others would be lost")

	// saved between the runs
	f.deposit(t, id)

	stop := f.run(t, nil, postgresql.WithFeedSafetyMargin[ids.AggID](0))
	f.requireVersions(t, 1, 2, 3, 4)
	stop()
}

// The events saved during the backfill are not in its snapshot. They must come from the slot, once.
func TestFeedForwardsTheEventsSavedDuringTheBackfill(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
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

func TestBackfillAppliesTheFilter(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	acme := eventsourcing.SetCtxDiscriminator(t.Context(), eventsourcing.Discriminator{"tenant": "acme"})
	other := eventsourcing.SetCtxDiscriminator(t.Context(), eventsourcing.Discriminator{"tenant": "other"})
	f.create(t, other)
	id := f.create(t, acme)

	filter := &store.Filter{}
	filter.Discriminator.Add("tenant", "acme")
	stop := f.run(t, nil, postgresql.WithFeedFilter[ids.AggID](filter))
	f.requireVersions(t, 1)
	require.Equal(t, id, f.data.GetEvents()[0].AggregateID)
	require.Equal(t, eventsourcing.Discriminator{"tenant": "acme"}, f.data.GetEvents()[0].Discriminator)
	require.NotEmpty(t, f.data.GetEvents()[0].Body)
	stop()
}

func TestFeedDeliversTheMetadata(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	ctx := eventsourcing.SetCtxMetadata(t.Context(), storetests.Metadata)

	// forwarded from the table
	id := f.create(t, ctx)
	f.deposit(t, id)
	stop := f.run(t, nil)
	f.requireVersions(t, 1, 2)

	// and from the replication slot
	f.waitStreaming(t)
	require.NoError(t, f.es.Update(ctx, id, func(a *test.Account) (*test.Account, error) { return a, a.Deposit(1) }))
	f.deposit(t, id)
	f.requireVersions(t, 1, 2, 3, 4)
	for i, want := range []eventsourcing.Metadata{storetests.Metadata, nil, storetests.Metadata, nil} {
		require.Equal(t, want, f.data.GetEvents()[i].Metadata, "event %d", i)
	}
	stop()
}

func TestFeedStartTime(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	id := f.create(t, t.Context())
	time.Sleep(10 * time.Millisecond)
	start := time.Now()
	time.Sleep(10 * time.Millisecond)
	f.deposit(t, id)

	stop := f.run(t, nil, postgresql.WithFeedStartTime[ids.AggID](start))
	f.requireVersions(t, 2)
	f.deposit(t, id)
	f.requireVersions(t, 2, 3)
	stop()
}
