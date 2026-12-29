//go:build mongo

package listener

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/encoding"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/mongodb"
	"github.com/quintans/eventsourcing/test"
	tmg "github.com/quintans/eventsourcing/test/mongodb"
	"github.com/quintans/eventsourcing/test/storetests"
	"github.com/quintans/eventsourcing/util/ids"
)

type recoveryFixture struct {
	repo       *mongodb.EsRepository[ids.AggID, *ids.AggID]
	es         eventsourcing.EventStore[*test.Account, ids.AggID, *ids.AggID]
	data       *test.MockSinkData[ids.AggID]
	collection string
	feedErr    chan error
}

func newRecoveryFixture(t *testing.T) recoveryFixture {
	t.Helper()

	f := recoveryFixture{
		data:       test.NewMockSinkData[ids.AggID](),
		collection: test.RandStr(tmg.CollEvents),
		feedErr:    make(chan error, 1),
	}
	var err error
	f.repo, err = mongodb.NewStoreWithURI(
		t.Context(), dbConfig.URL(), dbConfig.Database,
		mongodb.WithEventsCollection[ids.AggID](f.collection),
		mongodb.WithSnapshotsCollection[ids.AggID](""),
		mongodb.WithDiscriminatorKeys[ids.AggID]("tenant"),
	)
	require.NoError(t, err)
	t.Cleanup(func() { f.repo.Close(context.Background()) })
	f.es, err = eventsourcing.NewEventStore[*test.Account](f.repo, test.NewJSONCodec())
	require.NoError(t, err)
	return f
}

// run starts a feed and returns the function that stops it.
func (f recoveryFixture) run(t *testing.T, onSink func(context.Context, *eventsourcing.Event[ids.AggID]) error, options ...mongodb.FeedOption[ids.AggID, *ids.AggID]) func() {
	t.Helper()

	sinker := test.NewMockSink(f.data, 1, 1, 1)
	sinker.OnSink(onSink)
	options = append(options, mongodb.WithFeedEventsCollection[ids.AggID](f.collection))
	feed, err := mongodb.NewFeed(logger, dbConfig.URL(), dbConfig.Database, sinker, options...)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { f.feedErr <- feed.Run(ctx) }()

	return func() {
		t.Helper()
		cancel()
		require.ErrorIs(t, <-f.feedErr, context.Canceled)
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

// serverToken returns the resume token that the server gives for the last event, which is what older releases save.
func (f recoveryFixture) serverToken(t *testing.T) bson.Raw {
	t.Helper()
	coll := f.repo.Client().Database(dbConfig.Database).Collection(f.collection)
	stream, err := coll.Watch(t.Context(), mongo.Pipeline{}, options.ChangeStream())
	require.NoError(t, err)
	defer stream.Close(context.Background())
	return stream.ResumeToken()
}

// lostToken returns a resume token that the server refuses.
//
// The server only forgets a position after its log is full, which takes too long for a test. So, this is
// the token of an event with another time, which the server does not find.
func (f recoveryFixture) lostToken(t *testing.T) bson.Raw {
	t.Helper()
	coll := f.repo.Client().Database(dbConfig.Database).Collection(f.collection)
	stream, err := coll.Watch(t.Context(), mongo.Pipeline{}, options.ChangeStream().SetStartAtOperationTime(&primitive.Timestamp{T: 1, I: 1}))
	require.NoError(t, err)
	defer stream.Close(context.Background())
	require.True(t, stream.Next(t.Context()), "%v", stream.Err())

	data, err := hex.DecodeString(stream.Current.Lookup("_id", "_data").StringValue())
	require.NoError(t, err)
	binary.BigEndian.PutUint32(data[1:], 1)
	out, err := bson.Marshal(bson.D{{Key: "_data", Value: strings.ToUpper(hex.EncodeToString(data))}})
	require.NoError(t, err)

	stream, err = coll.Watch(t.Context(), mongo.Pipeline{}, options.ChangeStream().SetResumeAfter(bson.Raw(out)))
	if err == nil {
		defer stream.Close(context.Background())
		require.False(t, stream.Next(t.Context()))
		err = stream.Err()
	}
	require.Error(t, err)
	t.Log("the server refuses the position:", err)
	return out
}

// loseThePosition replaces the saved position with one that the server refuses, keeping the event ID.
func (f recoveryFixture) loseThePosition(t *testing.T) {
	t.Helper()
	const kindRaw, header = 4, 1 + 16
	token := append([]byte{}, f.data.LastResumes()[1]...)
	token = append(token[:header:header], f.lostToken(t)...)
	token[0] = kindRaw
	f.data.SetLastResumes(map[uint32]encoding.Base64{1: token})
}

func TestNewFeedForwardsTheStoredEvents(t *testing.T) {
	t.Parallel()
	f := newRecoveryFixture(t)
	id := f.create(t, t.Context())
	f.deposit(t, id)

	stop := f.run(t, nil)
	f.requireVersions(t, 1, 2)
	stop()

	// nothing is repeated after a restart, with or without new events
	stop = f.run(t, nil)
	f.requireVersions(t, 1, 2)
	f.deposit(t, id)
	f.requireVersions(t, 1, 2, 3)
	stop()
	f.deposit(t, id)
	stop = f.run(t, nil)
	f.requireVersions(t, 1, 2, 3, 4)
	stop()
}

func TestFeedForwardsTheEventsMissedWithoutItsPosition(t *testing.T) {
	t.Parallel()
	f := newRecoveryFixture(t)
	noMargin := mongodb.WithFeedSafetyMargin[ids.AggID](0)
	id := f.create(t, t.Context())
	stop := f.run(t, nil, noMargin)
	f.requireVersions(t, 1)
	f.deposit(t, id)
	f.requireVersions(t, 1, 2)
	stop()

	// without a margin, only the missed events are forwarded
	f.loseThePosition(t)
	f.deposit(t, id)
	f.deposit(t, id)
	stop = f.run(t, nil, noMargin)
	f.requireVersions(t, 1, 2, 3, 4)
	f.deposit(t, id)
	f.requireVersions(t, 1, 2, 3, 4, 5)
	stop()

	// the default margin repeats the recent ones
	f.loseThePosition(t)
	stop = f.run(t, nil)
	f.requireVersions(t, 1, 2, 3, 4, 5, 1, 2, 3, 4, 5)
	stop()
}

// A token saved by a previous release only has the position in the change stream, which says nothing about the stored events.
func TestFeedWithTheTokenOfAnOlderRelease(t *testing.T) {
	t.Parallel()
	f := newRecoveryFixture(t)
	id := f.create(t, t.Context())
	token := f.serverToken(t)
	f.deposit(t, id)

	f.data.SetLastResumes(map[uint32]encoding.Base64{1: encoding.Base64(token)})
	stop := f.run(t, nil)
	f.requireVersions(t, 2)
	stop()

	f.data.SetLastResumes(map[uint32]encoding.Base64{1: encoding.Base64(f.lostToken(t))})
	stop = f.run(t, nil)
	f.requireVersions(t, 2, 1, 2)
	stop()
}

func TestFeedResumesTheInterruptedForwardOfTheStoredEvents(t *testing.T) {
	t.Parallel()
	f := newRecoveryFixture(t)
	noMargin := mongodb.WithFeedSafetyMargin[ids.AggID](0)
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
	}, noMargin)
	require.ErrorIs(t, <-f.feedErr, failure)
	require.Equal(t, []uint32{1, 2}, f.versions())

	// saved between the runs
	f.deposit(t, id)

	stop := f.run(t, nil, noMargin)
	f.requireVersions(t, 1, 2, 3, 4)
	stop()
}

// The events saved while the stored ones are being forwarded come from the change stream, once.
func TestFeedForwardsTheEventsSavedDuringTheForwardOfTheStoredOnes(t *testing.T) {
	t.Parallel()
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

// Feeds that start while events are being saved deliver all of them, once, with the ones of an aggregate in order.
func TestFeedStartsWhileEventsAreBeingSaved(t *testing.T) {
	t.Parallel()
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

	events, err := f.repo.GetEvents(t.Context(), eventid.Zero, eventid.Max, 0, store.Filter{})
	require.NoError(t, err)
	for i, feed := range feeds {
		require.Eventually(t, func() bool { return len(feed.data.GetEvents()) >= len(events) }, 30*time.Second, 50*time.Millisecond, "feed %d missed events", i)
		time.Sleep(100 * time.Millisecond)
		versions := map[ids.AggID]uint32{}
		for _, e := range feed.data.GetEvents() {
			require.Equal(t, versions[e.AggregateID]+1, e.AggregateVersion, "feed %d, aggregate %s", i, e.AggregateID)
			versions[e.AggregateID]++
		}
		require.Len(t, feed.data.GetEvents(), len(events))
		stops[i]()
	}
}

// An event has the same content when it comes from the collection and when it comes from the change stream.
func TestFeedForwardsTheStoredEventsAsTheyAre(t *testing.T) {
	t.Parallel()
	f := newRecoveryFixture(t)
	acme := eventsourcing.SetCtxDiscriminator(t.Context(), eventsourcing.Discriminator{"tenant": "acme"})
	other := eventsourcing.SetCtxDiscriminator(t.Context(), eventsourcing.Discriminator{"tenant": "other"})
	acme = eventsourcing.SetCtxMetadata(acme, storetests.Metadata)
	f.create(t, other)
	f.create(t, acme)

	filter := &store.Filter{}
	filter.Discriminator.Add("tenant", "acme")
	stop := f.run(t, nil, mongodb.WithFilter[ids.AggID](filter))
	f.requireVersions(t, 1)
	f.create(t, other)
	f.create(t, acme)
	f.requireVersions(t, 1, 1)
	stop()

	want, err := f.repo.GetEvents(t.Context(), eventid.Zero, eventid.Max, 0, *filter)
	require.NoError(t, err)
	require.Len(t, want, 2)
	for i, got := range f.data.GetEvents() {
		require.Equal(t, want[i].ID, got.ID)
		require.Equal(t, want[i].AggregateID, got.AggregateID)
		require.Equal(t, want[i].AggregateKind, got.AggregateKind)
		require.Equal(t, want[i].Kind, got.Kind)
		require.Equal(t, string(want[i].Body), string(got.Body))
		require.Equal(t, eventsourcing.Discriminator{"tenant": "acme"}, got.Discriminator)
		require.Equal(t, storetests.Metadata, got.Metadata)
		require.True(t, want[i].CreatedAt.Equal(got.CreatedAt))
	}
}

func TestFeedStartTime(t *testing.T) {
	t.Parallel()
	f := newRecoveryFixture(t)
	id := f.create(t, t.Context())
	time.Sleep(10 * time.Millisecond)
	start := time.Now()
	time.Sleep(10 * time.Millisecond)
	f.deposit(t, id)

	stop := f.run(t, nil, mongodb.WithFeedStartTime[ids.AggID](start))
	f.requireVersions(t, 2)
	f.deposit(t, id)
	f.requireVersions(t, 2, 3)
	stop()
}
