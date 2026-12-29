//go:build integration

package nats

import (
	"context"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/projection"
	pnats "github.com/quintans/eventsourcing/projection/nats"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/sink/nats"
	"github.com/quintans/eventsourcing/store/mysql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/test/integration"
	"github.com/quintans/eventsourcing/util/ids"
)

func jetStream(t *testing.T) natsgo.JetStreamContext {
	t.Helper()
	nc, err := natsgo.Connect(natsUri)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := nc.JetStream()
	require.NoError(t, err)
	return js
}

func newSubscriber(t *testing.T, ctx context.Context, topic string, partitions ...uint32) *pnats.Subscriber[ids.AggID] {
	t.Helper()
	sub, err := pnats.NewSubscriberWithURL[ids.AggID](ctx, logger, natsUri, projection.ConsumerTopic{Topic: topic, Partitions: partitions})
	require.NoError(t, err)
	return sub
}

func TestNATSPositions(t *testing.T) {
	t.Parallel()

	topic := test.RandStr("positions")
	sinker, err := nats.NewSink[ids.AggID](&integration.MockKVStore{}, logger, topic, 2, natsUri)
	require.NoError(t, err)
	defer sinker.Close()
	js := jetStream(t)

	aggID := ids.New()
	integration.Positions(t,
		func(ctx context.Context) integration.PositionedConsumer { return newSubscriber(t, ctx, topic, 1, 2) },
		func(kind string) {
			e := &eventsourcing.Event[ids.AggID]{ID: eventid.New(), AggregateID: aggID, Kind: eventsourcing.Kind(kind)}
			require.NoError(t, sinker.Sink(t.Context(), e, sink.Meta{ResumeToken: []byte("x")}))
		},
		func() {
			for _, part := range []uint32{1, 2} {
				stream, err := nats.ComposeTopic(topic, part)
				require.NoError(t, err)
				require.NoError(t, js.PurgeStream(stream))
			}
		},
	)

	ctx := t.Context()
	one := newSubscriber(t, ctx, topic, 1)
	position, err := one.Position(ctx, time.Minute)
	require.NoError(t, err)
	require.NoError(t, one.CheckPosition(ctx, position))
	// a position does not serve the consumers of other partitions
	require.ErrorIs(t, newSubscriber(t, ctx, topic, 2).CheckPosition(ctx, position), projection.ErrPositionExpired)

	// the sequences of a stream that was created again are of other messages
	stream, err := nats.ComposeTopic(topic, 2)
	require.NoError(t, err)
	two := newSubscriber(t, ctx, topic, 2)
	position, err = two.Position(ctx, 0)
	require.NoError(t, err)
	info, err := js.StreamInfo(stream)
	require.NoError(t, err)
	require.NoError(t, js.DeleteStream(stream))
	_, err = js.AddStream(&info.Config)
	require.NoError(t, err)
	require.ErrorIs(t, two.CheckPosition(ctx, position), projection.ErrPositionExpired)
}

func TestNATSReplayWhileWriting(t *testing.T) {
	t.Parallel()

	table := test.RandStr("events")
	repo, err := mysql.NewStoreWithURL[ids.AggID](dbConfig.URL(), mysql.WithEventsTable[ids.AggID](table))
	require.NoError(t, err)
	topic := test.RandStr("accounts")
	sinker, err := nats.NewSink[ids.AggID](&integration.MockKVStore{}, logger, topic, 2, natsUri)
	require.NoError(t, err)
	defer sinker.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	integration.EventForwarderWorker(t, ctx, logger, dbConfig.DBConfig, sinker, mysql.WithFeedEventsTable[ids.AggID](table))

	integration.ReplayWhileWriting(t, logger, topic, repo, func(ctx context.Context) projection.Consumer[ids.AggID] {
		return newSubscriber(t, ctx, topic, 1, 2)
	})
}

func TestNATSTracking(t *testing.T) {
	t.Parallel()

	topic := test.RandStr("tracking")
	sinker, err := nats.NewSink[ids.AggID](&integration.MockKVStore{}, logger, topic, 2, natsUri)
	require.NoError(t, err)
	defer sinker.Close()
	js := jetStream(t)

	aggID := ids.New()
	publish := func(kind string) {
		e := &eventsourcing.Event[ids.AggID]{ID: eventid.New(), AggregateID: aggID, Kind: eventsourcing.Kind(kind)}
		require.NoError(t, sinker.Sink(t.Context(), e, sink.Meta{ResumeToken: []byte("x")}))
	}
	expire := func() {
		for _, part := range []uint32{1, 2} {
			stream, err := nats.ComposeTopic(topic, part)
			require.NoError(t, err)
			require.NoError(t, js.PurgeStream(stream))
		}
	}
	integration.Tracking(t, func(ctx context.Context) integration.TrackedConsumer { return newSubscriber(t, ctx, topic, 1, 2) }, publish, expire)

	// the position of a consumer after messages were removed does not tell if it consumed them
	ctx := t.Context()
	other := newSubscriber(t, ctx, topic, 1)
	expire()
	end, err := other.End(ctx)
	require.NoError(t, err)
	require.Contains(t, end, `"2":`, "it includes the partitions of other instances")
	ok, err := other.Consumed(ctx, "tracked", end)
	require.NoError(t, err)
	require.False(t, ok)
}
