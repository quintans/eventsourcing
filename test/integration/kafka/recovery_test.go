//go:build integration

package kafka

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing/projection"
	pkafka "github.com/quintans/eventsourcing/projection/kafka"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/sink/kafka"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/test/integration"
	"github.com/quintans/eventsourcing/util/ids"
)

func TestKafkaRecoversLostMessages(t *testing.T) {
	t.Parallel()

	client, err := sarama.NewClient(kafkaUris, sarama.NewConfig())
	require.NoError(t, err)
	admin, err := sarama.NewClusterAdminFromClient(client)
	require.NoError(t, err)
	defer admin.Close()
	topic := test.RandStr("lost")
	require.NoError(t, admin.CreateTopic(topic, &sarama.TopicDetail{NumPartitions: 2, ReplicationFactor: 1}, false))
	sinker, err := kafka.NewSink[ids.AggID](logger, &integration.MockKVStore{}, topic, kafkaUris, nil)
	require.NoError(t, err)
	defer sinker.Close()

	integration.RecoverLostMessages(t, logger, topic, sinker,
		func(ctx context.Context) projection.Consumer[ids.AggID] {
			config := sarama.NewConfig()
			config.ChannelBufferSize = 0
			sub, err := pkafka.NewSubscriberWithBrokers[ids.AggID](ctx, logger, kafkaUris, topic, config)
			require.NoError(t, err)
			return sub
		},
		func() {
			ends := map[int32]int64{}
			for _, p := range []int32{0, 1} {
				ends[p], err = client.GetOffset(topic, p, sarama.OffsetNewest)
				require.NoError(t, err)
			}
			require.NoError(t, admin.DeleteRecords(topic, ends))
		},
	)
}

// A partition is added to the topic, and loses messages before the consumer notices it.
func TestKafkaLosesMessagesOfANewPartition(t *testing.T) {
	t.Parallel()

	f := newOffsetsFixture(t)
	config := sarama.NewConfig()
	config.Metadata.RefreshFrequency = 5 * time.Second
	sub, err := pkafka.NewSubscriberWithBrokers[ids.AggID](t.Context(), logger, kafkaUris, f.topic, config)
	require.NoError(t, err)
	position, err := sub.Position(t.Context(), 0)
	require.NoError(t, err)

	var handled atomic.Int32
	handler := func(context.Context, *sink.Message[ids.AggID], uint32, uint64) error {
		handled.Add(1)
		return nil
	}
	lost := make(chan error, 2)
	require.NoError(t, sub.StartConsumer(t.Context(), nil, "added", handler,
		projection.WithStartPosition[ids.AggID](position),
		projection.WithLostHandler[ids.AggID](func(err error) { lost <- err }),
	))

	require.NoError(t, f.admin.CreatePartitions(f.topic, 2, nil, false))
	f.publish(1, "removed")
	require.NoError(t, f.admin.DeleteRecords(f.topic, map[int32]int64{1: 1}))
	f.publish(1, "left")

	select {
	case err := <-lost:
		require.ErrorIs(t, err, projection.ErrMessagesLost)
	case <-time.After(40 * time.Second):
		require.Fail(t, "it was not noticed")
	}
	require.Zero(t, handled.Load(), "the messages that are left must wait")

	// the old position is not enough, but a new one includes the partition
	require.ErrorIs(t, sub.CheckPosition(t.Context(), position), projection.ErrPositionExpired)
	position, err = sub.Position(t.Context(), time.Minute)
	require.NoError(t, err)
	require.NoError(t, sub.StartConsumer(t.Context(), nil, "added", handler,
		projection.WithStartPosition[ids.AggID](position),
		projection.WithLostHandler[ids.AggID](func(err error) { lost <- err }),
	))
	require.Eventually(t, func() bool { return handled.Load() == 1 }, 20*time.Second, 50*time.Millisecond)
	require.Empty(t, lost)
}
