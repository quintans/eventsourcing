//go:build integration

package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing/projection"
	pkafka "github.com/quintans/eventsourcing/projection/kafka"
	"github.com/quintans/eventsourcing/sink/kafka"
	"github.com/quintans/eventsourcing/store/mysql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/test/integration"
	"github.com/quintans/eventsourcing/util/ids"
)

func newSubscriber(t *testing.T, ctx context.Context, topic string) *pkafka.Subscriber[ids.AggID] {
	t.Helper()
	sub, err := pkafka.NewSubscriberWithBrokers[ids.AggID](ctx, logger, kafkaUris, topic, nil)
	require.NoError(t, err)
	return sub
}

func TestKafkaPositions(t *testing.T) {
	t.Parallel()

	f := newOffsetsFixture(t)
	require.NoError(t, f.admin.CreatePartitions(f.topic, 2, nil, false))
	f.publish(1, "e0") // waits for the new partition
	require.NoError(t, f.admin.DeleteRecords(f.topic, map[int32]int64{1: 1}))

	integration.Positions(t,
		func(ctx context.Context) integration.PositionedConsumer { return newSubscriber(t, ctx, f.topic) },
		func(kind string) { f.publish(0, kind) },
		func() {
			end, err := f.client.GetOffset(f.topic, 0, sarama.OffsetNewest)
			require.NoError(t, err)
			require.NoError(t, f.admin.DeleteRecords(f.topic, map[int32]int64{0: end}))
		},
	)

	ctx := t.Context()
	sub := newSubscriber(t, ctx, f.topic)
	// partitions cannot be removed, so it is another topic
	require.ErrorIs(t, sub.CheckPosition(ctx, `{"0":4,"1":1,"2":0}`), projection.ErrPositionExpired)
	// all the messages of a partition that was added later are needed
	require.ErrorIs(t, sub.CheckPosition(ctx, `{"0":4}`), projection.ErrPositionExpired)
	require.NoError(t, f.admin.CreatePartitions(f.topic, 3, nil, false))
	require.Eventually(t, func() bool { return sub.CheckPosition(ctx, `{"0":4,"1":1}`) == nil }, 20*time.Second, 200*time.Millisecond)
	// and so it is if it has less messages
	require.ErrorIs(t, sub.CheckPosition(ctx, `{"0":100,"1":1}`), projection.ErrPositionExpired)
}

func TestKafkaReplayWhileWriting(t *testing.T) {
	t.Parallel()

	table := test.RandStr("events")
	repo, err := mysql.NewStoreWithURL[ids.AggID](dbConfig.URL(), mysql.WithEventsTable[ids.AggID](table))
	require.NoError(t, err)
	client, err := sarama.NewClient(kafkaUris, sarama.NewConfig())
	require.NoError(t, err)
	admin, err := sarama.NewClusterAdminFromClient(client)
	require.NoError(t, err)
	defer admin.Close()
	topic := test.RandStr("accounts")
	require.NoError(t, admin.CreateTopic(topic, &sarama.TopicDetail{NumPartitions: 2, ReplicationFactor: 1}, false))
	sinker, err := kafka.NewSink[ids.AggID](logger, &integration.MockKVStore{}, topic, kafkaUris, nil)
	require.NoError(t, err)
	defer sinker.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	integration.EventForwarderWorker(t, ctx, logger, dbConfig.DBConfig, sinker, mysql.WithFeedEventsTable[ids.AggID](table))

	integration.ReplayWhileWriting(t, logger, topic, repo, func(ctx context.Context) projection.Consumer[ids.AggID] {
		return newSubscriber(t, ctx, topic)
	})
}

func TestKafkaTracking(t *testing.T) {
	t.Parallel()

	f := newOffsetsFixture(t)
	// nothing is published to the second partition
	require.NoError(t, f.admin.CreatePartitions(f.topic, 2, nil, false))
	require.Eventually(t, func() bool {
		_ = f.client.RefreshMetadata(f.topic)
		partitions, err := f.client.Partitions(f.topic)
		return err == nil && len(partitions) == 2
	}, 20*time.Second, 100*time.Millisecond)

	integration.Tracking(t,
		func(ctx context.Context) integration.TrackedConsumer { return newSubscriber(t, ctx, f.topic) },
		func(kind string) { f.publish(0, kind) },
		func() {
			end, err := f.client.GetOffset(f.topic, 0, sarama.OffsetNewest)
			require.NoError(t, err)
			require.NoError(t, f.admin.DeleteRecords(f.topic, map[int32]int64{0: end}))
		},
	)
}
