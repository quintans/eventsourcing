//go:build integration

package kafka

import (
	"context"
	"testing"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing/projection"
	pkafka "github.com/quintans/eventsourcing/projection/kafka"
	"github.com/quintans/eventsourcing/sink/kafka"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/test/integration"
	"github.com/quintans/eventsourcing/util/ids"
)

func TestKafkaRestartLongAfterCatchup(t *testing.T) {
	t.Parallel()

	client, err := sarama.NewClient(kafkaUris, sarama.NewConfig())
	require.NoError(t, err)
	admin, err := sarama.NewClusterAdminFromClient(client)
	require.NoError(t, err)
	defer admin.Close()

	topic := test.RandStr("accounts")
	// at least one of the partitions is idle, since there is only one aggregate
	require.NoError(t, admin.CreateTopic(topic, &sarama.TopicDetail{NumPartitions: 2, ReplicationFactor: 1}, false))

	sinker, err := kafka.NewSink[ids.AggID](logger, &integration.MockKVStore{}, topic, kafkaUris, nil)
	require.NoError(t, err)
	defer sinker.Close()

	integration.RestartLongAfterCatchup(t, logger, topic, sinker,
		func(ctx context.Context) projection.Consumer[ids.AggID] {
			sub, err := pkafka.NewSubscriberWithBrokers[ids.AggID](ctx, logger, kafkaUris, topic, nil)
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
