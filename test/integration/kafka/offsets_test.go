//go:build integration

package kafka

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	pkafka "github.com/quintans/eventsourcing/projection/kafka"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/util/ids"
)

// offsetsFixture publishes to a given partition and records the kinds of the events that are consumed.
type offsetsFixture struct {
	t        *testing.T
	topic    string
	admin    sarama.ClusterAdmin
	client   sarama.Client
	producer sarama.SyncProducer

	mu      sync.Mutex
	handled []string
}

func newOffsetsFixture(t *testing.T) *offsetsFixture {
	t.Helper()
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.Partitioner = sarama.NewManualPartitioner
	client, err := sarama.NewClient(kafkaUris, config)
	require.NoError(t, err)
	admin, err := sarama.NewClusterAdminFromClient(client)
	require.NoError(t, err)
	t.Cleanup(func() { admin.Close() })
	producer, err := sarama.NewSyncProducerFromClient(client)
	require.NoError(t, err)

	f := &offsetsFixture{t: t, topic: test.RandStr("offsets"), admin: admin, client: client, producer: producer}
	require.NoError(t, admin.CreateTopic(f.topic, &sarama.TopicDetail{NumPartitions: 1, ReplicationFactor: 1}, false))
	return f
}

func (f *offsetsFixture) publish(partition int32, kind string) {
	f.t.Helper()
	body, err := sink.JSONCodec[ids.AggID, *ids.AggID]{}.Encode(&eventsourcing.Event[ids.AggID]{
		ID: eventid.New(), AggregateID: ids.New(), Kind: eventsourcing.Kind(kind),
	})
	require.NoError(f.t, err)
	// a partition that was just created may not have a leader
	require.Eventually(f.t, func() bool {
		_, _, err := f.producer.SendMessage(&sarama.ProducerMessage{Topic: f.topic, Partition: partition, Value: sarama.ByteEncoder(body)})
		if err != nil {
			_ = f.client.RefreshMetadata(f.topic)
		}
		return err == nil
	}, 20*time.Second, 200*time.Millisecond)
}

func (f *offsetsFixture) consume(start *time.Time) (stop func()) {
	f.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	config := sarama.NewConfig()
	// how long it takes to notice a new partition
	config.Metadata.RefreshFrequency = 2 * time.Second
	sub, err := pkafka.NewSubscriberWithBrokers[ids.AggID](ctx, logger, kafkaUris, f.topic, config)
	require.NoError(f.t, err)
	require.NoError(f.t, sub.StartConsumer(ctx, start, "offsets", func(_ context.Context, e *sink.Message[ids.AggID], _ uint32, _ uint64) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.handled = append(f.handled, e.Kind.String())
		return nil
	}))
	return cancel
}

func (f *offsetsFixture) requireHandled(want ...string) {
	f.t.Helper()
	var got []string
	require.Eventually(f.t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		got = slices.Clone(f.handled)
		return len(got) >= len(want)
	}, 40*time.Second, 100*time.Millisecond, "want %v", want)
	require.Equal(f.t, want, got)
}

func (f *offsetsFixture) requireCommitted(offset int64) {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		offsets, err := f.admin.ListConsumerGroupOffsets("offsets_"+f.topic, map[string][]int32{f.topic: {0}})
		if err != nil {
			return false
		}
		block := offsets.GetBlock(f.topic, 0)
		return block != nil && block.Offset == offset
	}, 10*time.Second, 100*time.Millisecond)
}

// The messages that the topic still has are consumed, even if the ones before them were removed.
func TestKafkaExpiredOffsetDoesNotSkipTheRest(t *testing.T) {
	t.Parallel()

	f := newOffsetsFixture(t)
	f.publish(0, "e1")
	start := time.Now().Add(-time.Minute)
	stop := f.consume(&start)
	f.requireHandled("e1")
	f.requireCommitted(1)
	stop()
	time.Sleep(time.Second)

	for _, kind := range []string{"e2", "e3", "e4"} {
		f.publish(0, kind)
	}
	require.NoError(t, f.admin.DeleteRecords(f.topic, map[int32]int64{0: 3}))

	defer f.consume(nil)()
	f.requireHandled("e1", "e4")
}

// The messages published to a new partition before the consumer notices it are not skipped.
func TestKafkaNewPartitionIsConsumedFromTheBeginning(t *testing.T) {
	t.Parallel()

	f := newOffsetsFixture(t)
	start := time.Now()
	defer f.consume(&start)()

	require.NoError(t, f.admin.CreatePartitions(f.topic, 2, nil, false))
	f.publish(1, "early")
	f.requireHandled("early")
}
