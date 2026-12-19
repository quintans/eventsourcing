package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/oklog/ulid/v2"
	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/encoding"
	"github.com/quintans/eventsourcing/log"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/util"

	"github.com/IBM/sarama"
)

var _ sink.Sinker[*ulid.ULID] = (*Sink[*ulid.ULID])(nil)

type Sink[K eventsourcing.ID] struct {
	kvStore       store.KVStore
	logger        *slog.Logger
	producer      sarama.SyncProducer
	topic         string
	allPartitions []int32
	codec         sink.Codec[K]
	brokers       []string
	client        sarama.Client
	resumes       *sink.ResumeSaver
	closeOnce     sync.Once
}

// NewSink instantiate a Kafka sink
func NewSink[K eventsourcing.ID, PK eventsourcing.IDPt[K]](logger *slog.Logger, kvStore store.KVStore, topic string, brokers []string, config *sarama.Config) (*Sink[K], error) {
	// producer config
	if config == nil {
		config = sarama.NewConfig()
	}
	config.Producer.Retry.Max = 5
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Return.Successes = true
	config.Producer.Return.Errors = true

	client, err := sarama.NewClient(brokers, config)
	if err != nil {
		return nil, faults.Errorf("initializing kafka client: %w", err)
	}
	prd, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		_ = client.Close()
		return nil, faults.Errorf("initializing kafka producer: %w", err)
	}

	allPartitions, err := client.Partitions(topic)
	if err != nil {
		_ = prd.Close()
		_ = client.Close()
		return nil, faults.Errorf("getting partitions: %w", err)
	}

	s := &Sink[K]{
		kvStore:       kvStore,
		logger:        logger.With("sink", "kafka"),
		topic:         topic,
		codec:         sink.JSONCodec[K, PK]{},
		producer:      prd,
		allPartitions: util.NormalizeKafkaPartitions(allPartitions),
		brokers:       brokers,
		client:        client,
		resumes:       sink.NewResumeSaver(logger.With("sink", "kafka", "topic", topic), kvStore),
	}

	return s, nil
}

func (s *Sink[K]) SetCodec(codec sink.Codec[K]) {
	s.codec = codec
}

// Close stops the sink, after saving the pending resume tokens. It can be called more than once.
func (s *Sink[K]) Close() {
	s.closeOnce.Do(func() {
		if err := s.producer.Close(); err != nil {
			s.logger.Warn("Failed to close producer", log.Err(err))
		}
		if err := s.client.Close(); err != nil {
			s.logger.Warn("Failed to close client", log.Err(err))
		}
	})
	s.resumes.Close()
}

// ResumeTokens iterates over all the last saved resumed token per partition
// It will return 0 if there is no last message
func (s *Sink[K]) ResumeTokens(ctx context.Context, forEach func(resumeToken encoding.Base64) error) (e error) {
	defer faults.Catch(&e, "ResumeTokens(...)")

	for _, partition := range s.allPartitions {
		topic, err := resumeTokenKey(s.topic, partition)
		if err != nil {
			return faults.Wrap(err)
		}
		resume, err := s.kvStore.Get(ctx, topic)
		if err != nil {
			if errors.Is(err, store.ErrResumeTokenNotFound) {
				continue
			}
			return faults.Wrap(err)
		}

		dec, err := encoding.ParseBase64(resume)
		if err != nil {
			return faults.Wrap(err)
		}
		err = forEach(dec)
		if err != nil {
			return faults.Wrap(err)
		}
	}
	return nil
}

func resumeTokenKey(topic string, partitionID int32) (_ string, e error) {
	defer faults.Catch(&e, "resumeTokenKey(topic=%s, partitionID=%d)", topic, partitionID)

	if topic == "" {
		return "", faults.New("topic root cannot be empty")
	}
	if partitionID < 1 {
		return "", faults.Errorf("the partitionID (%d) must be greater than  0", partitionID)
	}
	return fmt.Sprintf("%s#%d", topic, partitionID), nil
}

// Sink sends the event to the message queue
func (s *Sink[K]) Sink(_ context.Context, e *eventsourcing.Event[K], m sink.Meta) (er error) {
	defer faults.Catch(&er, "Sink(...)")

	body, err := s.codec.Encode(e)
	if err != nil {
		return faults.Errorf("encoding event: %w", err)
	}

	msg := &sarama.ProducerMessage{
		Topic: s.topic,
		Key:   sarama.StringEncoder(e.AggregateID.String()),
		Value: sarama.ByteEncoder(body),
	}
	partition, _, err := s.producer.SendMessage(msg)
	if err != nil {
		return faults.Errorf("sending message: %w", err)
	}

	topic, err := resumeTokenKey(s.topic, partition+1)
	if err != nil {
		return faults.Wrap(err)
	}
	s.resumes.Save(topic, m.ResumeToken)

	return nil
}
