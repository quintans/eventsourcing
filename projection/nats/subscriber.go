package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/oklog/ulid/v2"
	"github.com/teris-io/shortid"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing/log"
	"github.com/quintans/eventsourcing/projection"
	"github.com/quintans/eventsourcing/sink"
	snats "github.com/quintans/eventsourcing/sink/nats"
)

func NewSubscriberWithURL[K eventsourcing.ID, PK eventsourcing.IDPt[K]](
	ctx context.Context,
	logger *slog.Logger,
	url string,
	topic projection.ConsumerTopic,
) (*Subscriber[K], error) {
	nc, err := nats.Connect(url)
	if err != nil {
		return nil, faults.Errorf("instantiating NATS connection: %w", err)
	}
	subscriber, err := NewSubscriberWithConn[K, PK](
		logger,
		nc,
		topic,
	)
	if err != nil {
		return nil, faults.Wrap(err)
	}
	go func() {
		<-ctx.Done()
		subscriber.stopConsumer()
		nc.Close()
	}()

	return subscriber, nil
}

func NewSubscriberWithConn[K eventsourcing.ID, PK eventsourcing.IDPt[K]](
	logger *slog.Logger,
	nc *nats.Conn,
	topic projection.ConsumerTopic,
) (*Subscriber[K], error) {
	stream, err := nc.JetStream()
	if err != nil {
		return nil, faults.Wrap(err)
	}

	return NewSubscriber[K, PK](logger, stream, topic), nil
}

type SubOption[K eventsourcing.ID] func(*Subscriber[K])

func WithMsgCodec[K eventsourcing.ID](codec sink.Codec[K]) SubOption[K] {
	return func(r *Subscriber[K]) {
		r.codec = codec
	}
}

var (
	_ projection.Consumer[*ulid.ULID] = (*Subscriber[*ulid.ULID])(nil)
	_ projection.Resumer              = (*Subscriber[*ulid.ULID])(nil)
)

type Subscriber[K eventsourcing.ID] struct {
	logger *slog.Logger
	js     nats.JetStreamContext
	topic  projection.ConsumerTopic
	codec  sink.Codec[K]

	mu            sync.RWMutex
	subscriptions []*nats.Subscription
}

func NewSubscriber[K eventsourcing.ID, PK eventsourcing.IDPt[K]](
	logger *slog.Logger,
	js nats.JetStreamContext,
	topic projection.ConsumerTopic,
	options ...SubOption[K],
) *Subscriber[K] {
	s := &Subscriber[K]{
		logger: logger,
		js:     js,
		topic:  topic,
		codec:  sink.JSONCodec[K, PK]{},
	}
	s.logger = logger.With(
		"subscriber", "nats",
		"id", "subscriber-"+shortid.MustGenerate(),
	)

	for _, o := range options {
		o(s)
	}

	return s
}

func (s *Subscriber[K]) Topic() string {
	return s.topic.Topic
}

// CanResume reports whether every partition has a durable consumer for the projection
// and the stream still has all the messages after its position.
func (s *Subscriber[K]) CanResume(ctx context.Context, projName string) (bool, error) {
	name := s.consumerName(projName)
	for _, part := range s.topic.Partitions {
		stream, err := snats.ComposeTopic(s.topic.Topic, part)
		if err != nil {
			return false, faults.Wrap(err)
		}
		consumer, err := s.js.ConsumerInfo(stream, name, nats.Context(ctx))
		if errors.Is(err, nats.ErrConsumerNotFound) {
			s.logger.Info("Cannot resume without a durable consumer", "stream", stream, "consumer", name)
			return false, nil
		}
		if err != nil {
			return false, faults.Errorf("getting consumer '%s' of stream '%s': %w", name, stream, err)
		}
		info, err := s.js.StreamInfo(stream, nats.Context(ctx))
		if err != nil {
			return false, faults.Errorf("getting stream '%s': %w", stream, err)
		}

		// When messages are removed, the server moves the position of the consumer to the first one that is left,
		// hiding the ones that were missed. So, unless nothing was ever removed, the position is only trusted
		// if the stream still has a message acknowledged by the consumer.
		first, acked := info.State.FirstSeq, consumer.AckFloor.Stream
		if first > 1 && acked < first {
			s.logger.Info("Cannot resume from the position of the consumer",
				"stream", stream, "consumer", name, "acknowledged", acked, "first", first,
			)
			return false, nil
		}
	}

	return true, nil
}

// consumerName is the name of the durable consumer and of its queue group.
func (s *Subscriber[K]) consumerName(projName string) string {
	// no dots (.) allowed
	return strings.ReplaceAll(fmt.Sprintf("%s:%s", s.topic.Topic, projName), ".", "_")
}

// ensureConsumer makes sure that there is a durable consumer. With a start time, its position is replaced.
//
// It is not left to the subscription because a consumer created by the subscription is deleted when it ends,
// losing the position of the projection.
func (s *Subscriber[K]) ensureConsumer(stream, name string, startTime *time.Time, ackWait time.Duration) error {
	cfg := &nats.ConsumerConfig{
		Durable:        name,
		DeliverGroup:   name,
		DeliverSubject: nats.NewInbox(),
		FilterSubject:  stream,
		DeliverPolicy:  nats.DeliverAllPolicy,
		AckPolicy:      nats.AckExplicitPolicy,
		AckWait:        ackWait,
		MaxAckPending:  1,
	}
	if startTime != nil {
		cfg.DeliverPolicy = nats.DeliverByStartTimePolicy
		cfg.OptStartTime = startTime
	}

	info, err := s.js.ConsumerInfo(stream, name)
	if err != nil && !errors.Is(err, nats.ErrConsumerNotFound) {
		return faults.Errorf("getting consumer: %w", err)
	}
	if err == nil {
		if startTime == nil {
			if info.Config.AckWait == ackWait {
				return nil
			}
			info.Config.AckWait = ackWait
			_, err := s.js.UpdateConsumer(stream, &info.Config)
			return faults.Wrapf(err, "updating consumer")
		}
		// the start of a consumer cannot be changed
		if err := s.js.DeleteConsumer(stream, name); err != nil && !errors.Is(err, nats.ErrConsumerNotFound) {
			return faults.Errorf("replacing consumer: %w", err)
		}
		// other instances may be subscribed to it
		cfg.DeliverSubject = info.Config.DeliverSubject
	}

	_, err = s.js.AddConsumer(stream, cfg)
	if errors.Is(err, nats.ErrConsumerNameAlreadyInUse) {
		// another instance has just created it
		return nil
	}
	return faults.Wrapf(err, "creating consumer")
}

func (s *Subscriber[K]) StartConsumer(ctx context.Context, startTime *time.Time, projName string, handler projection.ConsumerHandler[K], options ...projection.ConsumerOption[K]) (er error) {
	logger := s.logger.With("topic", s.topic.Topic)
	opts := projection.ConsumerOptions[K]{
		AckWait: 30 * time.Second,
	}
	for _, v := range options {
		v(&opts)
	}

	for _, part := range s.topic.Partitions {

		natsTopic, err := snats.ComposeTopic(s.topic.Topic, part)
		if err != nil {
			return faults.Wrap(err)
		}

		callback := func(m *nats.Msg) {
			evt, er := s.codec.Decode(m.Data)
			if er != nil {
				logger.Error("unable to unmarshal event", "event", string(m.Data), log.Err(er))
				_ = m.Nak()
				return
			}
			seq := sequence(m)
			if opts.Filter == nil || opts.Filter(evt) {
				er = handler(ctx, evt, part, seq)
				if er != nil {
					logger.Error("Error when handling event", "eventID", evt.ID, log.Err(er))
					_ = m.Nak()
					return
				}
			}

			if er := m.Ack(); er != nil {
				logger.Error("Failed to ACK", "sequence", seq, "event", evt, log.Err(er))
				return
			}
		}
		groupName := s.consumerName(projName)
		if startTime != nil {
			logger.Info("Starting consumer from start time", "from", *startTime, "partition", part)
		}
		if err := s.ensureConsumer(natsTopic, groupName, startTime, opts.AckWait); err != nil {
			return faults.Errorf("preparing consumer '%s' of stream '%s': %w", groupName, natsTopic, err)
		}

		sub, err := s.js.QueueSubscribe(natsTopic, groupName, callback, nats.Bind(natsTopic, groupName), nats.ManualAck())
		if err != nil {
			return faults.Errorf("subscribing to %s: %w", natsTopic, err)
		}

		s.mu.Lock()
		s.subscriptions = append(s.subscriptions, sub)
		s.mu.Unlock()
	}

	go func() {
		<-ctx.Done()
		s.stopConsumer()
	}()
	return nil
}

func (s *Subscriber[K]) stopConsumer() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.subscriptions == nil {
		return
	}

	for _, sub := range s.subscriptions {
		err := sub.Unsubscribe()
		if err != nil {
			s.logger.Warn("Failed to unsubscribe", "topic", s.topic.Topic, log.Err(err))
		} else {
			s.logger.Info("Unsubscribed", "topic", s.topic.Topic)
		}
	}

	s.subscriptions = nil
}

func sequence(m *nats.Msg) uint64 {
	md, err := m.Metadata()
	if err != nil || md == nil {
		return 0
	}
	return md.Sequence.Stream
}
