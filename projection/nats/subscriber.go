package nats

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"slices"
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
	_ projection.Positioner           = (*Subscriber[*ulid.ULID])(nil)
	_ projection.Tracker              = (*Subscriber[*ulid.ULID])(nil)
)

type Subscriber[K eventsourcing.ID] struct {
	logger *slog.Logger
	js     nats.JetStreamContext
	topic  projection.ConsumerTopic
	codec  sink.Codec[K]

	mu            sync.RWMutex
	subscriptions []*nats.Subscription
	// progresses of the running consumers, by stream and consumer
	progresses map[progressKey]*progress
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

// streamPosition is a position in the stream of a partition.
type streamPosition struct {
	// Created identifies the stream, because the sequences start again if it is recreated.
	Created time.Time `json:"created"`
	// Next is the sequence of the first message to consume.
	Next uint64 `json:"next"`
}

// Position returns, as JSON, the sequence of the next message of each partition. See [projection.Positioner].
func (s *Subscriber[K]) Position(ctx context.Context, overlap time.Duration) (string, error) {
	since := time.Now().Add(-overlap)
	positions := map[uint32]streamPosition{}
	for _, part := range s.topic.Partitions {
		stream, err := snats.ComposeTopic(s.topic.Topic, part)
		if err != nil {
			return "", faults.Wrap(err)
		}
		// read first, so that a message arriving in between is not skipped
		info, err := s.js.StreamInfo(stream)
		if err != nil {
			return "", faults.Errorf("getting stream '%s': %w", stream, err)
		}
		next := info.State.LastSeq + 1
		if overlap > 0 {
			at, err := s.sequenceAt(ctx, stream, since)
			if err != nil {
				return "", faults.Errorf("getting the sequence of stream '%s' at %s: %w", stream, since, err)
			}
			next = min(next, at)
		}
		positions[part] = streamPosition{Created: info.Created, Next: next}
	}
	b, err := json.Marshal(positions, json.Deterministic(true))
	return string(b), faults.Wrap(err)
}

// sequenceAt returns the sequence of the first message since a time, or the next one if there are none.
// The server only tells it to a consumer, so it creates a temporary one.
func (s *Subscriber[K]) sequenceAt(ctx context.Context, stream string, since time.Time) (uint64, error) {
	consumer, err := s.js.AddConsumer(stream, &nats.ConsumerConfig{
		DeliverPolicy: nats.DeliverByStartTimePolicy,
		OptStartTime:  &since,
		AckPolicy:     nats.AckExplicitPolicy,
		// if it cannot be deleted
		InactiveThreshold: time.Minute,
	})
	if err != nil {
		return 0, faults.Wrap(err)
	}
	if err := s.js.DeleteConsumer(stream, consumer.Name); err != nil {
		s.logger.Warn("Failed to delete temporary consumer", "stream", stream, "consumer", consumer.Name, log.Err(err))
	}
	return consumer.Delivered.Stream + 1, nil
}

// CheckPosition reports whether the streams still have all the messages after the position. See [projection.Positioner].
func (s *Subscriber[K]) CheckPosition(ctx context.Context, position string) error {
	positions, err := s.parsePosition(position)
	if err != nil {
		return err
	}
	for part, pos := range positions {
		if err := s.checkStream(ctx, part, pos); err != nil {
			return err
		}
	}
	return nil
}

func (s *Subscriber[K]) parsePosition(position string) (map[uint32]streamPosition, error) {
	all := map[uint32]streamPosition{}
	if err := json.Unmarshal([]byte(position), &all); err != nil {
		return nil, faults.Errorf("position '%s' is not of NATS: %w: %w", position, projection.ErrPositionExpired, err)
	}
	positions := map[uint32]streamPosition{}
	for _, part := range s.topic.Partitions {
		pos, ok := all[part]
		if !ok || pos.Next == 0 {
			// it can be of a consumer of the same projection for other partitions
			return nil, faults.Errorf("position '%s' does not have partition %d: %w", position, part, projection.ErrPositionExpired)
		}
		positions[part] = pos
	}
	return positions, nil
}

func (s *Subscriber[K]) checkStream(ctx context.Context, part uint32, pos streamPosition) error {
	stream, err := snats.ComposeTopic(s.topic.Topic, part)
	if err != nil {
		return faults.Wrap(err)
	}
	info, err := s.js.StreamInfo(stream)
	if err != nil {
		return faults.Errorf("getting stream '%s': %w", stream, err)
	}
	if !info.Created.Equal(pos.Created) || info.State.FirstSeq > pos.Next || info.State.LastSeq+1 < pos.Next {
		return faults.Errorf("sequence %d of stream '%s', created at %s, is not between %d and %d of the one created at %s: %w",
			pos.Next, stream, pos.Created, info.State.FirstSeq, info.State.LastSeq+1, info.Created, projection.ErrPositionExpired)
	}
	return nil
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
		consumer, err := s.js.ConsumerInfo(stream, name)
		if errors.Is(err, nats.ErrConsumerNotFound) {
			s.logger.Info("Cannot resume without a durable consumer", "stream", stream, "consumer", name)
			return false, nil
		}
		if err != nil {
			return false, faults.Errorf("getting consumer '%s' of stream '%s': %w", name, stream, err)
		}
		info, err := s.js.StreamInfo(stream)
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

// ensureConsumer makes sure that there is a durable consumer. With a start time or sequence, its position is replaced.
//
// It is not left to the subscription because a consumer created by the subscription is deleted when it ends,
// losing the position of the projection.
func (s *Subscriber[K]) ensureConsumer(stream, name string, startTime *time.Time, startSeq uint64, ackWait time.Duration) error {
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
	switch {
	case startSeq > 0:
		cfg.DeliverPolicy = nats.DeliverByStartSequencePolicy
		cfg.OptStartSeq = startSeq
	case startTime != nil:
		cfg.DeliverPolicy = nats.DeliverByStartTimePolicy
		cfg.OptStartTime = startTime
	}

	info, err := s.js.ConsumerInfo(stream, name)
	if err != nil && !errors.Is(err, nats.ErrConsumerNotFound) {
		return faults.Errorf("getting consumer: %w", err)
	}
	if err == nil {
		if cfg.DeliverPolicy == nats.DeliverAllPolicy {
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

	var positions map[uint32]streamPosition
	if opts.StartPosition != "" {
		var err error
		positions, err = s.parsePosition(opts.StartPosition)
		if err != nil {
			return err
		}
	}

	// All the positions are set before consuming any message
	groupName := s.consumerName(projName)
	for _, part := range s.topic.Partitions {
		natsTopic, err := snats.ComposeTopic(s.topic.Topic, part)
		if err != nil {
			return faults.Wrap(err)
		}
		pos, ok := positions[part]
		if ok {
			logger.Info("Starting consumer from a sequence", "from", pos.Next, "partition", part)
		} else if startTime != nil {
			logger.Info("Starting consumer from start time", "from", *startTime, "partition", part)
		}
		if err := s.ensureConsumer(natsTopic, groupName, startTime, pos.Next, opts.AckWait); err != nil {
			return faults.Errorf("preparing consumer '%s' of stream '%s': %w", groupName, natsTopic, err)
		}
		if ok {
			// checked after, so that no message is removed in between
			if err := s.checkStream(ctx, part, pos); err != nil {
				return err
			}
		}
	}

	progresses := map[uint32]*progress{}
	if opts.Lost != nil {
		for _, part := range s.topic.Partitions {
			natsTopic, err := snats.ComposeTopic(s.topic.Topic, part)
			if err != nil {
				return faults.Wrap(err)
			}
			progresses[part], err = newProgress(s.js, natsTopic, groupName, positions[part])
			if err != nil {
				return err
			}
			s.setProgress(progresses[part])
		}
	}

	var subs []*nats.Subscription
	workerCtx := ctx
	ctx, stop := context.WithCancel(ctx)
	defer func() {
		if er == nil {
			return
		}
		// it can be started again
		stop()
		for _, sub := range subs {
			_ = sub.Unsubscribe()
		}
	}()

	// handling is held by the messages being handled, and stopping waits for them
	var handling sync.RWMutex
	lostCh := make(chan error, 1)
	lost := func(err error) {
		select {
		case lostCh <- err:
		default:
		}
		stop()
	}
	for _, part := range s.topic.Partitions {
		natsTopic, err := snats.ComposeTopic(s.topic.Topic, part)
		if err != nil {
			return faults.Wrap(err)
		}

		progress := progresses[part]
		callback := func(m *nats.Msg) {
			handling.RLock()
			defer handling.RUnlock()
			if ctx.Err() != nil {
				_ = m.Nak()
				return
			}

			evt, er := s.codec.Decode(m.Data)
			if er != nil {
				logger.Error("unable to unmarshal event", "event", string(m.Data), log.Err(er))
				_ = m.Nak()
				return
			}
			seq := sequence(m)
			if progress != nil && seq > 0 {
				if err := progress.before(seq); err != nil {
					// it is not acknowledged, so that the position of the consumer does not hide the missing ones
					if errors.Is(err, projection.ErrMessagesLost) {
						_ = m.Nak()
						lost(err)
						return
					}
					logger.Error("Failed to check if there are missing messages", "sequence", seq, log.Err(err))
					_ = m.NakWithDelay(time.Second)
					return
				}
			}
			if opts.Filter == nil || opts.Filter(evt) {
				er = handler(ctx, evt, part, seq)
				if er != nil {
					logger.Error("Error when handling event", "eventID", evt.ID, log.Err(er))
					_ = m.Nak()
					return
				}
			}

			if progress != nil {
				progress.done(seq)
			}
			if er := m.Ack(); er != nil {
				logger.Error("Failed to ACK", "sequence", seq, "event", evt, log.Err(er))
				return
			}
		}
		sub, err := s.js.QueueSubscribe(natsTopic, groupName, callback, nats.Bind(natsTopic, groupName), nats.ManualAck())
		if err != nil {
			return faults.Errorf("subscribing to %s: %w", natsTopic, err)
		}

		subs = append(subs, sub)
	}
	s.mu.Lock()
	s.subscriptions = append(s.subscriptions, subs...)
	s.mu.Unlock()

	if opts.Lost != nil {
		go s.watch(ctx, progresses, lost)
	}
	go func() {
		<-ctx.Done()
		stop()
		s.unsubscribe(subs)
		handling.Lock()
		defer handling.Unlock()
		select {
		case err := <-lostCh:
			if workerCtx.Err() == nil {
				opts.Lost(err)
			}
		default:
		}
	}()
	return nil
}

func (s *Subscriber[K]) stopConsumer() {
	s.mu.RLock()
	subs := slices.Clone(s.subscriptions)
	s.mu.RUnlock()
	s.unsubscribe(subs)
}

// unsubscribe stops the subscriptions that were not stopped yet.
func (s *Subscriber[K]) unsubscribe(subs []*nats.Subscription) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, sub := range subs {
		i := slices.Index(s.subscriptions, sub)
		if i < 0 {
			continue
		}
		s.subscriptions = slices.Delete(s.subscriptions, i, i+1)
		err := sub.Unsubscribe()
		if err != nil {
			s.logger.Warn("Failed to unsubscribe", "topic", s.topic.Topic, log.Err(err))
		} else {
			s.logger.Info("Unsubscribed", "topic", s.topic.Topic)
		}
	}
}

func sequence(m *nats.Msg) uint64 {
	md, err := m.Metadata()
	if err != nil || md == nil {
		return 0
	}
	return md.Sequence.Stream
}
