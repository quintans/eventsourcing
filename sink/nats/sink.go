package nats

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/nats-io/nats.go"
	"github.com/oklog/ulid/v2"
	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/encoding"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/util"
)

var _ sink.Sinker[*ulid.ULID] = (*Sink[*ulid.ULID])(nil)

type Sink[K eventsourcing.ID] struct {
	kvStore         store.KVStore
	logger          *slog.Logger
	topic           string
	nc              *nats.Conn
	js              nats.JetStreamContext
	totalPartitions uint32
	codec           sink.Codec[K]
	resumes         *sink.ResumeSaver
}

// NewSink instantiate NATS sink
func NewSink[K eventsourcing.ID, PK eventsourcing.IDPt[K]](kvStore store.KVStore, logger *slog.Logger, topic string, totalPartitions uint32, url string, options ...nats.Option) (_ *Sink[K], err error) {
	defer faults.Catch(&err, "NewSink(topic=%s, totalPartitions=%d)", topic, totalPartitions)

	p := &Sink[K]{
		kvStore:         kvStore,
		logger:          logger.With("sink", "nats"),
		topic:           topic,
		totalPartitions: totalPartitions,
		codec:           sink.JSONCodec[K, PK]{},
	}

	nc, err := nats.Connect(url, options...)
	if err != nil {
		return nil, faults.Errorf("Could not instantiate Nats connection: %w", err)
	}
	p.nc = nc
	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		return nil, faults.Errorf("Could not instantiate Nats jetstream context: %w", err)
	}
	p.js = js

	for p := uint32(1); p <= totalPartitions; p++ {
		t, err := ComposeTopic(topic, p)
		if err != nil {
			nc.Close()
			return nil, faults.Wrap(err)
		}
		if err := createStream(logger, js, t); err != nil {
			nc.Close()
			return nil, faults.Wrap(err)
		}
	}

	p.resumes = sink.NewResumeSaver(p.logger.With("topic", topic), kvStore)

	return p, nil
}

func (s *Sink[K]) SetCodec(codec sink.Codec[K]) {
	s.codec = codec
}

// Close stops the sink, after saving the pending resume tokens. It can be called more than once.
func (s *Sink[K]) Close() {
	s.nc.Close()
	s.resumes.Close()
}

// ResumeTokens iterates over all the last saved resumed token per partition
// It will return 0 if there is no last message
func (s *Sink[K]) ResumeTokens(ctx context.Context, forEach func(resumeToken encoding.Base64) error) error {
	for p := uint32(1); p <= s.totalPartitions; p++ {
		topic, err := ComposeTopic(s.topic, p)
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

// Sink sends the event to the message queue
func (s *Sink[K]) Sink(ctx context.Context, e *eventsourcing.Event[K], m sink.Meta) error {
	b, err := s.codec.Encode(e)
	if err != nil {
		return err
	}

	partition := util.CalcPartition(e.AggregateIDHash, s.totalPartitions)

	natsTopic, err := ComposeTopic(s.topic, partition)
	if err != nil {
		return faults.Wrap(err)
	}

	// TODO should be configurable
	bo := backoff.NewExponentialBackOff()
	bo.MaxElapsedTime = 10 * time.Second

	err = backoff.Retry(func() error {
		if er := ctx.Err(); er != nil {
			return backoff.Permanent(er)
		}
		_, er := s.js.Publish(natsTopic, b)
		if er != nil && s.nc.IsClosed() {
			return backoff.Permanent(er)
		}
		return er
	}, bo)
	if err != nil {
		return faults.Errorf("failed to send message %+v on topic %s: %w", e, natsTopic, err)
	}

	s.resumes.Save(natsTopic, m.ResumeToken)

	return nil
}

func createStream(logger *slog.Logger, js nats.JetStreamContext, topic string) error {
	// Check if the ORDERS stream already exists; if not, create it.
	_, err := js.StreamInfo(topic)
	if err == nil {
		logger.Info("stream found", "stream", topic)
		return nil
	}

	logger.Info("stream not found. creating.", "stream", topic)
	_, err = js.AddStream(&nats.StreamConfig{
		Name: topic,
	})
	return faults.Wrap(err)
}
