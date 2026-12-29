package nats

import (
	"context"
	"encoding/json/v2"
	"errors"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing/log"
	"github.com/quintans/eventsourcing/projection"
	snats "github.com/quintans/eventsourcing/sink/nats"
)

// checkInterval is how often a running consumer checks that the stream did not remove messages that it did not handle.
const checkInterval = 10 * time.Second

// progress is up to where the messages of a stream are known to be handled, by any of the instances.
//
// The server does not tell that a consumer missed messages: it delivers the next one that the stream still has, and
// moves the position of the consumer. A gap in the sequences is not enough either, since the missing ones may have been
// handled by other instances. But if the stream still has the message after the last one that is known to be handled,
// nothing was missed until then, and the position of the consumer can be trusted.
//
// If messages were removed and it is not known if they were handled, they are considered lost. When they were handled,
// the projection finds out that it can resume, and continues without a replay.
type progress struct {
	js       nats.JetStreamContext
	stream   string
	consumer string

	mu      sync.Mutex
	created time.Time
	handled uint64
	missing bool // the consumer did not exist in the last check
}

func newProgress(js nats.JetStreamContext, stream, consumer string, pos streamPosition) (*progress, error) {
	p := &progress{js: js, stream: stream, consumer: consumer, created: pos.Created}
	if pos.Next > 0 {
		p.handled = pos.Next - 1
		return p, nil
	}

	info, err := js.StreamInfo(stream)
	if err != nil {
		return nil, faults.Errorf("getting stream '%s': %w", stream, err)
	}
	c, err := js.ConsumerInfo(stream, consumer)
	if err != nil {
		return nil, faults.Errorf("getting consumer '%s' of stream '%s': %w", consumer, stream, err)
	}
	p.created = info.Created
	p.handled = c.AckFloor.Stream
	return p, nil
}

// done records that a message was handled.
func (p *progress) done(seq uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.handled = max(p.handled, seq)
}

// before checks that all the messages before the given one were handled. It only asks the server if there is a gap,
// which is normal when other instances are consuming.
func (p *progress) before(seq uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if seq <= p.handled+1 {
		return nil
	}
	if err := p.check(); err != nil {
		return err
	}
	// a message is only delivered after the previous ones were acknowledged
	p.handled = max(p.handled, seq-1)
	return nil
}

// refresh checks that nothing was lost since the last time.
func (p *progress) refresh() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.check()
}

func (p *progress) check() error {
	// The consumer is read first. If the stream still has everything after that, its position did not skip anything.
	consumer, err := p.js.ConsumerInfo(p.stream, p.consumer)
	if errors.Is(err, nats.ErrConsumerNotFound) || errors.Is(err, nats.ErrStreamNotFound) {
		if p.missing {
			return faults.Errorf("consumer '%s' of stream '%s' was deleted: %w", p.consumer, p.stream, projection.ErrMessagesLost)
		}
		// another instance may be replacing it
		p.missing = true
		return faults.Errorf("getting consumer '%s' of stream '%s': %w", p.consumer, p.stream, err)
	}
	if err != nil {
		return faults.Errorf("getting consumer '%s' of stream '%s': %w", p.consumer, p.stream, err)
	}
	p.missing = false

	info, err := p.js.StreamInfo(p.stream)
	if err != nil {
		return faults.Errorf("getting stream '%s': %w", p.stream, err)
	}
	if !info.Created.Equal(p.created) {
		return faults.Errorf("stream '%s' was created again: %w", p.stream, projection.ErrMessagesLost)
	}
	if info.State.FirstSeq > p.handled+1 {
		return faults.Errorf("stream '%s' starts at %d and only the messages until %d are known to be handled: %w",
			p.stream, info.State.FirstSeq, p.handled, projection.ErrMessagesLost)
	}
	p.handled = max(p.handled, consumer.AckFloor.Stream)
	return nil
}

// watch checks the progress periodically, because without new messages nothing would show that there are missing ones.
func (s *Subscriber[K]) watch(ctx context.Context, progresses map[uint32]*progress, lost func(error)) {
	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		for _, p := range progresses {
			err := p.refresh()
			if errors.Is(err, projection.ErrMessagesLost) {
				lost(err)
				return
			}
			if err != nil && ctx.Err() == nil {
				s.logger.Warn("Failed to check the progress of the consumer", "stream", p.stream, log.Err(err))
			}
		}
	}
}

type progressKey struct{ stream, consumer string }

func (s *Subscriber[K]) setProgress(p *progress) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.progresses == nil {
		s.progresses = map[progressKey]*progress{}
	}
	s.progresses[progressKey{p.stream, p.consumer}] = p
}

func (s *Subscriber[K]) getProgress(stream, consumer string) *progress {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.progresses[progressKey{stream, consumer}]
}

// End returns, as JSON, the end of the stream of each partition, whoever consumes it. See [projection.Tracker].
func (s *Subscriber[K]) End(context.Context) (string, error) {
	ends := map[uint32]streamPosition{}
	// the partitions are consecutive, starting at 1
	for part := uint32(1); ; part++ {
		stream, err := snats.ComposeTopic(s.topic.Topic, part)
		if err != nil {
			return "", faults.Wrap(err)
		}
		info, err := s.js.StreamInfo(stream)
		if errors.Is(err, nats.ErrStreamNotFound) {
			break
		}
		if err != nil {
			return "", faults.Errorf("getting stream '%s': %w", stream, err)
		}
		ends[part] = streamPosition{Created: info.Created, Next: info.State.LastSeq + 1}
	}
	for _, part := range s.topic.Partitions {
		if _, ok := ends[part]; !ok {
			return "", faults.Errorf("the stream of partition %d of topic '%s', or of a previous one, does not exist", part, s.topic.Topic)
		}
	}
	b, err := json.Marshal(ends, json.Deterministic(true))
	return string(b), faults.Wrap(err)
}

// Consumed reports whether the durable consumers have acknowledged all the messages before the end.
// See [projection.Tracker].
func (s *Subscriber[K]) Consumed(_ context.Context, projName, end string) (bool, error) {
	ends := map[uint32]streamPosition{}
	if err := json.Unmarshal([]byte(end), &ends); err != nil {
		return false, faults.Errorf("parsing the end '%s' of topic '%s': %w", end, s.topic.Topic, err)
	}
	for part, pos := range ends {
		stream, err := snats.ComposeTopic(s.topic.Topic, part)
		if err != nil {
			return false, faults.Wrap(err)
		}
		consumed, err := s.consumedStream(stream, s.consumerName(projName), pos)
		if err != nil || !consumed {
			return false, err
		}
	}
	return true, nil
}

func (s *Subscriber[K]) consumedStream(stream, name string, end streamPosition) (bool, error) {
	if p := s.getProgress(stream, name); p != nil {
		err := p.refresh()
		if errors.Is(err, projection.ErrMessagesLost) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.created.Equal(end.Created) && p.handled+1 >= end.Next, nil
	}

	// It is consumed by other instances. The position of a consumer is only known to be of a message that it acknowledged
	// if the stream still has that message. Otherwise, the server may have moved it over messages that were removed.
	consumer, err := s.js.ConsumerInfo(stream, name)
	if errors.Is(err, nats.ErrConsumerNotFound) {
		return false, nil
	}
	if err != nil {
		return false, faults.Errorf("getting consumer '%s' of stream '%s': %w", name, stream, err)
	}
	info, err := s.js.StreamInfo(stream)
	if err != nil {
		return false, faults.Errorf("getting stream '%s': %w", stream, err)
	}
	acked := consumer.AckFloor.Stream
	return info.Created.Equal(end.Created) && acked+1 >= end.Next && (info.State.FirstSeq <= 1 || info.State.FirstSeq <= acked), nil
}
