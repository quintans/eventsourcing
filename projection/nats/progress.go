package nats

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing/log"
	"github.com/quintans/eventsourcing/projection"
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
