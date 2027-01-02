package poller

import (
	"context"
	"log/slog"
	"time"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/log"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/faults"
)

const (
	maxWait    = time.Minute
	minBackoff = 100 * time.Millisecond

	defaultPollInterval    = 200 * time.Millisecond
	defaultMaxPollInterval = 2 * time.Second
)

type Repository[K eventsourcing.ID] interface {
	// PendingEvents returns the events matching the filter that were not yet forwarded, oldest first.
	PendingEvents(ctx context.Context, batchSize int, filter store.Filter) ([]*eventsourcing.Event[K], error)
	AfterSink(ctx context.Context, eID eventid.EventID) error
}

type Poller[K eventsourcing.ID] struct {
	logger *slog.Logger
	store  Repository[K]
	// pullInterval is the interval while there are events. It doubles with every empty pull, up to maxPullInterval.
	pullInterval    time.Duration
	maxPullInterval time.Duration
	limit           int
	aggregateKinds  []eventsourcing.Kind
	discriminator   store.DiscriminatorFilter
	splits          uint32
	splitIDs        []uint32
}

type Option[K eventsourcing.ID] func(*Poller[K])

// WithPollInterval sets the shortest interval between polls, used while there are events to forward.
// The interval doubles every time the outbox is found empty, up to the one set by WithMaxPollInterval.
// The default is 200ms.
func WithPollInterval[K eventsourcing.ID](pollInterval time.Duration) Option[K] {
	return func(p *Poller[K]) {
		p.pullInterval = pollInterval
	}
}

// WithMaxPollInterval sets the longest interval between polls, reached when the outbox stays empty.
// It is the longest that an event can wait to be noticed after a quiet period. The default is 2s.
// If it is not greater than the poll interval, the outbox is always polled at the poll interval.
func WithMaxPollInterval[K eventsourcing.ID](maxPollInterval time.Duration) Option[K] {
	return func(p *Poller[K]) {
		p.maxPullInterval = maxPollInterval
	}
}

func WithLimit[K eventsourcing.ID](limit int) Option[K] {
	return func(p *Poller[K]) {
		if limit > 0 {
			p.limit = limit
		}
	}
}

// WithSplits restricts the poller to the events of the given splits. The split IDs are 1-based.
func WithSplits[K eventsourcing.ID](splits uint32, splitIDs []uint32) Option[K] {
	return func(p *Poller[K]) {
		p.splits = splits
		p.splitIDs = splitIDs
	}
}

func WithAggregateKinds[K eventsourcing.ID](at ...eventsourcing.Kind) Option[K] {
	return func(f *Poller[K]) {
		f.aggregateKinds = at
	}
}

func WithDiscriminatorKV[K eventsourcing.ID](key string, values ...string) Option[K] {
	return func(f *Poller[K]) {
		if f.discriminator == nil {
			f.discriminator = store.DiscriminatorFilter{}
		}
		f.discriminator.Add(key, values...)
	}
}

func WithDiscriminator[K eventsourcing.ID](filter store.DiscriminatorFilter) Option[K] {
	return func(f *Poller[K]) {
		f.discriminator = filter
	}
}

func New[K eventsourcing.ID](logger *slog.Logger, repository Repository[K], options ...Option[K]) Poller[K] {
	p := Poller[K]{
		logger:          logger,
		pullInterval:    defaultPollInterval,
		maxPullInterval: defaultMaxPollInterval,
		limit:           20,
		store:           repository,
	}

	for _, o := range options {
		o(&p)
	}
	p.maxPullInterval = max(p.maxPullInterval, p.pullInterval)

	return p
}

// Feed forwards the handling to a sink.
// eg: a message queue
func (p *Poller[K]) Feed(ctx context.Context, sinker sink.Sinker[K]) error {
	p.logger.Info("Starting poller feed")
	p.pull(ctx, sinker)
	p.logger.Info("Poller feed stopped")
	return nil
}

func (p *Poller[K]) pull(ctx context.Context, sinker sink.Sinker[K]) {
	// backoff is kept apart from the wait, which can be zero after a slow but successful pull
	backoff := p.pullInterval
	interval := p.pullInterval

	for {
		var wait time.Duration
		now := time.Now()
		found, err := p.catchUp(ctx, sinker)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			backoff = min(max(backoff, minBackoff)*3, maxWait)
			wait = backoff
			// events may have piled up during the failure
			interval = p.pullInterval
			p.logger.Error("Failure retrieving events. Backing off.",
				"backoff", wait,
				log.Err(err),
			)
		} else {
			backoff = p.pullInterval
			if found {
				interval = p.pullInterval
			} else {
				interval = min(max(interval, time.Millisecond)*2, p.maxPullInterval)
			}
			wait = max(interval-time.Since(now), 0)
		}

		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}

// catchUp forwards the events until the outbox is empty. It returns false if there was nothing to forward.
func (p *Poller[K]) catchUp(ctx context.Context, sinker sink.Sinker[K]) (bool, error) {
	// a poller only handles the events for its filter, leaving the others in the outbox for the poller they belong to
	filter := store.Filter{
		AggregateKinds: p.aggregateKinds,
		Discriminator:  p.discriminator,
		Splits:         p.splits,
		SplitIDs:       p.splitIDs,
	}

	found := false
	for {
		events, err := p.store.PendingEvents(ctx, p.limit, filter)
		if err != nil {
			return found, faults.Wrap(err)
		}
		if len(events) == 0 {
			return found, nil
		}
		found = true
		for _, evt := range events {
			err = p.handle(ctx, evt, sinker)
			if err != nil {
				return found, faults.Wrap(err)
			}
		}
	}
}

func (p *Poller[K]) handle(ctx context.Context, e *eventsourcing.Event[K], sinker sink.Sinker[K]) error {
	err := sinker.Sink(ctx, e, sink.Meta{})
	if err != nil {
		return err
	}

	return p.store.AfterSink(ctx, e.ID)
}
