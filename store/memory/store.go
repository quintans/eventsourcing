// Package memory has an event store repository that keeps everything in memory, for tests and examples.
//
// It behaves like the ones for the databases, with the same optimistic locking, snapshots, idempotency keys,
// discriminators, metadata and migrations. There are no transactions, and nothing is kept when the program ends.
package memory

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/oklog/ulid/v2"
	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/projection"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/util"
)

type config struct {
	snapshots         bool
	discriminator     eventsourcing.Discriminator
	discriminatorHook func(*store.DiscriminatorHookContext) eventsourcing.Discriminator
	allowedKeys       map[string]struct{}
}

type Option func(*config)

// WithSnapshots enables the snapshots. They also need a threshold in the event store.
// See [eventsourcing.EsSnapshotThreshold].
func WithSnapshots() Option {
	return func(c *config) {
		c.snapshots = true
	}
}

// WithDiscriminatorKeys declares the discriminator keys. As in a database, the other keys are not saved.
func WithDiscriminatorKeys(keys ...string) Option {
	return func(c *config) {
		for _, k := range keys {
			c.allowedKeys[k] = struct{}{}
		}
	}
}

// WithDiscriminator defines the discriminator to be saved on every event. The keys are converted to lower case.
// Only the keys that are declared, with WithDiscriminatorKeys, are used.
func WithDiscriminator(disc eventsourcing.Discriminator) Option {
	return func(c *config) {
		c.discriminator = eventsourcing.Discriminator{}
		for k, v := range disc {
			c.discriminator[strings.ToLower(k)] = v
		}
	}
}

// WithDiscriminatorHook defines the hook that returns the discriminator.
// It overrides the discriminator defined at the repository level.
func WithDiscriminatorHook(hook func(*store.DiscriminatorHookContext) eventsourcing.Discriminator) Option {
	return func(c *config) {
		c.discriminatorHook = hook
	}
}

var (
	_ eventsourcing.EsRepository[ulid.ULID]  = (*EsRepository[ulid.ULID])(nil)
	_ projection.EventsRepository[ulid.ULID] = (*EsRepository[ulid.ULID])(nil)
)

// record is a saved event.
type record[K eventsourcing.ID] struct {
	event          eventsourcing.Event[K]
	migration      int
	idempotencyKey string
}

// EsRepository is an event store repository in memory. It is safe for concurrent use.
//
// The events and snapshots are copied when they are saved and when they are returned,
// so changing the ones outside does not change the ones in the repository.
type EsRepository[K eventsourcing.ID] struct {
	cfg config

	// It is never locked while calling the functions received from the outside, since they can use the repository.
	mu sync.RWMutex
	// streams has the events of each aggregate, ordered by version
	streams   map[K][]*record[K]
	snapshots map[K][]*eventsourcing.Snapshot[K]
}

// NewStore creates an empty repository.
func NewStore[K eventsourcing.ID](options ...Option) *EsRepository[K] {
	cfg := config{allowedKeys: map[string]struct{}{}}
	for _, o := range options {
		o(&cfg)
	}

	return &EsRepository[K]{
		cfg:       cfg,
		streams:   map[K][]*record[K]{},
		snapshots: map[K][]*eventsourcing.Snapshot[K]{},
	}
}

func (r *EsRepository[K]) IsSnapshotEnabled() bool {
	return r.cfg.snapshots
}

func (r *EsRepository[K]) discriminatorMerge(ctx context.Context, kind store.DiscriminatorHookKind) eventsourcing.Discriminator {
	return store.DiscriminatorMerge(ctx, r.cfg.allowedKeys, r.cfg.discriminator, r.cfg.discriminatorHook, kind)
}

func (r *EsRepository[K]) SaveEvent(ctx context.Context, eRec *eventsourcing.EventRecord[K]) (eventid.EventID, uint32, error) {
	if err := ctx.Err(); err != nil {
		return eventid.Zero, 0, faults.Wrap(err)
	}
	disc := r.discriminatorMerge(ctx, store.OnPersist)

	r.mu.Lock()
	defer r.mu.Unlock()

	stream := r.streams[eRec.AggregateID]
	if lastVersion(stream) > eRec.Version || eRec.IdempotencyKey != "" && hasKey(stream, eRec.IdempotencyKey) {
		return eventid.Zero, 0, faults.Wrap(eventsourcing.ErrConcurrentModification)
	}

	version := eRec.Version
	var id eventid.EventID
	for i, d := range eRec.Details {
		version++
		id = d.ID
		rec := &record[K]{
			event: cloneEvent(eventsourcing.Event[K]{
				ID:               id,
				AggregateID:      eRec.AggregateID,
				AggregateIDHash:  hash(eRec.AggregateID),
				AggregateVersion: version,
				AggregateKind:    eRec.AggregateKind,
				Kind:             d.Kind,
				Body:             d.Body,
				Discriminator:    disc,
				Metadata:         eRec.Metadata,
				CreatedAt:        eRec.CreatedAt,
			}),
		}
		if i == 0 {
			rec.idempotencyKey = eRec.IdempotencyKey
		}
		stream = append(stream, rec)
	}
	r.streams[eRec.AggregateID] = stream

	return id, version, nil
}

func (r *EsRepository[K]) HasIdempotencyKey(ctx context.Context, aggregateID K, key string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, faults.Wrap(err)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()

	return key != "" && hasKey(r.streams[aggregateID], key), nil
}

func (r *EsRepository[K]) GetSnapshot(ctx context.Context, aggregateID K) (eventsourcing.Snapshot[K], error) {
	if err := ctx.Err(); err != nil {
		return eventsourcing.Snapshot[K]{}, faults.Wrap(err)
	}
	disc := r.discriminatorMerge(ctx, store.OnRetrieve)

	r.mu.RLock()
	defer r.mu.RUnlock()

	var last *eventsourcing.Snapshot[K]
	for _, s := range r.snapshots[aggregateID] {
		if contains(s.Discriminator, disc) && (last == nil || s.ID.Compare(last.ID) > 0) {
			last = s
		}
	}
	if last == nil {
		return eventsourcing.Snapshot[K]{}, nil
	}
	return cloneSnapshot(*last), nil
}

func (r *EsRepository[K]) SaveSnapshot(ctx context.Context, snapshot *eventsourcing.Snapshot[K]) error {
	if err := ctx.Err(); err != nil {
		return faults.Wrap(err)
	}
	if !r.IsSnapshotEnabled() {
		return faults.New("snapshots are not enabled")
	}
	s := cloneSnapshot(*snapshot)
	s.Discriminator = r.discriminatorMerge(ctx, store.OnPersist)

	r.mu.Lock()
	defer r.mu.Unlock()
	r.snapshots[s.AggregateID] = append(r.snapshots[s.AggregateID], &s)

	return nil
}

func (r *EsRepository[K]) GetAggregateEvents(ctx context.Context, aggregateID K, snapVersion int) ([]*eventsourcing.Event[K], error) {
	if err := ctx.Err(); err != nil {
		return nil, faults.Wrap(err)
	}
	disc := r.discriminatorMerge(ctx, store.OnRetrieve)

	r.mu.RLock()
	defer r.mu.RUnlock()

	events := []*eventsourcing.Event[K]{}
	for _, rec := range r.streams[aggregateID] {
		if rec.migration == 0 && int(rec.event.AggregateVersion) > snapVersion && contains(rec.event.Discriminator, disc) {
			e := cloneEvent(rec.event)
			events = append(events, &e)
		}
	}
	return events, nil
}

// GetEvents returns the events after an ID, up to and including another, ordered by ID. With a batchSize of 0 there is no limit.
func (r *EsRepository[K]) GetEvents(ctx context.Context, after, until eventid.EventID, batchSize int, filter store.Filter) ([]*eventsourcing.Event[K], error) {
	if err := ctx.Err(); err != nil {
		return nil, faults.Wrap(err)
	}
	for _, kv := range filter.Discriminator {
		// a database does not have a column for it
		if _, ok := r.cfg.allowedKeys[kv.Key]; !ok {
			return nil, faults.Errorf("the discriminator key '%s' was not declared", kv.Key)
		}
	}
	disc := r.discriminatorMerge(ctx, store.OnRetrieve)

	r.mu.RLock()
	defer r.mu.RUnlock()

	var found []*record[K]
	for _, stream := range r.streams {
		for _, rec := range stream {
			if rec.migration == 0 && rec.event.ID.Compare(after) > 0 && rec.event.ID.Compare(until) <= 0 && accepts(&rec.event, disc, filter) {
				found = append(found, rec)
			}
		}
	}
	slices.SortFunc(found, func(a, b *record[K]) int { return a.event.ID.Compare(b.event.ID) })
	if batchSize > 0 && len(found) > batchSize {
		found = found[:batchSize]
	}

	var events []*eventsourcing.Event[K]
	for _, rec := range found {
		e := cloneEvent(rec.event)
		events = append(events, &e)
	}
	return events, nil
}

func (r *EsRepository[K]) Forget(ctx context.Context, request eventsourcing.ForgetRequest[K], forget func(kind eventsourcing.Kind, body []byte) ([]byte, error)) error {
	if err := ctx.Err(); err != nil {
		return faults.Wrap(err)
	}

	r.mu.RLock()
	// even the ones replaced by a migration
	var records []*record[K]
	for _, rec := range r.streams[request.AggregateID] {
		if rec.event.Kind == request.EventKind {
			records = append(records, rec)
		}
	}
	snapshots := slices.Clone(r.snapshots[request.AggregateID])
	r.mu.RUnlock()

	for _, rec := range records {
		// only the body can change
		r.mu.RLock()
		body := slices.Clone(rec.event.Body)
		r.mu.RUnlock()

		body, err := forget(rec.event.Kind, body)
		if err != nil {
			return err
		}

		r.mu.Lock()
		rec.event.Body = slices.Clone(body)
		r.mu.Unlock()
	}

	for _, s := range snapshots {
		r.mu.RLock()
		body := slices.Clone(s.Body)
		r.mu.RUnlock()

		body, err := forget(s.AggregateKind, body)
		discard := errors.Is(err, eventsourcing.ErrDiscardSnapshot)
		if err != nil && !discard {
			return err
		}

		r.mu.Lock()
		if discard {
			r.snapshots[request.AggregateID] = slices.DeleteFunc(r.snapshots[request.AggregateID], func(o *eventsourcing.Snapshot[K]) bool { return o == s })
		} else {
			s.Body = slices.Clone(body)
		}
		r.mu.Unlock()
	}

	return nil
}

// accepts reports whether the event is selected by the discriminator and by the filter.
func accepts[K eventsourcing.ID](e *eventsourcing.Event[K], disc eventsourcing.Discriminator, filter store.Filter) bool {
	if len(filter.AggregateKinds) > 0 && !slices.Contains(filter.AggregateKinds, e.AggregateKind) {
		return false
	}
	if !filter.AcceptsSplit(e.AggregateIDHash) || !contains(e.Discriminator, disc) {
		return false
	}
	for _, kv := range filter.Discriminator {
		// ignore if already set by the discriminator
		if _, ok := disc[kv.Key]; ok {
			continue
		}
		v, ok := e.Discriminator[kv.Key]
		if !ok || !slices.Contains(kv.Values, v) {
			return false
		}
	}
	return true
}

// contains reports whether the discriminator has all the wanted values.
func contains(disc, want eventsourcing.Discriminator) bool {
	for k, v := range want {
		if got, ok := disc[k]; !ok || got != v {
			return false
		}
	}
	return true
}

func hasKey[K eventsourcing.ID](stream []*record[K], key string) bool {
	return slices.ContainsFunc(stream, func(r *record[K]) bool { return r.idempotencyKey == key })
}

func lastVersion[K eventsourcing.ID](stream []*record[K]) uint32 {
	if len(stream) == 0 {
		return 0
	}
	return stream[len(stream)-1].event.AggregateVersion
}

func hash[K eventsourcing.ID](id K) uint32 {
	return uint32(util.HashToInt(id.String()))
}

func cloneEvent[K eventsourcing.ID](e eventsourcing.Event[K]) eventsourcing.Event[K] {
	e.Body = slices.Clone(e.Body)
	e.Discriminator = maps.Clone(e.Discriminator)
	e.Metadata = maps.Clone(e.Metadata)
	if len(e.Metadata) == 0 {
		e.Metadata = nil
	}
	return e
}

func cloneSnapshot[K eventsourcing.ID](s eventsourcing.Snapshot[K]) eventsourcing.Snapshot[K] {
	s.Body = slices.Clone(s.Body)
	s.Discriminator = maps.Clone(s.Discriminator)
	return s
}
