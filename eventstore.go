package eventsourcing

import (
	"context"
	goenc "encoding"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"time"

	"github.com/quintans/eventsourcing/encoding"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/faults"
)

const (
	InvalidatedKind Kind = "Invalidated"
)

var (
	ErrConcurrentModification = errors.New("concurrent modification")
	ErrUnknownAggregateID     = errors.New("unknown aggregate ID")
)

type Codec[K ID] interface {
	Encoder
	Decoder[K]
}

type Encoder interface {
	Encode(v Kinder) ([]byte, error)
}

type Decoder[K ID] interface {
	Decode(data []byte, meta DecoderMeta[K]) (Kinder, error)
}

type DecoderMeta[K ID] struct {
	Kind        Kind
	AggregateID K
}

type ID interface {
	comparable
	fmt.Stringer
}

type IDPt[T ID] interface {
	*T
	goenc.TextUnmarshaler
}

type Aggregater[K ID] interface {
	Kinder
	GetID() K
	// PendingEvents returns the events to be saved, without clearing them.
	PendingEvents() []Eventer
	// PopEvents returns the events to be saved and clears them. It is called after they are saved.
	PopEvents() []Eventer
	HandleEvent(Eventer) error
}

// Event represents the event data stored in the event store
type Event[K ID] struct {
	ID               eventid.EventID
	AggregateID      K
	AggregateIDHash  uint32
	AggregateVersion uint32
	AggregateKind    Kind
	Kind             Kind
	Body             encoding.Base64
	Discriminator    Discriminator
	Metadata         Metadata
	CreatedAt        time.Time
	Migrated         bool
}

func (e *Event[K]) IsZero() bool {
	return e.ID.IsZero()
}

type Snapshot[K ID] struct {
	ID               eventid.EventID
	AggregateID      K
	AggregateVersion uint32
	AggregateKind    Kind
	// StateVersion is the version of the state in the body. See [SnapshotVersioner].
	StateVersion  uint32
	Body          []byte
	CreatedAt     time.Time
	Discriminator Discriminator
}

type EsRepository[K ID] interface {
	SaveEvent(ctx context.Context, eRec *EventRecord[K]) (id eventid.EventID, version uint32, err error)
	// HasIdempotencyKey reports whether an event of the aggregate, even if replaced by a migration, was saved with the key.
	HasIdempotencyKey(ctx context.Context, aggregateID K, key string) (bool, error)
	GetSnapshot(ctx context.Context, aggregateID K) (Snapshot[K], error)
	IsSnapshotEnabled() bool
	SaveSnapshot(ctx context.Context, snapshot *Snapshot[K]) error
	GetAggregateEvents(ctx context.Context, aggregateID K, snapVersion int) ([]*Event[K], error)
	// Forget replaces the body of the events and snapshots with what the function returns.
	// If it returns ErrDiscardSnapshot, the snapshot is deleted.
	Forget(ctx context.Context, request ForgetRequest[K], forget func(kind Kind, body []byte) ([]byte, error)) error
	MigrateInPlaceCopyReplace(
		ctx context.Context,
		revision int,
		snapshotThreshold uint32,
		rehydrateFunc func(Aggregater[K], *Event[K]) error, // called only if snapshot threshold is reached
		codec Codec[K],
		handler MigrationHandler[K],
		targetAggregateKind Kind,
		aggregateKind Kind,
		eventTypeCriteria ...Kind,
	) error
}

// Event is the event data stored in the database
type EventMigration struct {
	Kind Kind
	Body []byte
	// Discriminator is saved in the new event. To keep the one of the event being replaced, copy it.
	// If it is nil, the one of the context or of the repository is used.
	Discriminator Discriminator
	// Metadata is saved in the new event. To keep the one of the event being replaced, copy it.
	Metadata Metadata
}

func DefaultEventMigration[K ID](e *Event[K]) *EventMigration {
	return &EventMigration{
		Kind:          e.Kind,
		Body:          e.Body,
		Discriminator: e.Discriminator,
		Metadata:      e.Metadata,
	}
}

var KindNoOpEvent = Kind("NoOp")

// NoOpEvent is used as marker for consistent projection migration
// making sure that no other event was added while recreating the state of an aggregate
type NoOpEvent struct{}

func (e NoOpEvent) GetKind() Kind {
	return KindNoOpEvent
}

// MigrationHandler receives the list of events for a stream and transforms the list of events.
// if the returned list is nil, it means no changes where made
type MigrationHandler[K ID] func(events []*Event[K]) ([]*EventMigration, error)

type EventRecord[K ID] struct {
	AggregateID   K
	Version       uint32
	AggregateKind Kind
	CreatedAt     time.Time
	// IdempotencyKey, if not empty, is saved in the first event. If the aggregate already has it,
	// nothing is saved and the error is ErrConcurrentModification.
	IdempotencyKey string
	// Metadata, if not empty, is saved in all the events.
	Metadata Metadata
	Details  []EventRecordDetail
}

type EventRecordDetail struct {
	ID   eventid.EventID
	Kind Kind
	Body []byte
}

type Discriminator map[string]string

type discriminatorKey struct{}

func DiscriminatorFromCtx(ctx context.Context) Discriminator {
	disc, ok := ctx.Value(discriminatorKey{}).(Discriminator)
	if !ok {
		return Discriminator{}
	}
	return disc
}

func SetCtxDiscriminator(ctx context.Context, disc Discriminator) context.Context {
	return context.WithValue(ctx, discriminatorKey{}, maps.Clone(disc))
}

func MergeCtxDiscriminator(ctx context.Context, disc Discriminator) context.Context {
	// clone so that the map held by the parent context is never mutated
	m := maps.Clone(DiscriminatorFromCtx(ctx))

	maps.Copy(m, disc)

	return context.WithValue(ctx, discriminatorKey{}, m)
}

type EventStorer[T Aggregater[K], K ID] interface {
	Create(ctx context.Context, aggregate T) error
	Retrieve(ctx context.Context, aggregateID K) (T, error)
	Update(ctx context.Context, aggregateID K, do func(T) (T, error), options ...UpdateOption) error
	// Forget erases the values of the specified fields
	Forget(ctx context.Context, request ForgetRequest[K], forget func(Kinder) (Kinder, error)) error
}

type EsOptions struct {
	snapshotThreshold    uint32
	snapshotErrorHandler func(context.Context, error)
}

type EsOption func(*EsOptions)

func EsSnapshotThreshold(threshold uint32) EsOption {
	return func(opts *EsOptions) {
		opts.snapshotThreshold = threshold
	}
}

// EsSnapshotErrorHandler sets the function that receives the errors of loading and saving snapshots.
// By default they are logged with the default slog logger.
//
// They are not returned to the caller. If a snapshot cannot be loaded, the aggregate is loaded from its events.
// If it cannot be saved, the events are already saved, and the next change tries again.
// The handler is called synchronously and must support concurrent calls.
func EsSnapshotErrorHandler(handler func(ctx context.Context, err error)) EsOption {
	return func(opts *EsOptions) {
		if handler != nil {
			opts.snapshotErrorHandler = handler
		}
	}
}

func logSnapshotError(ctx context.Context, err error) {
	slog.WarnContext(ctx, "Snapshot failure", "error", err)
}

// EventStore represents the event store
type EventStore[T Aggregater[K], K ID, PK IDPt[K]] struct {
	store                EsRepository[K]
	snapshotThreshold    uint32
	snapshotErrorHandler func(context.Context, error)
	codec                Codec[K]
}

// NewEventStore creates a new instance of ESPostgreSQL
func NewEventStore[T Aggregater[K], K ID, PK IDPt[K]](repo EsRepository[K], codec Codec[K], options ...EsOption) (EventStore[T, K, PK], error) {
	es := EventStore[T, K, PK]{
		store: repo,
		codec: codec,
	}

	opt := &EsOptions{
		snapshotThreshold:    0,
		snapshotErrorHandler: logSnapshotError,
	}
	for _, f := range options {
		f(opt)
	}

	if opt.snapshotThreshold != 0 && !repo.IsSnapshotEnabled() {
		return EventStore[T, K, PK]{}, faults.Errorf("snapshots are not enabled in the repository")
	}

	es.snapshotThreshold = opt.snapshotThreshold
	es.snapshotErrorHandler = opt.snapshotErrorHandler

	return es, nil
}

// Update loads the aggregate from the event store and handles it to the handler function, saving the returning Aggregater in the event store.
// If no aggregate is found for the provided ID the error ErrUnknownAggregateID is returned.
// If the handler function returns nil for the Aggregater or an error, the save action is ignored.
// Use [WithIdempotencyKey] to make sure that a change that can be repeated is applied only once.
func (es EventStore[T, K, PK]) Update(ctx context.Context, aggregateID K, do func(T) (T, error), options ...UpdateOption) error {
	var opts updateOptions
	for _, f := range options {
		f(&opts)
	}
	if err := opts.validate(); err != nil {
		return err
	}

	a, version, updatedAt, eventsCounter, err := es.retrieve(ctx, aggregateID)
	if err != nil {
		return err
	}

	if opts.idempotent {
		// If the key is saved by someone else after this, the version changes and the save fails.
		done, err := es.store.HasIdempotencyKey(ctx, aggregateID, opts.idempotencyKey)
		if err != nil {
			return faults.Errorf("checking idempotency key of aggregate '%s': %w", aggregateID, err)
		}
		if done {
			return nil
		}
	}

	a, err = do(a)
	if err != nil {
		return err
	}

	return es.save(ctx, a, version, updatedAt, eventsCounter, opts.idempotencyKey)
}

func (es EventStore[T, K, PK]) Retrieve(ctx context.Context, aggregateID K) (T, error) {
	agg, _, _, _, err := es.retrieve(ctx, aggregateID)
	return agg, err
}

func (es EventStore[T, K, PK]) retrieve(ctx context.Context, aggregateID K) (T, uint32, time.Time, uint32, error) {
	var zero T
	aggregate, snap, ok, err := es.restoreSnapshot(ctx, aggregateID)
	if ctx.Err() != nil {
		return zero, 0, time.Time{}, 0, ctx.Err()
	}
	if err != nil {
		// A snapshot is only an optimization. All the state is in the events.
		es.snapshotErrorHandler(ctx, faults.Errorf("loading snapshot of aggregate '%s': %w", aggregateID, err))
	}

	var aggregateVersion uint32
	// The time in the ID of the last event, which can be later than its CreatedAt. The next IDs must come after it.
	var updatedAt time.Time
	afterVersion := -1
	if ok {
		aggregateVersion = snap.AggregateVersion
		updatedAt = snap.ID.Time()
		afterVersion = int(snap.AggregateVersion)
	}

	events, err := es.store.GetAggregateEvents(ctx, aggregateID, afterVersion)
	if err != nil {
		return zero, 0, time.Time{}, 0, err
	}

	var eventsCounter uint32
	for _, event := range events {
		// if the aggregate was not instantiated because the snap was not found
		if aggregateVersion == 0 {
			aggregate, err = es.RehydrateAggregate(event.AggregateKind, aggregateID, nil)
			if err != nil {
				return zero, 0, time.Time{}, 0, err
			}
		}
		// marker events carry no state, but they still advance the stream version
		if event.Kind != KindNoOpEvent {
			if err := es.ApplyChangeFromHistory(aggregate, event); err != nil {
				return zero, 0, time.Time{}, 0, err
			}
		}
		aggregateVersion = event.AggregateVersion
		updatedAt = event.ID.Time()
		eventsCounter++
	}

	if aggregateVersion == 0 {
		return zero, 0, time.Time{}, 0, ErrUnknownAggregateID
	}

	return aggregate, aggregateVersion, updatedAt, eventsCounter, nil
}

// restoreSnapshot returns the aggregate as it was in its last snapshot.
// It returns false if there is no snapshot or if it was saved with another version of the state.
func (es EventStore[T, K, PK]) restoreSnapshot(ctx context.Context, aggregateID K) (T, Snapshot[K], bool, error) {
	var zero T
	snap, err := es.store.GetSnapshot(ctx, aggregateID)
	if err != nil {
		return zero, snap, false, err
	}
	if len(snap.Body) == 0 {
		return zero, snap, false, nil
	}

	// without a body it is a new aggregate, of the type that was saved
	blank, err := es.codec.Decode(nil, DecoderMeta[K]{
		Kind:        snap.AggregateKind,
		AggregateID: aggregateID,
	})
	if err != nil {
		return zero, snap, false, faults.Errorf("creating aggregate of kind '%s': %w", snap.AggregateKind, err)
	}
	if SnapshotVersionOf(blank) != snap.StateVersion {
		return zero, snap, false, nil
	}

	aggregate, err := es.RehydrateAggregate(snap.AggregateKind, aggregateID, snap.Body)
	if err != nil {
		return zero, snap, false, err
	}
	return aggregate, snap, true, nil
}

func (es EventStore[T, K, PK]) ApplyChangeFromHistory(agg Aggregater[K], e *Event[K]) error {
	evt, err := es.RehydrateEvent(e.Kind, e.Body)
	if err != nil {
		return err
	}
	return agg.HandleEvent(evt)
}

func (es EventStore[T, K, PK]) RehydrateAggregate(aggregateKind Kind, id K, body []byte) (T, error) {
	a, err := es.codec.Decode(body, DecoderMeta[K]{
		Kind:        aggregateKind,
		AggregateID: id,
	})
	if err != nil {
		var zero T
		return zero, faults.Errorf("decoding kind '%s' into %T: %w", aggregateKind, a, err)
	}
	t, ok := a.(T)
	if !ok {
		var zero T
		return zero, faults.Errorf("kind '%s' decoded into %T, which is not a %T", aggregateKind, a, zero)
	}
	return t, nil
}

func (es EventStore[T, K, PK]) RehydrateEvent(kind Kind, body []byte) (Kinder, error) {
	e, err := es.codec.Decode(body, DecoderMeta[K]{
		Kind: kind,
	})
	if err != nil {
		return nil, faults.Errorf("decoding kind '%s' into %T: %w", kind, e, err)
	}

	return e, nil
}

// Create saves the events of the aggregater into the event store.
// If it fails, the aggregate keeps its events and Create can be called again with it.
func (es EventStore[T, K, PK]) Create(ctx context.Context, aggregate T) (err error) {
	return es.save(ctx, aggregate, 0, time.Now(), 0, "")
}

func (es EventStore[T, K, PK]) save(
	ctx context.Context,
	aggregate T,
	version uint32,
	updatedAt time.Time,
	eventsCounter uint32,
	idempotencyKey string,
) (err error) {
	events := aggregate.PendingEvents()
	eventsLen := len(events)
	if eventsLen == 0 {
		return nil
	}

	gen := eventid.NewGenerator(updatedAt)
	tName := aggregate.GetKind()
	details := make([]EventRecordDetail, eventsLen)
	for i := range eventsLen {
		e := events[i]
		body, er := es.codec.Encode(e)
		if er != nil {
			return er
		}
		details[i] = EventRecordDetail{
			ID:   gen.NewID(),
			Kind: e.GetKind(),
			Body: body,
		}
	}

	now := time.Now()
	rec := &EventRecord[K]{
		AggregateID:    aggregate.GetID(),
		Version:        version,
		AggregateKind:  tName,
		CreatedAt:      now,
		IdempotencyKey: idempotencyKey,
		Metadata:       MetadataFromCtx(ctx),
		Details:        details,
	}

	id, lastVersion, err := es.store.SaveEvent(ctx, rec)
	if err != nil {
		return err
	}
	// only now, so that a failed save can be retried with the same aggregate
	aggregate.PopEvents()

	if es.store.IsSnapshotEnabled() && es.snapshotThreshold > 0 && (eventsCounter+uint32(eventsLen)) >= es.snapshotThreshold {
		err := es.saveSnapshot(ctx, aggregate, id, lastVersion, now)
		if err != nil {
			// The events are saved. Returning the error would make the caller repeat the change.
			es.snapshotErrorHandler(ctx, faults.Errorf("saving snapshot of aggregate '%s': %w", aggregate.GetID(), err))
		}
	}

	return nil
}

func (es EventStore[T, K, PK]) saveSnapshot(ctx context.Context, aggregate T, id eventid.EventID, version uint32, createdAt time.Time) error {
	body, err := es.codec.Encode(aggregate)
	if err != nil {
		return faults.Errorf("encoding snapshot: %w", err)
	}

	return es.store.SaveSnapshot(ctx, &Snapshot[K]{
		ID:               id,
		AggregateID:      aggregate.GetID(),
		AggregateVersion: version,
		AggregateKind:    aggregate.GetKind(),
		StateVersion:     SnapshotVersionOf(aggregate),
		Body:             body,
		CreatedAt:        createdAt,
	})
}

type ForgetRequest[K ID] struct {
	AggregateID K
	EventKind   Kind
}

func (es EventStore[T, K, PK]) Forget(ctx context.Context, request ForgetRequest[K], forget func(Kinder) (Kinder, error)) error {
	fun := func(kind Kind, body []byte) ([]byte, error) {
		k, err := es.codec.Decode(body, DecoderMeta[K]{
			Kind:        kind,
			AggregateID: request.AggregateID,
		})
		if err != nil {
			if kind != request.EventKind {
				// a snapshot of an older version of the aggregate
				return nil, faults.Errorf("decoding snapshot of kind '%s': %w", kind, errors.Join(ErrDiscardSnapshot, err))
			}
			return nil, err
		}
		k, err = forget(k)
		if err != nil {
			return nil, err
		}
		body, err = es.codec.Encode(k)
		if err != nil {
			return nil, err
		}

		return body, nil
	}

	return es.store.Forget(ctx, request, fun)
}

func (es EventStore[T, K, PK]) MigrateInPlaceCopyReplace(
	ctx context.Context,
	revision int,
	snapshotThreshold uint32,
	handler MigrationHandler[K],
	targetAggregateKind Kind,
	originalAggregateKind Kind,
	originalEventTypeCriteria []Kind,
) error {
	return es.store.MigrateInPlaceCopyReplace(
		ctx,
		revision,
		snapshotThreshold,
		es.ApplyChangeFromHistory,
		es.codec,
		handler,
		targetAggregateKind,
		originalAggregateKind,
		originalEventTypeCriteria...,
	)
}
