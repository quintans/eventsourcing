package memory

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/util"
)

func (r *EsRepository[K]) MigrateInPlaceCopyReplace(
	ctx context.Context,
	revision int,
	snapshotThreshold uint32,
	rehydrateFunc func(eventsourcing.Aggregater[K], *eventsourcing.Event[K]) error, // called only if snapshot threshold is reached
	codec eventsourcing.Codec[K],
	handler eventsourcing.MigrationHandler[K],
	targetAggregateKind eventsourcing.Kind,
	originalAggregateKind eventsourcing.Kind,
	originalEventTypeCriteria ...eventsourcing.Kind,
) error {
	if revision < 1 {
		return faults.New("revision must be greater than zero")
	}
	if snapshotThreshold > 0 && (rehydrateFunc == nil || codec == nil) {
		return faults.New("if snapshot threshold is greater than zero then the rehydrate function and codec must be defined")
	}
	if originalAggregateKind == "" {
		return faults.New("aggregate type needs to be specified")
	}
	if len(originalEventTypeCriteria) == 0 {
		return faults.New("event type criteria needs to be specified")
	}

	// a correct handler replaces every event matching the criteria, so a stream is never selected twice.
	migrated := map[K]struct{}{}

	for {
		if err := ctx.Err(); err != nil {
			return faults.Wrap(err)
		}
		events := r.eventsForMigration(originalAggregateKind, originalEventTypeCriteria)
		// no more streams
		if len(events) == 0 {
			return nil
		}

		last := events[len(events)-1]
		if _, ok := migrated[last.AggregateID]; ok {
			return faults.Errorf(
				"aggregate '%s' was already migrated but still has events matching the criteria: the migration handler must not return events of the kinds being migrated",
				last.AggregateID,
			)
		}

		migration, err := handler(events)
		if err != nil {
			return err
		}

		err = r.saveMigration(ctx, targetAggregateKind, last, migration, snapshotThreshold, rehydrateFunc, codec, revision)
		if errors.Is(err, eventsourcing.ErrConcurrentModification) {
			// the stream changed in the meantime, so we try it again with the fresh events
			continue
		}
		if err != nil {
			return err
		}
		migrated[last.AggregateID] = struct{}{}
	}
}

// eventsForMigration returns the active events of the aggregate that has the oldest event to be migrated.
func (r *EsRepository[K]) eventsForMigration(aggregateKind eventsourcing.Kind, eventKinds []eventsourcing.Kind) []*eventsourcing.Event[K] {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var first *record[K]
	for _, stream := range r.streams {
		for _, rec := range stream {
			if rec.migration == 0 && rec.event.AggregateKind == aggregateKind && slices.Contains(eventKinds, rec.event.Kind) &&
				(first == nil || rec.event.ID.Compare(first.event.ID) < 0) {
				first = rec
			}
		}
	}
	if first == nil {
		return nil
	}

	var events []*eventsourcing.Event[K]
	for _, rec := range r.streams[first.event.AggregateID] {
		if rec.migration == 0 {
			e := cloneEvent(rec.event)
			events = append(events, &e)
		}
	}
	return events
}

func (r *EsRepository[K]) saveMigration(
	ctx context.Context,
	targetAggregateKind eventsourcing.Kind,
	last *eventsourcing.Event[K],
	migration []*eventsourcing.EventMigration,
	snapshotThreshold uint32,
	rehydrateFunc func(eventsourcing.Aggregater[K], *eventsourcing.Event[K]) error,
	codec eventsourcing.Codec[K],
	revision int,
) error {
	// the ID can be later than CreatedAt
	gen := eventid.NewGenerator(last.ID.Time())
	fallback := r.discriminatorMerge(ctx, store.OnPersist)
	now := time.Now()
	version := last.AggregateVersion

	add := func(e eventsourcing.Event[K], migration int) *record[K] {
		version++
		e.ID = gen.NewID()
		e.AggregateID = last.AggregateID
		e.AggregateIDHash = last.AggregateIDHash
		e.AggregateVersion = version
		e.CreatedAt = now
		return &record[K]{event: cloneEvent(e), migration: migration}
	}

	// marks the end of the replaced events, and is replaced with them
	added := []*record[K]{add(eventsourcing.Event[K]{
		AggregateKind: last.AggregateKind,
		Kind:          eventsourcing.InvalidatedKind,
		Discriminator: last.Discriminator,
	}, revision)}
	// the new events belong to the target aggregate, otherwise the stream could not be loaded as such
	aggregateKind := util.IfZero(targetAggregateKind, last.AggregateKind)
	for _, mig := range migration {
		added = append(added, add(eventsourcing.Event[K]{
			AggregateKind: aggregateKind,
			Kind:          mig.Kind,
			Body:          mig.Body,
			Discriminator: store.MigrationDiscriminator(mig, fallback, r.cfg.allowedKeys),
			Metadata:      mig.Metadata,
			Migrated:      true,
		}, 0))
	}

	var snapshot *eventsourcing.Snapshot[K]
	if r.IsSnapshotEnabled() && snapshotThreshold > 0 && len(migration) >= int(snapshotThreshold) {
		var err error
		snapshot, err = migrationSnapshot(targetAggregateKind, added[1:], rehydrateFunc, codec)
		if err != nil {
			return err
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	stream := r.streams[last.AggregateID]
	if lastVersion(stream) != last.AggregateVersion {
		return faults.Wrap(eventsourcing.ErrConcurrentModification)
	}
	for _, rec := range stream {
		if rec.migration == 0 {
			rec.migration = revision
		}
	}
	r.streams[last.AggregateID] = append(stream, added...)
	delete(r.snapshots, last.AggregateID)
	if snapshot != nil {
		r.snapshots[last.AggregateID] = []*eventsourcing.Snapshot[K]{snapshot}
	}

	return nil
}

// migrationSnapshot creates the snapshot of the aggregate with the new events.
func migrationSnapshot[K eventsourcing.ID](
	kind eventsourcing.Kind,
	records []*record[K],
	rehydrateFunc func(eventsourcing.Aggregater[K], *eventsourcing.Event[K]) error,
	codec eventsourcing.Codec[K],
) (*eventsourcing.Snapshot[K], error) {
	last := records[len(records)-1].event

	t, err := codec.Decode(nil, eventsourcing.DecoderMeta[K]{Kind: kind, AggregateID: last.AggregateID})
	if err != nil {
		return nil, faults.Wrap(err)
	}
	aggregate, ok := t.(eventsourcing.Aggregater[K])
	if !ok {
		return nil, faults.Errorf("kind '%s' decoded into %T, which is not an aggregate", kind, t)
	}
	for _, rec := range records {
		e := cloneEvent(rec.event)
		if err := rehydrateFunc(aggregate, &e); err != nil {
			return nil, err
		}
	}
	body, err := codec.Encode(aggregate)
	if err != nil {
		return nil, faults.Errorf("failed to encode aggregate on migration: %w", err)
	}

	return &eventsourcing.Snapshot[K]{
		ID:               last.ID,
		AggregateID:      last.AggregateID,
		AggregateVersion: last.AggregateVersion,
		AggregateKind:    aggregate.GetKind(),
		StateVersion:     eventsourcing.SnapshotVersionOf(aggregate),
		Body:             body,
		CreatedAt:        last.CreatedAt,
		Discriminator:    last.Discriminator,
	}, nil
}
