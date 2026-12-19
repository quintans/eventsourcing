package postgresql

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/util"
)

func (r *EsRepository[K, PK]) MigrateInPlaceCopyReplace(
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
		return faults.New("if snapshot threshold is greater than zero then aggregate factory, rehydrate function and codec must be defined.")
	}

	// a correct handler replaces every event matching the criteria, so a stream is never selected twice.
	migrated := map[K]struct{}{}

	// loops until it exhausts all streams (aggregates) with the event that we want to migrate
	for {
		// the event to migrate will be replaced by a new one and in this way the migrated aggregate will not be selected in the next loop
		events, err := r.eventsForMigration(ctx, originalAggregateKind, originalEventTypeCriteria)
		if err != nil {
			return err
		}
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

func (r *EsRepository[K, PK]) eventsForMigration(ctx context.Context, aggregateKind eventsourcing.Kind, eventTypeCriteria []eventsourcing.Kind) ([]*eventsourcing.Event[K], error) {
	if aggregateKind == "" {
		return nil, faults.New("aggregate type needs to be specified")
	}
	if len(eventTypeCriteria) == 0 {
		return nil, faults.New("event type criteria needs to be specified")
	}

	args := []any{aggregateKind}
	var subquery strings.Builder
	// get the id of the aggregate
	subquery.WriteString(fmt.Sprintf("SELECT aggregate_id FROM %s WHERE aggregate_kind = $1 AND migration = 0 AND (", r.eventsTable))
	for k, v := range eventTypeCriteria {
		if k > 0 {
			subquery.WriteString(" OR ")
		}
		args = append(args, v)
		subquery.WriteString(fmt.Sprintf("kind = $%d", len(args)))
	}
	subquery.WriteString(") ORDER BY id ASC LIMIT 1")

	// TODO should select by batches
	// get all events for the aggregate id returned by the subquery
	query := fmt.Sprintf("SELECT * FROM %s WHERE aggregate_id = (%s) AND migration = 0 ORDER BY aggregate_version ASC", r.eventsTable, subquery.String())
	events, err := r.queryEvents(ctx, nil, query, args...)

	return events, faults.Wrapf(err, "retrieving events for migration")
}

func (r *EsRepository[K, PK]) saveMigration(
	ctx context.Context,
	targetAggregateKind eventsourcing.Kind,
	last *eventsourcing.Event[K],
	migration []*eventsourcing.EventMigration,
	snapshotThreshold uint32,
	rehydrateFunc func(eventsourcing.Aggregater[K], *eventsourcing.Event[K]) error,
	codec eventsourcing.Codec[K],
	revision int,
) error {
	version := last.AggregateVersion
	gen := eventid.NewGenerator(last.CreatedAt)

	return r.WithTx(ctx, func(c context.Context, tx store.Session) error {
		// invalidate event, making sure that no other event was added in the meantime
		version++
		id := gen.NewID()
		disc := r.discriminatorMerge(ctx, store.OnPersist)
		err := r.saveEvent(c, tx, &Event{
			ID:               id,
			AggregateID:      last.AggregateID.String(),
			AggregateIDHash:  util.Int32ring(last.AggregateIDHash),
			AggregateVersion: version,
			AggregateKind:    last.AggregateKind,
			Kind:             eventsourcing.InvalidatedKind,
			CreatedAt:        time.Now(),
			Discriminator:    disc,
		})
		if err != nil {
			return err
		}

		// invalidate all active events
		qry := fmt.Sprintf("UPDATE %s SET migration = $1 WHERE aggregate_id = $2 AND migration = 0", r.eventsTable)
		_, err = tx.ExecContext(c, qry, revision, last.AggregateID.String())
		if err != nil {
			return faults.Errorf("failed to invalidate events: %w", err)
		}

		// delete snapshots
		if r.IsSnapshotEnabled() {
			qry = fmt.Sprintf("DELETE FROM %s WHERE aggregate_id = $1", r.snapshotsTable)
			_, err = tx.ExecContext(c, qry, last.AggregateID.String())
			if err != nil {
				return faults.Errorf("failed to delete stale snapshots: %w", err)
			}
		}

		var aggregate eventsourcing.Aggregater[K]
		// is over snapshot threshold?
		if r.IsSnapshotEnabled() && snapshotThreshold > 0 && len(migration) >= int(snapshotThreshold) {
			t, er := codec.Decode(nil, eventsourcing.DecoderMeta[K]{
				Kind:        targetAggregateKind,
				AggregateID: last.AggregateID,
			})
			if er != nil {
				return faults.Wrap(er)
			}
			var ok bool
			aggregate, ok = t.(eventsourcing.Aggregater[K])
			if !ok {
				return faults.Errorf("kind '%s' decoded into %T, which is not an aggregate", targetAggregateKind, t)
			}
		}

		// the new events belong to the target aggregate, otherwise the stream could not be loaded as such
		aggregateKind := util.IfZero(targetAggregateKind, last.AggregateKind)

		// insert new events
		now := time.Now()
		var lastID eventid.EventID
		for _, mig := range migration {
			version++
			lastID = gen.NewID()
			event := &Event{
				ID:               lastID,
				AggregateID:      last.AggregateID.String(),
				AggregateIDHash:  util.Int32ring(last.AggregateIDHash),
				AggregateVersion: version,
				AggregateKind:    aggregateKind,
				Kind:             mig.Kind,
				Body:             mig.Body,
				Discriminator:    disc,
				CreatedAt:        now,
				Migrated:         true,
			}
			err = r.saveEvent(c, tx, event)
			if err != nil {
				return err
			}
			if aggregate != nil {
				event.ID = lastID
				evt, err := event.toEventSourcingEvent[K, PK]()
				if err != nil {
					return err
				}
				err = rehydrateFunc(aggregate, evt)
				if err != nil {
					return err
				}
			}
		}

		if aggregate != nil {
			body, err := codec.Encode(aggregate)
			if err != nil {
				return faults.Errorf("failed to encode aggregate on migration: %w", err)
			}

			err = r.saveSnapshot(c, tx, &Snapshot{
				ID:               lastID,
				AggregateID:      last.AggregateID.String(),
				AggregateVersion: version,
				AggregateKind:    aggregate.GetKind(),
				Body:             body,
				CreatedAt:        now,
				Discriminator:    disc,
			})
			if err != nil {
				return err
			}
		}

		return nil
	})
}
