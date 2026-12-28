package sqlstore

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

func (r *Repository[K, PK]) MigrateInPlaceCopyReplace(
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

	if err := r.CheckDiscriminatorColumns(ctx); err != nil {
		return err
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

// CheckDiscriminatorColumns fails if the events table has discriminators that were not declared in this repository.
// They are not read, so the new events would lose them.
func (r *Repository[K, PK]) CheckDiscriminatorColumns(ctx context.Context) error {
	rows, err := r.Session(ctx).QueryxContext(ctx, fmt.Sprintf("SELECT * FROM %s WHERE 1 = 0", r.cfg.EventsTable))
	if err != nil {
		return faults.Errorf("querying the columns of the events table: %w", err)
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return faults.Wrap(err)
	}
	for _, c := range columns {
		key, ok := strings.CutPrefix(c, store.DiscriminatorColumnPrefix)
		if !ok {
			continue
		}
		if _, ok := r.cfg.AllowedKeys[key]; !ok {
			return faults.Errorf("the discriminator key '%s' must be declared, otherwise the migration would lose its values", key)
		}
	}
	return nil
}

func (r *Repository[K, PK]) eventsForMigration(ctx context.Context, aggregateKind eventsourcing.Kind, eventTypeCriteria []eventsourcing.Kind) ([]*eventsourcing.Event[K], error) {
	if aggregateKind == "" {
		return nil, faults.New("aggregate type needs to be specified")
	}
	if len(eventTypeCriteria) == 0 {
		return nil, faults.New("event type criteria needs to be specified")
	}

	args := []any{aggregateKind}
	for _, v := range eventTypeCriteria {
		args = append(args, v)
	}
	// get the id of the aggregate
	subquery := fmt.Sprintf(
		"SELECT aggregate_id FROM %s WHERE aggregate_kind = ? AND migration = 0 AND (%s) ORDER BY id ASC LIMIT 1",
		r.cfg.EventsTable,
		orConditions("kind = ?", len(eventTypeCriteria)),
	)

	// TODO should select by batches
	// get all events for the aggregate id returned by the subquery
	query := fmt.Sprintf("SELECT * FROM %s WHERE aggregate_id = (%s) AND migration = 0 ORDER BY aggregate_version ASC", r.cfg.EventsTable, subquery)
	events, err := r.queryEvents(ctx, query, args...)

	return events, faults.Wrapf(err, "retrieving events for migration")
}

func (r *Repository[K, PK]) saveMigration(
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
	// the ID can be later than CreatedAt
	gen := eventid.NewGenerator(last.ID.Time())
	aggID := last.AggregateID.String()
	aggIDHash := util.Int32ring(last.AggregateIDHash)

	return r.WithTx(ctx, func(c context.Context, tx store.Session) error {
		now := time.Now().UTC()
		// invalidate event, making sure that no other event was added in the meantime
		version++
		err := r.InsertEvent(c, tx, &Event{
			ID:               gen.NewID(),
			AggregateID:      aggID,
			AggregateIDHash:  aggIDHash,
			AggregateVersion: version,
			AggregateKind:    last.AggregateKind,
			Kind:             eventsourcing.InvalidatedKind, // for this kind, the missing event fields do not need to be populated
			CreatedAt:        now,
			Discriminator:    last.Discriminator,
		})
		if err != nil {
			return err
		}

		// invalidate all active events
		qry := fmt.Sprintf("UPDATE %s SET migration = ? WHERE aggregate_id = ? AND migration = 0", r.cfg.EventsTable)
		_, err = tx.ExecContext(c, tx.Rebind(qry), revision, aggID)
		if err != nil {
			return faults.Errorf("failed to invalidate events: %w", err)
		}

		// delete snapshots
		if r.IsSnapshotEnabled() {
			qry = fmt.Sprintf("DELETE FROM %s WHERE aggregate_id = ?", r.cfg.SnapshotsTable)
			_, err = tx.ExecContext(c, tx.Rebind(qry), aggID)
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
		fallback := r.discriminatorMerge(ctx, store.OnPersist)
		var disc eventsourcing.Discriminator
		var lastID eventid.EventID
		for _, mig := range migration {
			disc = store.MigrationDiscriminator(mig, fallback, r.cfg.AllowedKeys)
			version++
			lastID = gen.NewID()
			event := &Event{
				ID:               lastID,
				AggregateID:      aggID,
				AggregateIDHash:  aggIDHash,
				AggregateVersion: version,
				AggregateKind:    aggregateKind,
				Kind:             mig.Kind,
				Body:             mig.Body,
				Discriminator:    disc,
				Metadata:         mig.Metadata,
				CreatedAt:        now,
				Migrated:         true,
			}
			err = r.InsertEvent(c, tx, event)
			if err != nil {
				return err
			}
			if aggregate != nil {
				evt, err := toEvent[K, PK](event)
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

			err = r.insertSnapshot(c, tx, &Snapshot{
				ID:               lastID,
				AggregateID:      aggID,
				AggregateVersion: version,
				AggregateKind:    aggregate.GetKind(),
				StateVersion:     eventsourcing.SnapshotVersionOf(aggregate),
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
