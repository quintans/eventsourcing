package sqlstore

import (
	"context"
	"fmt"

	"github.com/jmoiron/sqlx"
	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/store"
)

// PendingEventsRepository retrieves the events that are in an outbox table.
type PendingEventsRepository[K eventsourcing.ID] interface {
	GetPendingEvents(ctx context.Context, outboxTable string, batchSize int, filter store.Filter) ([]*eventsourcing.Event[K], error)
}

// OutboxRepository tracks the events that still have to be forwarded.
type OutboxRepository[K eventsourcing.ID] struct {
	store.Repository
	tableName  string
	eventsRepo PendingEventsRepository[K]
}

func NewOutboxStore[K eventsourcing.ID](db *sqlx.DB, tableName string, eventsRepo PendingEventsRepository[K]) (*OutboxRepository[K], error) {
	r := &OutboxRepository[K]{
		Repository: store.NewRepository(db),
		tableName:  tableName,
		eventsRepo: eventsRepo,
	}

	// creating it needs a permission that the user may not have, even if it exists
	if _, err := db.Exec(fmt.Sprintf("SELECT id FROM %s WHERE 1 = 0", tableName)); err == nil {
		return r, nil
	}

	query := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (id VARCHAR (50) PRIMARY KEY)", tableName)
	if _, err := db.Exec(query); err != nil {
		return nil, faults.Errorf("failed to execute %s: %w", query, err)
	}

	return r, nil
}

// PendingEvents returns the events matching the filter that were not yet forwarded, oldest first.
func (r *OutboxRepository[K]) PendingEvents(ctx context.Context, batchSize int, filter store.Filter) ([]*eventsourcing.Event[K], error) {
	return r.eventsRepo.GetPendingEvents(ctx, r.tableName, batchSize, filter)
}

func (r *OutboxRepository[K]) AfterSink(ctx context.Context, eID eventid.EventID) error {
	sess := r.Session(ctx)
	_, err := sess.ExecContext(ctx, sess.Rebind(fmt.Sprintf("DELETE FROM %s WHERE id = ?", r.tableName)), eID.String())
	return faults.Wrapf(err, "deleting from '%s' where id='%s'", r.tableName, eID)
}

// OutboxInsertHandler adds the event to the outbox, in the transaction that saves the event.
func OutboxInsertHandler[K eventsourcing.ID](tableName string) store.InTxHandler[K] {
	query := fmt.Sprintf("INSERT INTO %s (id) VALUES (?)", tableName)

	return func(c *store.InTxHandlerContext[K]) error {
		ctx := c.Context()
		tx := store.TxFromContext(ctx)
		if tx == nil {
			return faults.Errorf("no transaction in context")
		}

		id := c.Event().ID
		_, err := tx.ExecContext(ctx, tx.Rebind(query), id.String())
		return faults.Wrapf(err, "inserting into the outbox (SQL=%s) (ID=%s)", query, id)
	}
}
