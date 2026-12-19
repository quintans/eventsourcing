package postgresql

import (
	"database/sql"

	"github.com/jmoiron/sqlx"
	"github.com/oklog/ulid/v2"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/sink/poller"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/sqlstore"
)

var _ poller.Repository[*ulid.ULID] = (*OutboxRepository[*ulid.ULID])(nil)

// OutboxRepository tracks the events that still have to be forwarded.
type OutboxRepository[K eventsourcing.ID] = sqlstore.OutboxRepository[K]

// NewOutboxStore creates the outbox table, if needed, and returns its repository.
// eventsRepo is the event store repository whose events are added to the outbox.
func NewOutboxStore[K eventsourcing.ID](db *sql.DB, tableName string, eventsRepo sqlstore.PendingEventsRepository[K]) (*OutboxRepository[K], error) {
	return sqlstore.NewOutboxStore(sqlx.NewDb(db, driverName), tableName, eventsRepo)
}

// OutboxInsertHandler adds the event to the outbox, in the transaction that saves the event.
func OutboxInsertHandler[K eventsourcing.ID](tableName string) store.InTxHandler[K] {
	return sqlstore.OutboxInsertHandler[K](tableName)
}
