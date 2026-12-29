// Package sqlstore holds the event store logic shared by the SQL databases.
//
// The queries are written with the '?' bind variable and rebound to the one of the driver,
// so a database only has to provide its [Dialect] and the creation of its schema.
package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/avast/retry-go/v3"
	"github.com/jmoiron/sqlx"
	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/util"
)

const (
	DefaultEventsTable = "events"

	snapCols  = "id, aggregate_id, aggregate_version, aggregate_kind, state_version, body, created_at"
	eventCols = "id, aggregate_id, aggregate_id_hash, aggregate_version, aggregate_kind, kind, body, created_at, migration, migrated, " + store.MetadataColumn
)

const (
	// saveAttempts is how many times a transaction is executed when it is ended by the database.
	saveAttempts = 10

	handlersSavepoint = "es_tx_handlers"
)

// errTransactionLost is when the database ended the transaction and a transaction handler did not return the error.
var errTransactionLost = errors.New("the transaction ended while calling the transaction handlers")

// Dialect is what differs between the SQL databases.
type Dialect struct {
	// IsDuplicate reports whether the error is a unique constraint violation.
	IsDuplicate func(error) bool
	// IsRetriable reports whether the database ended the transaction because of a conflict with another one, such as
	// a deadlock, and it can succeed if it is executed again. If it is nil, no transaction is executed again.
	IsRetriable func(error) bool
	// ImplicitRollback is for the databases that roll back the whole transaction in a deadlock and accept
	// the next statements as if nothing had happened, outside of any transaction.
	ImplicitRollback bool
}

// Event is the event data stored in the database
type Event struct {
	ID               eventid.EventID
	AggregateID      string
	AggregateIDHash  int32
	AggregateVersion uint32
	AggregateKind    eventsourcing.Kind
	Kind             eventsourcing.Kind
	Body             []byte
	CreatedAt        time.Time
	Migration        int
	Migrated         bool
	Discriminator    eventsourcing.Discriminator
	Metadata         eventsourcing.Metadata
	// IdempotencyKey is only used to insert the event.
	IdempotencyKey string
}

type Snapshot struct {
	ID               eventid.EventID
	AggregateID      string
	AggregateVersion uint32
	AggregateKind    eventsourcing.Kind
	StateVersion     uint32
	Body             []byte
	CreatedAt        time.Time
	Discriminator    eventsourcing.Discriminator
}

// Config is the configuration of a [Repository].
type Config[K eventsourcing.ID] struct {
	EventsTable string
	// SnapshotsTable enables snapshots when it is not empty.
	SnapshotsTable string
	TxHandlers     []store.InTxHandler[K]
	// Discriminator is saved on every event. Only the keys in AllowedKeys are used.
	Discriminator eventsourcing.Discriminator
	// DiscriminatorHook returns the discriminator, overriding the one defined at the repository level.
	DiscriminatorHook store.DiscriminatorHook[K]
	// AllowedKeys are the discriminator keys that have a column.
	AllowedKeys map[string]struct{}
}

// NewConfig returns the default configuration.
func NewConfig[K eventsourcing.ID]() Config[K] {
	return Config[K]{
		EventsTable: DefaultEventsTable,
		AllowedKeys: map[string]struct{}{},
	}
}

// AddDiscriminatorKeys adds the discriminator keys that have a column.
func (c *Config[K]) AddDiscriminatorKeys(keys ...string) {
	for _, v := range keys {
		c.AllowedKeys[v] = struct{}{}
	}
}

// SetDiscriminator defines the discriminator to be saved on every event. The keys are converted to lower case.
func (c *Config[K]) SetDiscriminator(disc eventsourcing.Discriminator) {
	m := eventsourcing.Discriminator{}
	for k, v := range disc {
		m[strings.ToLower(k)] = v
	}
	c.Discriminator = m
}

// Repository is an event store repository for a SQL database.
type Repository[K eventsourcing.ID, PK eventsourcing.IDPt[K]] struct {
	store.Repository
	dialect Dialect
	cfg     Config[K]
}

func New[K eventsourcing.ID, PK eventsourcing.IDPt[K]](db *sqlx.DB, dialect Dialect, cfg Config[K]) *Repository[K, PK] {
	if cfg.EventsTable == "" {
		cfg.EventsTable = DefaultEventsTable
	}
	if cfg.AllowedKeys == nil {
		cfg.AllowedKeys = map[string]struct{}{}
	}
	if len(cfg.AllowedKeys) == 0 {
		cfg.DiscriminatorHook = nil
	}

	return &Repository[K, PK]{
		Repository: store.NewRepository(db),
		dialect:    dialect,
		cfg:        cfg,
	}
}

func (r *Repository[K, PK]) EventsTable() string {
	return r.cfg.EventsTable
}

func (r *Repository[K, PK]) SnapshotsTable() string {
	return r.cfg.SnapshotsTable
}

// DiscriminatorKeys returns the discriminator keys that have a column.
func (r *Repository[K, PK]) DiscriminatorKeys() []string {
	keys := make([]string, 0, len(r.cfg.AllowedKeys))
	for k := range r.cfg.AllowedKeys {
		keys = append(keys, k)
	}
	return keys
}

// IsDuplicate reports whether the error is a unique constraint violation.
func (r *Repository[K, PK]) IsDuplicate(err error) bool {
	return r.dialect.IsDuplicate(err)
}

func (r *Repository[K, PK]) IsSnapshotEnabled() bool {
	return r.cfg.SnapshotsTable != ""
}

// SaveEvent saves the events and calls the transaction handlers, in a transaction.
//
// If the database ends the transaction because of a deadlock, it is executed again, including the handlers.
// It is not when the transaction comes in the context, because only its owner can execute everything that is in it.
func (r *Repository[K, PK]) SaveEvent(ctx context.Context, eRec *eventsourcing.EventRecord[K]) (eventid.EventID, uint32, error) {
	var id eventid.EventID
	var version uint32
	err := r.withRetry(ctx, func() error {
		var err error
		id, version, err = r.saveEvent(ctx, eRec)
		return err
	})
	if err != nil {
		return eventid.Zero, 0, err
	}

	return id, version, nil
}

func (r *Repository[K, PK]) withRetry(ctx context.Context, fn func() error) error {
	if store.TxFromContext(ctx) != nil {
		return fn()
	}
	return retry.Do(
		fn,
		retry.RetryIf(func(err error) bool {
			return errors.Is(err, errTransactionLost) || r.dialect.IsRetriable != nil && r.dialect.IsRetriable(err)
		}),
		retry.Context(ctx),
		retry.Attempts(saveAttempts),
		retry.Delay(5*time.Millisecond),
		retry.MaxJitter(50*time.Millisecond),
		retry.MaxDelay(500*time.Millisecond),
		retry.LastErrorOnly(true),
	)
}

func (r *Repository[K, PK]) saveEvent(ctx context.Context, eRec *eventsourcing.EventRecord[K]) (eventid.EventID, uint32, error) {
	version := eRec.Version
	var id eventid.EventID
	err := r.WithTx(ctx, func(c context.Context, tx store.Session) error {
		aggIDStr := eRec.AggregateID.String()
		disc := r.discriminatorMerge(ctx, store.OnPersist)
		for i, e := range eRec.Details {
			version++
			id = e.ID
			key := ""
			if i == 0 {
				key = eRec.IdempotencyKey
			}
			err := r.InsertEvent(c, tx, &Event{
				ID:               id,
				AggregateID:      aggIDStr,
				AggregateIDHash:  util.HashToInt(aggIDStr),
				AggregateVersion: version,
				AggregateKind:    eRec.AggregateKind,
				Kind:             e.Kind,
				Body:             e.Body,
				CreatedAt:        eRec.CreatedAt,
				Discriminator:    disc,
				Metadata:         eRec.Metadata,
				IdempotencyKey:   key,
			})
			if err != nil {
				return faults.Wrap(err)
			}
		}

		return nil
	})
	if err != nil {
		return eventid.Zero, 0, err
	}

	return id, version, nil
}

func (r *Repository[K, PK]) HasIdempotencyKey(ctx context.Context, aggregateID K, key string) (bool, error) {
	sess := r.Session(ctx)
	query := fmt.Sprintf("SELECT id FROM %s WHERE aggregate_id = ? AND idempotency_key = ?", r.cfg.EventsTable)
	rows, err := sess.QueryxContext(ctx, sess.Rebind(query), aggregateID.String(), key)
	if err != nil {
		return false, faults.Errorf("querying idempotency key (SQL=%s): %w", query, err)
	}
	defer rows.Close()

	found := rows.Next()
	return found, faults.Wrap(rows.Err())
}

func (r *Repository[K, PK]) discriminatorMerge(ctx context.Context, kind store.DiscriminatorHookKind) eventsourcing.Discriminator {
	return store.DiscriminatorMerge(
		ctx,
		r.cfg.AllowedKeys,
		r.cfg.Discriminator,
		r.cfg.DiscriminatorHook,
		kind,
	)
}

// InsertEvent inserts the event and calls the transaction handlers.
// A unique constraint violation is reported as [eventsourcing.ErrConcurrentModification].
func (r *Repository[K, PK]) InsertEvent(ctx context.Context, tx store.Session, event *Event) error {
	// NULL without metadata
	var meta any
	if len(event.Metadata) > 0 {
		m, err := store.EncodeMetadata(event.Metadata)
		if err != nil {
			return err
		}
		meta = m
	}

	columns := []string{eventCols}
	values := []any{
		event.ID.String(),
		event.AggregateID,
		event.AggregateIDHash,
		event.AggregateVersion,
		event.AggregateKind,
		event.Kind,
		event.Body,
		event.CreatedAt,
		event.Migration,
		event.Migrated,
		meta,
	}
	for k, v := range event.Discriminator {
		columns = append(columns, store.DiscriminatorColumnPrefix+k)
		values = append(values, v)
	}

	if event.IdempotencyKey != "" {
		columns = append(columns, "idempotency_key")
		values = append(values, event.IdempotencyKey)
	}

	query := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", r.cfg.EventsTable, strings.Join(columns, ", "), bindVars(len(values)))

	_, err := tx.ExecContext(ctx, tx.Rebind(query), values...)
	if err != nil {
		if r.dialect.IsDuplicate(err) {
			return faults.Wrap(eventsourcing.ErrConcurrentModification)
		}
		return faults.Errorf("unable to insert event (SQL=%s): %w", query, err)
	}

	return r.applyTxHandlers(ctx, event)
}

func bindVars(n int) string {
	return strings.TrimSuffix(strings.Repeat("?, ", n), ", ")
}

func (r *Repository[K, PK]) applyTxHandlers(ctx context.Context, event *Event) error {
	if len(r.cfg.TxHandlers) == 0 {
		return nil
	}

	e, err := toEvent[K, PK](event)
	if err != nil {
		return err
	}
	// A handler can hide the error of a deadlock. If the transaction is gone, so is the savepoint.
	var tx store.Session
	if r.dialect.ImplicitRollback {
		tx = store.TxFromContext(ctx)
	}
	if tx != nil {
		if _, err := tx.ExecContext(ctx, "SAVEPOINT "+handlersSavepoint); err != nil {
			return faults.Errorf("creating the savepoint of the transaction handlers: %w", err)
		}
	}
	for _, handler := range r.cfg.TxHandlers {
		err := handler(store.NewInTxHandlerContext(ctx, e))
		if err != nil {
			return faults.Wrap(err)
		}
	}
	if tx != nil {
		if _, err := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+handlersSavepoint); err != nil {
			if ctx.Err() != nil {
				return faults.Wrap(err)
			}
			return faults.Errorf("%w: %w", errTransactionLost, err)
		}
	}

	return nil
}

func (r *Repository[K, PK]) GetSnapshot(ctx context.Context, aggregateID K) (eventsourcing.Snapshot[K], error) {
	if !r.IsSnapshotEnabled() {
		return eventsourcing.Snapshot[K]{}, nil
	}

	query := strings.Builder{}
	fmt.Fprintf(&query, "SELECT * FROM %s WHERE aggregate_id = ?", r.cfg.SnapshotsTable)
	args := []any{aggregateID.String()}

	disc := r.discriminatorMerge(ctx, store.OnRetrieve)
	for k, v := range disc {
		args = append(args, v)
		fmt.Fprintf(&query, " AND %s%s = ?", store.DiscriminatorColumnPrefix, k)
	}
	query.WriteString(" ORDER BY id DESC LIMIT 1")

	snaps, err := r.getSnapshots(ctx, disc, query.String(), args...)
	if err != nil {
		return eventsourcing.Snapshot[K]{}, faults.Errorf("getting snapshot for aggregate '%s': %w", aggregateID, err)
	}
	if len(snaps) == 0 {
		return eventsourcing.Snapshot[K]{}, nil
	}

	return snaps[0], nil
}

func (r *Repository[K, PK]) getSnapshots(ctx context.Context, discriminator eventsourcing.Discriminator, query string, args ...any) ([]eventsourcing.Snapshot[K], error) {
	columns := []string{snapCols}
	keys := make([]string, 0, len(discriminator))
	for k := range discriminator {
		keys = append(keys, k)
		columns = append(columns, store.DiscriminatorColumnPrefix+k)
	}
	query = strings.Replace(query, "SELECT *", fmt.Sprintf("SELECT %s", strings.Join(columns, ", ")), 1)

	sess := r.Session(ctx)
	rows, err := sess.QueryxContext(ctx, sess.Rebind(query), args...)
	if err != nil {
		return nil, faults.Errorf("querying snapshots (SQL=%s): %w", query, err)
	}
	defer rows.Close()

	snaps := []eventsourcing.Snapshot[K]{}
	for rows.Next() {
		snap := eventsourcing.Snapshot[K]{}
		dest := []any{
			&snap.ID,
			&snap.AggregateID,
			&snap.AggregateVersion,
			&snap.AggregateKind,
			&snap.StateVersion,
			&snap.Body,
			&snap.CreatedAt,
		}
		values := make([]string, len(keys))
		for i := range keys {
			dest = append(dest, &values[i])
		}

		err := rows.Scan(dest...)
		if err != nil {
			return nil, faults.Wrap(err)
		}

		snap.Discriminator = eventsourcing.Discriminator{}
		for i, k := range keys {
			snap.Discriminator[k] = values[i]
		}

		snaps = append(snaps, snap)
	}
	if err := rows.Err(); err != nil {
		return nil, faults.Errorf("iterating snapshots: %w", err)
	}

	return snaps, nil
}

func (r *Repository[K, PK]) SaveSnapshot(ctx context.Context, snapshot *eventsourcing.Snapshot[K]) error {
	disc := r.discriminatorMerge(ctx, store.OnPersist)
	return r.insertSnapshot(ctx, r.Session(ctx), &Snapshot{
		ID:               snapshot.ID,
		AggregateID:      snapshot.AggregateID.String(),
		AggregateVersion: snapshot.AggregateVersion,
		AggregateKind:    snapshot.AggregateKind,
		StateVersion:     snapshot.StateVersion,
		Body:             snapshot.Body,
		CreatedAt:        snapshot.CreatedAt.UTC(),
		Discriminator:    disc,
	})
}

func (r *Repository[K, PK]) insertSnapshot(ctx context.Context, x store.Session, s *Snapshot) error {
	if !r.IsSnapshotEnabled() {
		return faults.New("snapshot table is undefined")
	}

	values := []any{
		s.ID,
		s.AggregateID,
		s.AggregateVersion,
		s.AggregateKind,
		s.StateVersion,
		s.Body,
		s.CreatedAt,
	}
	columns := []string{snapCols}
	for k, v := range s.Discriminator {
		columns = append(columns, store.DiscriminatorColumnPrefix+k)
		values = append(values, v)
	}

	query := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", r.cfg.SnapshotsTable, strings.Join(columns, ", "), bindVars(len(values)))

	// TODO instead of adding we could replace UPDATE/INSERT
	_, err := x.ExecContext(ctx, x.Rebind(query), values...)

	return faults.Wrapf(err, "saving snapshot (SQL=%s)", query)
}

func (r *Repository[K, PK]) GetAggregateEvents(ctx context.Context, aggregateID K, snapVersion int) ([]*eventsourcing.Event[K], error) {
	var query strings.Builder
	fmt.Fprintf(&query, "SELECT * FROM %s WHERE aggregate_id = ? AND migration = 0", r.cfg.EventsTable)
	args := []any{aggregateID.String()}
	if snapVersion > -1 {
		query.WriteString(" AND aggregate_version > ?")
		args = append(args, snapVersion)
	}
	disc := r.discriminatorMerge(ctx, store.OnRetrieve)
	for k, v := range disc {
		args = append(args, v)
		fmt.Fprintf(&query, " AND %s%s = ?", store.DiscriminatorColumnPrefix, k)
	}
	query.WriteString(" ORDER BY aggregate_version ASC")

	events, err := r.queryEvents(ctx, query.String(), args...)
	if err != nil {
		return nil, faults.Errorf("getting events for aggregate '%s': %w", aggregateID, err)
	}

	return events, nil
}

// LastEvent returns the last event of an aggregate, whatever its discriminators are.
func (r *Repository[K, PK]) LastEvent(ctx context.Context, aggregateID K) (*eventsourcing.Event[K], error) {
	query := fmt.Sprintf("SELECT * FROM %s WHERE aggregate_id = ? AND migration = 0 ORDER BY aggregate_version DESC LIMIT 1", r.cfg.EventsTable)
	events, err := r.queryEvents(ctx, query, aggregateID.String())
	if err != nil {
		return nil, faults.Errorf("getting last event of aggregate '%s': %w", aggregateID, err)
	}
	if len(events) == 0 {
		return nil, faults.Wrap(eventsourcing.ErrUnknownAggregateID)
	}

	return events[0], nil
}

func (r *Repository[K, PK]) Forget(ctx context.Context, request eventsourcing.ForgetRequest[K], forget func(kind eventsourcing.Kind, body []byte) ([]byte, error)) error {
	// When Forget() is called, the aggregate is no longer used, therefore if it fails, it can be called again.

	// forget events
	query := fmt.Sprintf("SELECT * FROM %s WHERE aggregate_id = ? AND kind = ?", r.cfg.EventsTable)
	events, err := r.queryEvents(ctx, query, request.AggregateID.String(), request.EventKind)
	if err != nil {
		return faults.Errorf("getting events for aggregate '%s' and event kind '%s': %w", request.AggregateID, request.EventKind, err)
	}

	sess := r.Session(ctx)
	qry := sess.Rebind(fmt.Sprintf("UPDATE %s SET body = ? WHERE id = ?", r.cfg.EventsTable))
	for _, evt := range events {
		body, err := forget(evt.Kind, evt.Body)
		if err != nil {
			return err
		}

		_, err = sess.ExecContext(ctx, qry, body, evt.ID.String())
		if err != nil {
			return faults.Errorf("forgetting event ID %s: %w", evt.ID, err)
		}
	}

	// forget snapshots
	if !r.IsSnapshotEnabled() {
		return nil
	}

	query = fmt.Sprintf("SELECT * FROM %s WHERE aggregate_id = ?", r.cfg.SnapshotsTable)
	snaps, err := r.getSnapshots(ctx, nil, query, request.AggregateID.String())
	if err != nil {
		return faults.Errorf("getting snapshot for aggregate '%s': %w", request.AggregateID, err)
	}

	qry = sess.Rebind(fmt.Sprintf("UPDATE %s SET body = ? WHERE id = ?", r.cfg.SnapshotsTable))
	for _, snap := range snaps {
		body, err := forget(snap.AggregateKind, snap.Body)
		if errors.Is(err, eventsourcing.ErrDiscardSnapshot) {
			del := sess.Rebind(fmt.Sprintf("DELETE FROM %s WHERE id = ?", r.cfg.SnapshotsTable))
			if _, err := sess.ExecContext(ctx, del, snap.ID.String()); err != nil {
				return faults.Errorf("discarding snapshot ID %s: %w", snap.ID, err)
			}
			continue
		}
		if err != nil {
			return err
		}
		_, err = sess.ExecContext(ctx, qry, body, snap.ID.String())
		if err != nil {
			return faults.Errorf("forgetting snapshot ID %s: %w", snap.ID, err)
		}
	}

	return nil
}

func (r *Repository[K, PK]) GetEvents(ctx context.Context, after, until eventid.EventID, batchSize int, filter store.Filter) ([]*eventsourcing.Event[K], error) {
	if err := filter.Discriminator.ValidateSQL(); err != nil {
		return nil, err
	}
	var query strings.Builder
	fmt.Fprintf(&query, "SELECT * FROM %s WHERE id > ? AND id <= ? AND migration = 0", r.cfg.EventsTable)
	args := []any{after.String(), until.String()}
	disc := r.discriminatorMerge(ctx, store.OnRetrieve)
	args = buildFilter(&query, " AND ", disc, filter, args)
	query.WriteString(" ORDER BY id ASC")
	if batchSize > 0 {
		query.WriteString(" LIMIT ")
		query.WriteString(strconv.Itoa(batchSize))
	}

	rows, err := r.queryEvents(ctx, query.String(), args...)
	if err != nil {
		return nil, faults.Errorf("getting events between ('%s', '%s'] for filter %+v: %w", after, until, filter, err)
	}
	if len(rows) == 0 {
		return nil, nil
	}

	return rows, nil
}

// GetPendingEvents returns the events that are in the outbox table, oldest first.
func (r *Repository[K, PK]) GetPendingEvents(ctx context.Context, outboxTable string, batchSize int, filter store.Filter) ([]*eventsourcing.Event[K], error) {
	if err := filter.Discriminator.ValidateSQL(); err != nil {
		return nil, err
	}
	var query strings.Builder
	fmt.Fprintf(&query, "SELECT * FROM %s WHERE id IN (SELECT id FROM %s)", r.cfg.EventsTable, outboxTable)
	args := buildFilter(&query, " AND ", nil, filter, nil)
	query.WriteString(" ORDER BY id ASC")
	if batchSize > 0 {
		query.WriteString(" LIMIT ")
		query.WriteString(strconv.Itoa(batchSize))
	}

	rows, err := r.queryEvents(ctx, query.String(), args...)
	if err != nil {
		return nil, faults.Errorf("getting pending events for filter %+v: %w", filter, err)
	}
	if len(rows) == 0 {
		return nil, nil
	}

	return rows, nil
}

func (r *Repository[K, PK]) GetEventsByRawIDs(ctx context.Context, ids []string) ([]*eventsourcing.Event[K], error) {
	if len(ids) == 0 {
		return nil, nil
	}
	qry, args, err := sqlx.In(fmt.Sprintf("SELECT * FROM %s WHERE id IN (?) ORDER BY id ASC", r.cfg.EventsTable), ids)
	if err != nil {
		return nil, faults.Errorf("getting events (IDs=%v): %w", ids, err)
	}

	return r.queryEvents(ctx, qry, args...)
}

// buildFilter appends the conditions of the filter to the query, using the '?' bind variable, and returns the arguments.
func buildFilter(qry *strings.Builder, prefix string, disc eventsourcing.Discriminator, filter store.Filter, args []any) []any {
	var conditions []string
	if len(filter.AggregateKinds) > 0 {
		for _, v := range filter.AggregateKinds {
			args = append(args, v)
		}
		conditions = append(conditions, "("+orConditions("aggregate_kind = ?", len(filter.AggregateKinds))+")")
	}

	remainders := filter.SplitRemainders()
	if filter.Splits > 1 && len(remainders) == 0 {
		conditions = append(conditions, "1 = 0")
	} else if filter.Splits > 1 && len(remainders) != int(filter.Splits) {
		args = append(args, filter.Splits)
		for _, v := range remainders {
			args = append(args, v)
		}
		conditions = append(conditions, fmt.Sprintf("MOD(aggregate_id_hash, ?) IN (%s)", bindVars(len(remainders))))
	}

	for k, v := range disc {
		args = append(args, v)
		conditions = append(conditions, fmt.Sprintf("%s%s = ?", store.DiscriminatorColumnPrefix, k))
	}

	for _, kv := range filter.Discriminator {
		// ignore if already set by the discriminator
		if _, ok := disc[kv.Key]; ok {
			continue
		}

		if len(kv.Values) == 0 {
			conditions = append(conditions, "1 = 0")
			continue
		}
		for _, v := range kv.Values {
			args = append(args, v)
		}
		conditions = append(conditions, "("+orConditions(store.DiscriminatorColumnPrefix+kv.Key+" = ?", len(kv.Values))+")")
	}

	if len(conditions) > 0 {
		qry.WriteString(prefix)
		qry.WriteString(strings.Join(conditions, " AND "))
	}
	return args
}

func orConditions(condition string, n int) string {
	return strings.TrimSuffix(strings.Repeat(condition+" OR ", n), " OR ")
}

// queryEvents runs the query and returns the events with all their discriminators, whatever the filter of the query.
func (r *Repository[K, PK]) queryEvents(ctx context.Context, query string, args ...any) ([]*eventsourcing.Event[K], error) {
	columns := []string{eventCols}
	keys := r.DiscriminatorKeys()
	for _, k := range keys {
		columns = append(columns, store.DiscriminatorColumnPrefix+k)
	}
	query = strings.Replace(query, "SELECT *", fmt.Sprintf("SELECT %s", strings.Join(columns, ", ")), 1)

	sess := r.Session(ctx)
	rows, err := sess.QueryxContext(ctx, sess.Rebind(query), args...)
	if err != nil {
		return nil, faults.Errorf("querying events (SQL=%s): %w", query, err)
	}
	defer rows.Close()

	events := []*eventsourcing.Event[K]{}
	for rows.Next() {
		event := Event{}
		var meta []byte
		dest := []any{
			&event.ID,
			&event.AggregateID,
			&event.AggregateIDHash,
			&event.AggregateVersion,
			&event.AggregateKind,
			&event.Kind,
			&event.Body,
			&event.CreatedAt,
			&event.Migration,
			&event.Migrated,
			&meta,
		}
		// an event saved without a discriminator has no value for it
		values := make([]sql.NullString, len(keys))
		for i := range keys {
			dest = append(dest, &values[i])
		}

		err := rows.Scan(dest...)
		if err != nil {
			return nil, faults.Errorf("unable to scan to struct: %w", err)
		}

		event.Metadata, err = store.DecodeMetadata(meta)
		if err != nil {
			return nil, faults.Errorf("event '%s': %w", event.ID, err)
		}

		event.Discriminator = eventsourcing.Discriminator{}
		for i, k := range keys {
			if values[i].Valid {
				event.Discriminator[k] = values[i].String
			}
		}

		evt, err := toEvent[K, PK](&event)
		if err != nil {
			return nil, err
		}

		events = append(events, evt)
	}
	if err := rows.Err(); err != nil {
		return nil, faults.Errorf("iterating events: %w", err)
	}

	return events, nil
}

func toEvent[K eventsourcing.ID, PK eventsourcing.IDPt[K]](e *Event) (*eventsourcing.Event[K], error) {
	id := PK(new(K))
	err := id.UnmarshalText([]byte(e.AggregateID))
	if err != nil {
		return nil, faults.Errorf("unmarshaling id '%s': %w", e.AggregateID, err)
	}

	return &eventsourcing.Event[K]{
		ID:               e.ID,
		AggregateID:      *id,
		AggregateIDHash:  uint32(e.AggregateIDHash),
		AggregateVersion: e.AggregateVersion,
		AggregateKind:    e.AggregateKind,
		Kind:             e.Kind,
		Body:             e.Body,
		Discriminator:    e.Discriminator,
		Metadata:         e.Metadata,
		CreatedAt:        e.CreatedAt,
		Migrated:         e.Migrated,
	}, nil
}
