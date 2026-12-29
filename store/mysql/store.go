package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/avast/retry-go/v3"
	"github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/oklog/ulid/v2"
	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/projection"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/sqlstore"
)

const (
	driverName      = "mysql"
	uniqueViolation = 1062
	duplicateColumn = 1060
	duplicateIndex  = 1061
	deadlock        = 1213
)

// alreadyExists reports whether the column or index being created exists.
func alreadyExists(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && (me.Number == duplicateColumn || me.Number == duplicateIndex)
}

func isDeadlock(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && me.Number == deadlock
}

func isDup(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && me.Number == uniqueViolation
}

// Event is the event data stored in the database
type Event = sqlstore.Event

type Snapshot = sqlstore.Snapshot

type config[K eventsourcing.ID] struct {
	sqlstore.Config[K]
	skipSchemaCreation bool
}

type Option[K eventsourcing.ID, PK eventsourcing.IDPt[K]] func(*config[K])

// WithTxHandler adds a handler that is called with every saved event, inside the transaction that saves it.
//
// If there is a deadlock, the transaction is executed again and the handler is called again with the same event.
// So, besides changing the database with the transaction, it should have no other effects.
func WithTxHandler[K eventsourcing.ID, PK eventsourcing.IDPt[K]](txHandler store.InTxHandler[K]) Option[K, PK] {
	return func(c *config[K]) {
		c.TxHandlers = append(c.TxHandlers, txHandler)
	}
}

func WithDiscriminatorKeys[K eventsourcing.ID, PK eventsourcing.IDPt[K]](keys ...string) Option[K, PK] {
	return func(c *config[K]) {
		c.AddDiscriminatorKeys(keys...)
	}
}

// WithDiscriminator defines the discriminator to be save on every event. Data keys will be converted to lower case.
// Only keys that are defined, with WithDiscriminatorKeys, will be used.
func WithDiscriminator[K eventsourcing.ID, PK eventsourcing.IDPt[K]](disc eventsourcing.Discriminator) Option[K, PK] {
	return func(c *config[K]) {
		c.SetDiscriminator(disc)
	}
}

// WithDiscriminatorHook defines the hook that will return the discriminator.
// This discriminator will override any discriminator defined at the repository level
func WithDiscriminatorHook[K eventsourcing.ID, PK eventsourcing.IDPt[K]](fn store.DiscriminatorHook[K]) Option[K, PK] {
	return func(c *config[K]) {
		c.DiscriminatorHook = fn
	}
}

// WithSkipSchemaCreation leaves the tables as they are. They have to be created, and changed when upgrading, by a store
// without this option, or by hand.
//
// Without it, nothing is executed if the tables already have everything, so the user of the database
// only needs permission to change the schema when there is something to change.
func WithSkipSchemaCreation[K eventsourcing.ID, PK eventsourcing.IDPt[K]](skip bool) Option[K, PK] {
	return func(c *config[K]) {
		c.skipSchemaCreation = skip
	}
}

func WithEventsTable[K eventsourcing.ID, PK eventsourcing.IDPt[K]](table string) Option[K, PK] {
	return func(c *config[K]) {
		c.EventsTable = table
	}
}

func WithSnapshotsTable[K eventsourcing.ID, PK eventsourcing.IDPt[K]](table string) Option[K, PK] {
	return func(c *config[K]) {
		c.SnapshotsTable = table
	}
}

var (
	_ eventsourcing.EsRepository[ulid.ULID]  = (*EsRepository[ulid.ULID, *ulid.ULID])(nil)
	_ projection.EventsRepository[ulid.ULID] = (*EsRepository[ulid.ULID, *ulid.ULID])(nil)
)

// EsRepository is the event store repository for MySQL. The store logic is in [sqlstore.Repository].
type EsRepository[K eventsourcing.ID, PK eventsourcing.IDPt[K]] struct {
	*sqlstore.Repository[K, PK]
}

// TryPing pings the database, retrying a few times, until it answers or the context is done.
func TryPing(ctx context.Context, db *sql.DB) error {
	err := retry.Do(
		func() error {
			return faults.Wrapf(db.PingContext(ctx), "pinging")
		},
		retry.Context(ctx),
		retry.Attempts(3),
		retry.Delay(time.Second),
		retry.LastErrorOnly(true),
	)
	return faults.Wrapf(err, "database did not respond to ping")
}

func NewStoreWithURL[K eventsourcing.ID, PK eventsourcing.IDPt[K]](connString string, options ...Option[K, PK]) (*EsRepository[K, PK], error) {
	db, err := sql.Open(driverName, connString)
	if err != nil {
		return nil, faults.Wrap(err)
	}

	err = TryPing(context.Background(), db)
	if err != nil {
		_ = db.Close()
		return nil, faults.Wrap(err)
	}

	return NewStore[K, PK](db, options...)
}

func NewStore[K eventsourcing.ID, PK eventsourcing.IDPt[K]](db *sql.DB, options ...Option[K, PK]) (*EsRepository[K, PK], error) {
	cfg := config[K]{
		Config: sqlstore.NewConfig[K](),
	}
	for _, opt := range options {
		opt(&cfg)
	}

	dbx := sqlx.NewDb(db, driverName)
	r := &EsRepository[K, PK]{
		Repository: sqlstore.New[K, PK](dbx, sqlstore.Dialect{IsDuplicate: isDup, IsRetriable: isDeadlock, ImplicitRollback: true}, cfg.Config),
	}

	if cfg.skipSchemaCreation {
		return r, nil
	}
	err := r.createSchema(dbx)
	if err != nil {
		return nil, err
	}

	return r, nil
}

func (r *EsRepository[K, PK]) createSchema(dbx *sqlx.DB) error {
	sqls := []string{}
	var count int

	err := dbx.Get(&count, "SELECT count(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name=?", r.EventsTable())
	if err != nil {
		return faults.Wrap(err)
	}

	if count == 0 {
		sqls = append(sqls,
			fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s(
			id VARCHAR (50) PRIMARY KEY,
			aggregate_id VARCHAR (50) NOT NULL,
			aggregate_id_hash INTEGER NOT NULL,
			aggregate_version INTEGER NOT NULL,
			aggregate_kind VARCHAR (50) NOT NULL,
			kind VARCHAR (50) NOT NULL,
			body VARBINARY(60000),
			created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
			migration INTEGER NOT NULL DEFAULT 0,
			migrated BOOLEAN NOT NULL DEFAULT false
		)ENGINE=innodb;`, r.EventsTable()),
			fmt.Sprintf(`CREATE INDEX evt_agg_id_migrated_idx ON %s (aggregate_id, migration);`, r.EventsTable()),
			fmt.Sprintf(`CREATE INDEX evt_id_migrated_idx ON %s (id, migration);`, r.EventsTable()),
			fmt.Sprintf(`CREATE INDEX evt_type_migrated_idx ON %s (aggregate_kind, migration);`, r.EventsTable()),
			fmt.Sprintf(`CREATE UNIQUE INDEX evt_agg_id_ver_uk ON %s (aggregate_id, aggregate_version);`, r.EventsTable()),
		)
	}

	// check to see if there are new discriminator columns
	for _, k := range r.DiscriminatorKeys() {
		count = 0
		err := dbx.Get(&count, "SELECT count(*) FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name=? AND column_name=?", r.EventsTable(), store.DiscriminatorColumnPrefix+k)
		if err != nil {
			return faults.Wrap(err)
		}

		if count == 0 {
			sqls = append(sqls,
				fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s%s VARCHAR (255) NULL`, r.EventsTable(), store.DiscriminatorColumnPrefix, k),
				fmt.Sprintf(`CREATE INDEX %s%s_idx ON %s (%s%s)`, store.DiscriminatorColumnPrefix, k, r.EventsTable(), store.DiscriminatorColumnPrefix, k),
			)
		}
	}

	// tables created by older releases do not have it
	const columnQuery = "SELECT count(*) FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name=? AND column_name=?"
	count = 0
	err = dbx.Get(&count, columnQuery, r.EventsTable(), "idempotency_key")
	if err != nil {
		return faults.Wrap(err)
	}
	if count == 0 {
		// binary, so that keys that only differ in the case or in trailing spaces are different
		sqls = append(sqls, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN idempotency_key VARBINARY (%d) NULL`, r.EventsTable(), eventsourcing.MaxIdempotencyKeySize))
	}
	count = 0
	err = dbx.Get(&count, columnQuery, r.EventsTable(), store.MetadataColumn)
	if err != nil {
		return faults.Wrap(err)
	}
	if count == 0 {
		sqls = append(sqls, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s JSON NULL`, r.EventsTable(), store.MetadataColumn))
	}
	count = 0
	err = dbx.Get(&count, "SELECT count(*) FROM information_schema.statistics WHERE table_schema = DATABASE() AND table_name=? AND index_name='evt_idem_key_uk'", r.EventsTable())
	if err != nil {
		return faults.Wrap(err)
	}
	if count == 0 {
		sqls = append(sqls, fmt.Sprintf(`CREATE UNIQUE INDEX evt_idem_key_uk ON %s (aggregate_id, idempotency_key)`, r.EventsTable()))
	}

	if r.SnapshotsTable() != "" {
		count = 0
		err := dbx.Get(&count, "SELECT count(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name=?", r.SnapshotsTable())
		if err != nil {
			return faults.Wrap(err)
		}

		if count == 0 {
			sqls = append(sqls,
				fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s(
					id VARCHAR (50) PRIMARY KEY,
					aggregate_id VARCHAR (50) NOT NULL,
					aggregate_version INTEGER NOT NULL,
					aggregate_kind VARCHAR (50) NOT NULL,
					body VARBINARY(60000) NOT NULL,
					created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
					FOREIGN KEY (id) REFERENCES %s (id)
		)ENGINE=innodb`, r.SnapshotsTable(), r.EventsTable()),
				fmt.Sprintf(`CREATE INDEX snap_agg_id_idx ON %s (aggregate_id)`, r.SnapshotsTable()),
			)
		}

		// tables created by older releases do not have it
		count = 0
		err = dbx.Get(&count, columnQuery, r.SnapshotsTable(), "state_version")
		if err != nil {
			return faults.Wrap(err)
		}
		if count == 0 {
			sqls = append(sqls, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN state_version BIGINT NOT NULL DEFAULT 0`, r.SnapshotsTable()))
		}

		// check to see if there are new discriminator columns
		for _, k := range r.DiscriminatorKeys() {
			count = 0
			err := dbx.Get(&count, "SELECT count(*) FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name=? AND column_name=?", r.SnapshotsTable(), store.DiscriminatorColumnPrefix+k)
			if err != nil {
				return faults.Wrap(err)
			}

			if count == 0 {
				sqls = append(sqls,
					fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s%s VARCHAR (255) NULL`, r.SnapshotsTable(), store.DiscriminatorColumnPrefix, k),
				)
			}
		}
	}

	for _, sql := range sqls {
		if err := execSchema(dbx, sql); err != nil {
			return faults.Errorf("failed to execute %s: %w", sql, err)
		}
	}

	return nil
}

// execSchema executes a statement that changes the schema. There is no transaction because MySQL commits each one.
//
// When several instances start at the same time, the same statement can be running in another one.
// MySQL 8 ends some of them with a deadlock error, without having changed anything, so they are executed again.
func execSchema(dbx *sqlx.DB, sql string) error {
	return retry.Do(
		func() error {
			_, err := dbx.Exec(sql)
			if alreadyExists(err) {
				// another instance was faster
				return nil
			}
			return err
		},
		retry.RetryIf(isDeadlock),
		retry.Attempts(20),
		retry.Delay(20*time.Millisecond),
		retry.MaxJitter(100*time.Millisecond),
		retry.MaxDelay(time.Second),
		retry.LastErrorOnly(true),
	)
}
