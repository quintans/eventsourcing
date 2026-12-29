package postgresql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/avast/retry-go/v3"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"github.com/oklog/ulid/v2"
	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/projection"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/sqlstore"
)

const (
	driverName        = "postgres"
	pgUniqueViolation = "23505"
	pgSerialization   = "40001"
	pgDeadlock        = "40P01"
)

func isDup(err error) bool {
	var pgerr *pq.Error
	return errors.As(err, &pgerr) && pgerr.Code == pgUniqueViolation
}

// isRetriable reports whether the transaction failed because of another one.
func isRetriable(err error) bool {
	var pgerr *pq.Error
	return errors.As(err, &pgerr) && (pgerr.Code == pgDeadlock || pgerr.Code == pgSerialization)
}

// Event is the event data stored in the database
type Event = sqlstore.Event

type Snapshot = sqlstore.Snapshot

type config[K eventsourcing.ID] struct {
	sqlstore.Config[K]
	skipSchemaCreation bool
	publish            bool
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

// WithOutbox adds the saved events to the outbox table, instead of relying on the publication of the events table.
func WithOutbox[K eventsourcing.ID, PK eventsourcing.IDPt[K]](table string) Option[K, PK] {
	return func(c *config[K]) {
		c.publish = false // disables publication
		c.TxHandlers = append(c.TxHandlers, OutboxInsertHandler[K](table))
	}
}

var (
	_ eventsourcing.EsRepository[ulid.ULID]  = (*EsRepository[ulid.ULID, *ulid.ULID])(nil)
	_ projection.EventsRepository[ulid.ULID] = (*EsRepository[ulid.ULID, *ulid.ULID])(nil)
)

// EsRepository is the event store repository for PostgreSQL. The store logic is in [sqlstore.Repository].
type EsRepository[K eventsourcing.ID, PK eventsourcing.IDPt[K]] struct {
	*sqlstore.Repository[K, PK]
	publish bool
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
		Config:  sqlstore.NewConfig[K](),
		publish: true,
	}
	for _, opt := range options {
		opt(&cfg)
	}

	dbx := sqlx.NewDb(db, driverName)
	r := &EsRepository[K, PK]{
		Repository: sqlstore.New[K, PK](dbx, sqlstore.Dialect{IsDuplicate: isDup, IsRetriable: isRetriable}, cfg.Config),
		publish:    cfg.publish,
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

	err := dbx.Get(&count, "SELECT count(*) FROM information_schema.tables WHERE table_name=$1", r.EventsTable())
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
			body bytea,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			migration INTEGER NOT NULL DEFAULT 0,
			migrated BOOLEAN NOT NULL DEFAULT false
		);`, r.EventsTable()),
			fmt.Sprintf(`CREATE INDEX %[1]s_agg_id_migrated_idx ON %[1]s (aggregate_id, migration);`, r.EventsTable()),
			fmt.Sprintf(`CREATE INDEX %[1]s_id_migrated_idx ON %[1]s (id, migration);`, r.EventsTable()),
			fmt.Sprintf(`CREATE INDEX %[1]s_type_migrated_idx ON %[1]s (aggregate_kind, migration);`, r.EventsTable()),
			fmt.Sprintf(`CREATE UNIQUE INDEX %[1]s_agg_id_ver_uk ON %[1]s (aggregate_id, aggregate_version);`, r.EventsTable()),
		)

		if r.publish {
			sqls = append(sqls,
				fmt.Sprintf(`CREATE PUBLICATION %[1]s_pub FOR TABLE %[1]s WITH (publish = 'insert');`, r.EventsTable()),
			)
		}
	}

	// check to see if there are new discriminator columns
	for _, k := range r.DiscriminatorKeys() {
		count = 0
		err := dbx.Get(&count, "SELECT count(*) FROM information_schema.columns WHERE table_name=$1 AND column_name=$2", r.EventsTable(), store.DiscriminatorColumnPrefix+k)
		if err != nil {
			return faults.Wrap(err)
		}

		if count == 0 {
			sqls = append(sqls,
				fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s%s VARCHAR (255) NULL`, r.EventsTable(), store.DiscriminatorColumnPrefix, k),
				fmt.Sprintf(`CREATE INDEX %s_%s%s_idx ON %s (%s%s)`, r.EventsTable(), store.DiscriminatorColumnPrefix, k, r.EventsTable(), store.DiscriminatorColumnPrefix, k),
			)
		}
	}

	// tables created by older releases do not have it
	count = 0
	err = dbx.Get(&count, "SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name=$1 AND column_name='idempotency_key'", r.EventsTable())
	if err != nil {
		return faults.Wrap(err)
	}
	if count == 0 {
		sqls = append(sqls, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS idempotency_key VARCHAR (%d) NULL`, r.EventsTable(), eventsourcing.MaxIdempotencyKeySize))
	}
	count = 0
	err = dbx.Get(&count, "SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name=$1 AND column_name=$2", r.EventsTable(), store.MetadataColumn)
	if err != nil {
		return faults.Wrap(err)
	}
	if count == 0 {
		sqls = append(sqls, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s JSONB NULL`, r.EventsTable(), store.MetadataColumn))
	}
	idemIndex := r.EventsTable() + "_idem_key_uk"
	count = 0
	// the server truncates long names
	err = dbx.Get(&count, "SELECT count(*) FROM pg_indexes WHERE schemaname = current_schema() AND tablename=$1 AND indexname=$2::name", r.EventsTable(), idemIndex)
	if err != nil {
		return faults.Wrap(err)
	}
	if count == 0 {
		sqls = append(sqls, fmt.Sprintf(`CREATE UNIQUE INDEX IF NOT EXISTS %s ON %s (aggregate_id, idempotency_key) WHERE idempotency_key IS NOT NULL`, idemIndex, r.EventsTable()))
	}

	if r.SnapshotsTable() != "" {
		count = 0
		err := dbx.Get(&count, "SELECT count(*) FROM information_schema.tables WHERE table_name=$1", r.SnapshotsTable())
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
					body bytea NOT NULL,
					created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
					FOREIGN KEY (id) REFERENCES %s (id)
		);`, r.SnapshotsTable(), r.EventsTable()),
				fmt.Sprintf(`CREATE INDEX %[1]s_agg_id_idx ON %[1]s (aggregate_id);`, r.SnapshotsTable()),
			)
		}

		// tables created by older releases do not have it
		count = 0
		err = dbx.Get(&count, "SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name=$1 AND column_name='state_version'", r.SnapshotsTable())
		if err != nil {
			return faults.Wrap(err)
		}
		if count == 0 {
			sqls = append(sqls, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS state_version BIGINT NOT NULL DEFAULT 0`, r.SnapshotsTable()))
		}

		// check to see if there are new discriminator columns
		for _, k := range r.DiscriminatorKeys() {
			count = 0
			err := dbx.Get(&count, "SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name=$1 AND column_name=$2", r.SnapshotsTable(), store.DiscriminatorColumnPrefix+k)
			if err != nil {
				return faults.Wrap(err)
			}
			if count == 0 {
				sqls = append(sqls,
					fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s%s VARCHAR (255) NULL`, r.SnapshotsTable(), store.DiscriminatorColumnPrefix, k),
				)
			}
		}
	}

	return r.WithTx(context.Background(), func(ctx context.Context, s store.Session) error {
		for _, sql := range sqls {
			_, err := s.ExecContext(ctx, sql)
			if err != nil {
				return faults.Errorf("failed to execute %s: %w", sql, err)
			}
		}

		return nil
	})
}
