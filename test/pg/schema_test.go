//go:build pg

package pg

import (
	"fmt"
	"strings"
	"testing"

	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/store/postgresql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/util/ids"
)

// The application does not need permission to change the schema, if it was created before by another user.
func TestSchemaCreatedByAnotherUser(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	events, snapshots, outbox, kv := test.RandStr("events"), test.RandStr("snapshots"), test.RandStr("outbox"), test.RandStr("kv")
	open := func(db *sqlx.DB, options ...postgresql.Option[ids.AggID, *ids.AggID]) (*postgresql.EsRepository[ids.AggID, *ids.AggID], error) {
		repo, err := postgresql.NewStore(db.DB, append(options,
			postgresql.WithEventsTable[ids.AggID](events),
			postgresql.WithSnapshotsTable[ids.AggID](snapshots),
			postgresql.WithDiscriminatorKeys[ids.AggID](tenantKey),
			postgresql.WithTxHandler(postgresql.OutboxInsertHandler[ids.AggID](outbox)),
		)...)
		if err != nil {
			return nil, err
		}
		if _, err := postgresql.NewOutboxStore(db.DB, outbox, repo); err != nil {
			return nil, err
		}
		_, err = postgresql.NewKVStore(db.DB, kv)
		return repo, err
	}

	admin := connect(t, dbConfig)
	user := strings.ToLower(test.RandStr("app"))
	admin.MustExec("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
	admin.MustExec(fmt.Sprintf("CREATE USER %s PASSWORD 'secret'", user))
	cfg := dbConfig
	cfg.Username, cfg.Password = user, "secret"
	app := connect(t, cfg)
	defer app.Close()

	_, err := open(app)
	require.ErrorContains(t, err, "permission denied")

	// it is left for someone else to create
	_, err = postgresql.NewStore(app.DB, postgresql.WithEventsTable[ids.AggID](events), postgresql.WithSkipSchemaCreation[ids.AggID](true))
	require.NoError(t, err)

	_, err = open(admin)
	require.NoError(t, err)
	admin.MustExec(fmt.Sprintf("GRANT SELECT, INSERT, UPDATE, DELETE ON %s, %s, %s, %s TO %s", events, snapshots, outbox, kv, user))

	for _, skip := range []bool{false, true} {
		repo, err := open(app, postgresql.WithSkipSchemaCreation[ids.AggID](skip))
		require.NoError(t, err)
		es, err := eventsourcing.NewEventStore[*test.Account](repo, test.NewJSONCodec(), eventsourcing.EsSnapshotThreshold(1))
		require.NoError(t, err)
		acc, err := test.NewAccount("Paulo", 100)
		require.NoError(t, err)
		require.NoError(t, es.Create(ctx, acc))
		_, err = es.Retrieve(ctx, acc.GetID())
		require.NoError(t, err)
	}
}
