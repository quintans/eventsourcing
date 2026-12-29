// Package rebuild is an example of how to change a projection without downtime: the new version is built next to the
// one in use, and the readers are switched to it when it has everything that the other one has.
//
// The read model has the balance of the accounts of the transfer example, in PostgreSQL.
package rebuild

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/jmoiron/sqlx"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/examples/transfer"
	"github.com/quintans/eventsourcing/projection"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/util/ids"
)

var _ projection.Projection[ids.AggID] = (*Balances)(nil)

// Version is what changes between the versions of the projection.
type Version struct {
	// Number identifies the version. It must not be used again, even after the version is retired,
	// because the key-value store still has its progress.
	Number int
	// Columns are the ones of the read model, besides the account.
	// The new ones go at the end, since the view that the readers use can only be extended.
	Columns []Column
}

type Column struct {
	Name, Type string
	// Delta is how much an event changes the column.
	Delta func(event eventsourcing.Kinder) int64
}

// V1 has the balance of each account.
func V1() Version {
	return Version{Number: 1, Columns: []Column{{Name: "balance", Type: "BIGINT", Delta: money}}}
}

// V2 also has the number of transfers that the account refused, which is only known from the old events.
func V2() Version {
	return Version{Number: 2, Columns: append(V1().Columns, Column{Name: "refusals", Type: "BIGINT", Delta: refusals})}
}

func money(event eventsourcing.Kinder) int64 {
	switch e := event.(type) {
	case *transfer.AccountOpened:
		return e.Money
	case *transfer.MoneyDebited:
		return -e.Money
	case *transfer.MoneyCredited:
		return e.Money
	case *transfer.MoneyRefunded:
		return e.Money
	}
	return 0
}

func refusals(event eventsourcing.Kinder) int64 {
	switch event.(type) {
	case *transfer.DebitRefused, *transfer.CreditRefused:
		return 1
	}
	return 0
}

// Balances is one version of the projection. Each one has its own table, name and progress, so that
// several can run at the same time without knowing about each other.
type Balances struct {
	store.Repository
	view    string
	version Version
	codec   eventsourcing.Codec[ids.AggID]
}

// New creates the table of the version, if needed. The readers use the view, and not the table.
func New(ctx context.Context, db *sqlx.DB, view string, version Version) (*Balances, error) {
	p := &Balances{Repository: store.NewRepository(db), view: view, version: version, codec: transfer.NewCodec()}

	columns := ""
	for _, c := range version.Columns {
		columns += fmt.Sprintf(", %s %s NOT NULL", c.Name, c.Type)
	}
	query := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (account_id VARCHAR(50) PRIMARY KEY, aggregate_version BIGINT NOT NULL%s)", p.table(), columns)
	if _, err := db.ExecContext(ctx, query); err != nil {
		return nil, fmt.Errorf("creating table '%s': %w", p.table(), err)
	}
	return p, nil
}

func (p *Balances) table() string { return fmt.Sprintf("%s_v%d", p.view, p.version.Number) }

// Name identifies the progress of the projection in the key-value store and in the message bus.
func (p *Balances) Name() string { return p.table() }

func (p *Balances) CatchUpOptions() projection.CatchUpOptions {
	return projection.CatchUpOptions{AggregateKinds: []eventsourcing.Kind{transfer.KindAccount}}
}

// Handle updates an account with an event, once.
//
// The version of the aggregate is saved with the columns, to skip the events that are delivered again. It is also what
// tells if a version of the projection has everything that another one has, so it changes with every event of
// the account, even if the columns do not.
func (p *Balances) Handle(ctx context.Context, msg projection.Message[ids.AggID]) error {
	m := msg.Message
	if m.AggregateKind != transfer.KindAccount {
		return nil
	}
	var event eventsourcing.Kinder
	// the markers added by a migration, which the codec does not know
	if m.Kind != eventsourcing.KindNoOpEvent && m.Kind != eventsourcing.InvalidatedKind {
		var err error
		event, err = p.codec.Decode(m.Body, eventsourcing.DecoderMeta[ids.AggID]{Kind: m.Kind})
		if err != nil {
			return err
		}
	}

	columns, values, updates := "", "", ""
	args := []any{m.AggregateID.String(), m.AggregateVersion}
	for _, c := range p.version.Columns {
		columns += ", " + c.Name
		values += ", ?"
		updates += fmt.Sprintf(", %[1]s = t.%[1]s + EXCLUDED.%[1]s", c.Name)
		args = append(args, c.Delta(event))
	}
	session := p.Session(ctx)
	_, err := session.ExecContext(ctx, session.Rebind(fmt.Sprintf(`
		INSERT INTO %s AS t (account_id, aggregate_version%s) VALUES (?, ?%s)
		ON CONFLICT (account_id) DO UPDATE SET aggregate_version = EXCLUDED.aggregate_version%s
		WHERE t.aggregate_version < EXCLUDED.aggregate_version`, p.table(), columns, values, updates)), args...)
	return err
}

// Balance is a reader of the projection. It does not know which version is in use.
func Balance(ctx context.Context, db *sqlx.DB, view string, id ids.AggID) (int64, error) {
	var balance int64
	err := db.GetContext(ctx, &balance, fmt.Sprintf("SELECT balance FROM %s WHERE account_id = $1", view), id.String())
	if errors.Is(err, sql.ErrNoRows) {
		return 0, eventsourcing.ErrUnknownAggregateID
	}
	return balance, err
}
