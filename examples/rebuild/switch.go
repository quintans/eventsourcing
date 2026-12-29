package rebuild

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/quintans/eventsourcing/store"
)

var (
	// ErrBehind is when the new version does not have yet everything that the one in use has.
	ErrBehind = errors.New("the new version is behind the one in use")
	// ErrNotInUse is when the version to replace is not the one that the readers are using.
	ErrNotInUse = errors.New("the version is not in use")
	// ErrInUse is when the version to retire is the one that the readers are using.
	ErrInUse = errors.New("the version is in use")
)

// Publish gives the first version of the projection to the readers. If there is already one in use, it does nothing.
func (p *Balances) Publish(ctx context.Context) error {
	return p.change(ctx, func(ctx context.Context, tx store.Session, inUse string) error {
		if inUse != "" {
			return nil
		}
		return p.point(ctx, tx)
	})
}

// ReplaceWith makes the readers use the next version, in place of this one.
//
// The writes of this version wait while it checks that the next one has the same events of every account, so that
// no reader sees an account go back in time. The next version keeps running and has to reach it in the given time,
// which should be short. If it does not, nothing changes and it returns ErrBehind.
func (p *Balances) ReplaceWith(ctx context.Context, next *Balances, wait time.Duration) error {
	return p.change(ctx, func(ctx context.Context, tx store.Session, inUse string) error {
		if inUse != p.table() {
			return fmt.Errorf("%w: '%s'. The readers use '%s'", ErrNotInUse, p.table(), inUse)
		}
		// it waits for the writes that are in progress, and lets the readers continue
		if _, err := tx.ExecContext(ctx, fmt.Sprintf("LOCK TABLE %s IN SHARE MODE", p.table())); err != nil {
			return err
		}

		for deadline := time.Now().Add(wait); ; {
			var behind int
			err := tx.GetContext(ctx, &behind, fmt.Sprintf(`
				SELECT count(*) FROM %s AS old LEFT JOIN %s AS new USING (account_id)
				WHERE new.aggregate_version IS NULL OR new.aggregate_version < old.aggregate_version`, p.table(), next.table()))
			if err != nil {
				return err
			}
			if behind == 0 {
				return next.point(ctx, tx)
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("%w: %d accounts", ErrBehind, behind)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(20 * time.Millisecond):
			}
		}
	})
}

// Retire removes the table of a version that is no longer in use. Its projector has to be stopped first.
//
// It checks if the view needs the table, instead of leaving it to the database. The database also refuses to remove it,
// but only after locking the table and the view, which can end in a deadlock with the readers.
func (p *Balances) Retire(ctx context.Context) error {
	return p.change(ctx, func(ctx context.Context, tx store.Session, inUse string) error {
		if inUse == p.table() {
			return fmt.Errorf("%w: '%s'", ErrInUse, p.table())
		}
		_, err := tx.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", p.table()))
		return err
	})
}

// change executes a function that needs to know the table in use, one at a time in all the instances.
func (p *Balances) change(ctx context.Context, fn func(ctx context.Context, tx store.Session, inUse string) error) error {
	return p.WithTx(ctx, func(ctx context.Context, tx store.Session) error {
		if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtext($1))", p.view); err != nil {
			return err
		}
		inUse, err := p.inUse(ctx, tx)
		if err != nil {
			return err
		}
		return fn(ctx, tx, inUse)
	})
}

func (p *Balances) point(ctx context.Context, tx store.Session) error {
	columns := ""
	for _, c := range p.version.Columns {
		columns += ", " + c.Name
	}
	_, err := tx.ExecContext(ctx, fmt.Sprintf("CREATE OR REPLACE VIEW %s AS SELECT account_id%s FROM %s", p.view, columns, p.table()))
	return err
}

// inUse returns the table that the view reads, or nothing if there is no view.
func (p *Balances) inUse(ctx context.Context, tx store.Session) (string, error) {
	var table string
	err := tx.GetContext(ctx, &table, `
		SELECT COALESCE(max(d.refobjid::regclass::text), '')
		FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid
		WHERE d.classid = 'pg_rewrite'::regclass AND d.refclassid = 'pg_class'::regclass
			AND r.ev_class = to_regclass($1) AND d.refobjid <> r.ev_class`, p.view)
	return table, err
}
