package transfer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jmoiron/sqlx"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/util/ids"
)

const reasonExpired = "the time is over"

// Deadline is when a transfer that did not end is stopped.
type Deadline struct {
	TransferID ids.AggID
	Due        time.Time
	// Discriminator and Metadata are for what is saved when the time is over.
	Discriminator eventsourcing.Discriminator
	Metadata      eventsourcing.Metadata
}

// Deadlines keeps the deadlines of the transfers.
type Deadlines interface {
	// Set and Clear use the transaction that is in the context.
	Set(ctx context.Context, d Deadline) error
	Clear(ctx context.Context, transferID ids.AggID) error
	Overdue(ctx context.Context, now time.Time) ([]Deadline, error)
}

// DeadlineHandler sets a deadline when a transfer is requested and clears it when there is nothing left to stop.
//
// It is a transaction handler of the event store. So, the deadline is saved in the transaction that saves the event,
// and there is no transfer without one, even if the process crashes.
func DeadlineHandler(deadlines Deadlines, limit time.Duration) store.InTxHandler[ids.AggID] {
	return func(c *store.InTxHandlerContext[ids.AggID]) error {
		e := c.Event()
		if e.AggregateKind != KindTransfer {
			return nil
		}
		switch e.Kind {
		case (*TransferRequested)(nil).GetKind():
			return deadlines.Set(c.Context(), Deadline{
				TransferID:    e.AggregateID,
				Due:           e.CreatedAt.Add(limit),
				Discriminator: e.Discriminator,
				Metadata:      causedBy(e.Metadata, e.ID),
			})
		// a refund cannot be refused, so it does not expire
		case (*RefundApproved)(nil).GetKind(), (*TransferCompleted)(nil).GetKind(), (*TransferFailed)(nil).GetKind():
			return deadlines.Clear(c.Context(), e.AggregateID)
		}
		return nil
	}
}

// Expire refuses the step that the transfer is waiting for, in the name of the account. The transfer then fails, with
// a refund if the money was already taken, when the process receives the refusal.
//
// It does not change the transfer, because the account may have done the step without the transfer knowing it yet.
// The refusal has the idempotency key of the step, so the account gives only one answer: if the step was done,
// the refusal does nothing, and if the step was refused, it can no longer be done.
func (p *Process) Expire(ctx context.Context, d Deadline) error {
	ctx = eventsourcing.SetCtxDiscriminator(ctx, d.Discriminator)
	ctx = eventsourcing.SetCtxMetadata(ctx, d.Metadata)

	t, err := p.transfers.Retrieve(ctx, d.TransferID)
	if err != nil {
		return err
	}
	switch t.Status() {
	case Requested:
		return p.askAccount(ctx, t.from, d.TransferID, stepDebit, func(a *Account) error { return a.refuseDebit(d.TransferID, reasonExpired) })
	case Crediting:
		return p.askAccount(ctx, t.to, d.TransferID, stepCredit, func(a *Account) error { return a.refuseCredit(d.TransferID, reasonExpired) })
	}
	return nil
}

// ExpireOverdue expires all the transfers whose deadline is before now. It can be repeated, and called by several
// instances at the same time. If one fails, it continues with the others and that one is left for the next call.
func (p *Process) ExpireOverdue(ctx context.Context, deadlines Deadlines, now time.Time) error {
	overdue, err := deadlines.Overdue(ctx, now)
	if err != nil {
		return fmt.Errorf("getting the overdue transfers: %w", err)
	}
	var errs []error
	for _, d := range overdue {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := p.Expire(ctx, d); err != nil {
			errs = append(errs, fmt.Errorf("expiring transfer %s: %w", d.TransferID, err))
		}
	}
	return errors.Join(errs...)
}

// WatchDeadlines calls ExpireOverdue periodically until the context is done.
func (p *Process) WatchDeadlines(ctx context.Context, deadlines Deadlines, interval time.Duration, onError func(error)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := p.ExpireOverdue(ctx, deadlines, time.Now()); err != nil && ctx.Err() == nil {
			onError(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

var _ Deadlines = (*SQLDeadlines)(nil)

// SQLDeadlines keeps the deadlines in a table of the database of the event store, PostgreSQL or MySQL.
type SQLDeadlines struct {
	store.Repository
	table string
}

// NewSQLDeadlines creates the table, if needed.
func NewSQLDeadlines(ctx context.Context, db *sqlx.DB, table string) (*SQLDeadlines, error) {
	// the time is in milliseconds, which does not depend on time zones
	_, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
		transfer_id VARCHAR(50) PRIMARY KEY,
		due BIGINT NOT NULL,
		context TEXT NOT NULL
	)`, table))
	if err != nil {
		return nil, fmt.Errorf("creating table '%s': %w", table, err)
	}
	return &SQLDeadlines{Repository: store.NewRepository(db), table: table}, nil
}

type deadlineContext struct {
	Discriminator eventsourcing.Discriminator `json:"discriminator,omitempty"`
	Metadata      eventsourcing.Metadata      `json:"metadata,omitempty"`
}

func (s *SQLDeadlines) Set(ctx context.Context, d Deadline) error {
	data, err := json.Marshal(deadlineContext{Discriminator: d.Discriminator, Metadata: d.Metadata})
	if err != nil {
		return err
	}
	return s.exec(ctx, "INSERT INTO %s (transfer_id, due, context) VALUES (?, ?, ?)", d.TransferID.String(), d.Due.UnixMilli(), string(data))
}

func (s *SQLDeadlines) Clear(ctx context.Context, transferID ids.AggID) error {
	return s.exec(ctx, "DELETE FROM %s WHERE transfer_id = ?", transferID.String())
}

func (s *SQLDeadlines) exec(ctx context.Context, query string, args ...any) error {
	session := s.Session(ctx)
	_, err := session.ExecContext(ctx, session.Rebind(fmt.Sprintf(query, s.table)), args...)
	return err
}

func (s *SQLDeadlines) Overdue(ctx context.Context, now time.Time) ([]Deadline, error) {
	var rows []struct {
		TransferID string `db:"transfer_id"`
		Due        int64  `db:"due"`
		Context    string `db:"context"`
	}
	session := s.Session(ctx)
	query := session.Rebind(fmt.Sprintf("SELECT transfer_id, due, context FROM %s WHERE due <= ? ORDER BY due", s.table))
	if err := session.SelectContext(ctx, &rows, query, now.UnixMilli()); err != nil {
		return nil, err
	}

	overdue := make([]Deadline, len(rows))
	for i, r := range rows {
		var c deadlineContext
		if err := json.Unmarshal([]byte(r.Context), &c); err != nil {
			return nil, fmt.Errorf("context of transfer %s: %w", r.TransferID, err)
		}
		overdue[i] = Deadline{Due: time.UnixMilli(r.Due), Discriminator: c.Discriminator, Metadata: c.Metadata}
		if err := overdue[i].TransferID.UnmarshalText([]byte(r.TransferID)); err != nil {
			return nil, fmt.Errorf("transfer ID '%s': %w", r.TransferID, err)
		}
	}
	return overdue, nil
}
