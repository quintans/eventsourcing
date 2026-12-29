package postgresql

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"

	"github.com/cenkalti/backoff/v4"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/sink"
)

const positionSep = ";"

// position is where the feed is. It is saved as the resume token.
type position struct {
	// lsn is the end of the last transaction that was completely forwarded.
	lsn pglogrepl.LSN
	// eventID is the highest ID of the events forwarded so far. Without the replication slot, the lsn is useless
	// and this tells which of the stored events are missing. It is zero in the tokens of older releases.
	eventID eventid.EventID
}

func parsePosition(token string) (position, error) {
	lsnStr, idStr, _ := strings.Cut(token, positionSep)
	lsn, err := pglogrepl.ParseLSN(lsnStr)
	if err != nil {
		return position{}, faults.Errorf("parsing LSN of resume token '%s': %w", token, err)
	}
	id, err := eventid.Parse(idStr)
	if err != nil {
		return position{}, faults.Errorf("parsing event ID of resume token '%s': %w", token, err)
	}
	return position{lsn: lsn, eventID: id}, nil
}

func (p position) token() []byte {
	if p.eventID.IsZero() {
		return []byte(p.lsn.String())
	}
	return []byte(p.lsn.String() + positionSep + p.eventID.String())
}

// after reports whether p is further than other.
//
// The event ID comes first because, unlike the LSN, it is still comparable if the database is moved to another server.
func (p position) after(other position) bool {
	if c := p.eventID.Compare(other.eventID); c != 0 {
		return c > 0
	}
	return p.lsn > other.lsn
}

// advance moves the event ID forward. Events can commit out of the order of their IDs, so it never moves back.
func (p *position) advance(id eventid.EventID) {
	if id.Compare(p.eventID) > 0 {
		p.eventID = id
	}
}

// createSlot creates the replication slot after forwarding the stored events that it will not deliver.
//
// A slot only delivers the transactions that commit after its creation. The ones before it are read from the events
// table, in the snapshot exported by the creation of the slot, so that every event is either in the snapshot or in the slot.
//
// The slot is a temporary one until all of those events are forwarded. If the feed stops before that, there is still
// no permanent slot, and the next run forwards the remaining events.
func (f *Feed[K, PK]) createSlot(ctx context.Context, conn *pgconn.PgConn, slotName string, pos *position, b *backoff.ExponentialBackOff) error {
	suffix := make([]byte, 8)
	if _, err := rand.Read(suffix); err != nil {
		return faults.Wrap(err)
	}
	// slot names are unique in the server. The prefix keeps it apart from the slots of the feeds.
	tmpSlot := "backfill_" + hex.EncodeToString(suffix)

	slot, err := pglogrepl.CreateReplicationSlot(ctx, conn, tmpSlot, outputPlugin, pglogrepl.CreateReplicationSlotOptions{Temporary: true})
	if err != nil {
		return faults.Errorf("creating temporary replication slot: %w", err)
	}
	lsn, err := pglogrepl.ParseLSN(slot.ConsistentPoint)
	if err != nil {
		return faults.Errorf("parsing consistent point '%s': %w", slot.ConsistentPoint, err)
	}

	// The snapshot is only valid while nothing else is executed in conn.
	if err := f.backfill(ctx, slot.SnapshotName, slotName, pos, b); err != nil {
		return faults.Errorf("forwarding the events stored before slot '%s': %w", slotName, err)
	}

	sql := fmt.Sprintf("SELECT pg_copy_logical_replication_slot('%s', '%s', false)", tmpSlot, slotName)
	if _, err := conn.Exec(ctx, sql).ReadAll(); err != nil {
		return faults.Errorf("creating replication slot '%s': %w", slotName, err)
	}
	pos.lsn = lsn

	if err := pglogrepl.DropReplicationSlot(ctx, conn, tmpSlot, pglogrepl.DropReplicationSlotOptions{}); err != nil {
		return faults.Errorf("dropping temporary replication slot: %w", err)
	}
	return nil
}

// backfill forwards the events in the snapshot that were not forwarded yet, keeping the position up to date.
func (f *Feed[K, PK]) backfill(ctx context.Context, snapshot, slotName string, pos *position, b *backoff.ExponentialBackOff) error {
	cfg, err := pgx.ParseConfig(f.dburl)
	if err != nil {
		return faults.Errorf("parsing connection string: %w", err)
	}
	// a regular connection
	delete(cfg.RuntimeParams, "replication")
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return faults.Errorf("connecting to read the stored events: %w", err)
	}
	defer conn.Close(context.Background())

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return faults.Wrap(err)
	}
	defer tx.Rollback(context.Background()) //nolint:errcheck

	// it does not accept bind variables. The name comes from the server.
	if _, err := tx.Exec(ctx, fmt.Sprintf("SET TRANSACTION SNAPSHOT '%s'", snapshot)); err != nil {
		return faults.Errorf("importing snapshot: %w", err)
	}

	// Transactions can commit out of the order of their event IDs, so it starts a bit before the last one.
	after := pos.eventID
	if !after.IsZero() {
		after = after.OffsetTime(-f.safetyMargin)
	} else if !f.startTime.IsZero() {
		after = eventid.TimeOnly(f.startTime)
	}
	slog.InfoContext(ctx, "Replication slot not found. Forwarding the stored events before creating it",
		"slot", slotName, "eventsTable", f.eventsTable, "after", after.String())

	rows, err := tx.Query(ctx, fmt.Sprintf("SELECT * FROM %s WHERE id > $1 AND migration = 0 ORDER BY id ASC", f.eventsTable), after.String())
	if err != nil {
		return faults.Errorf("querying events: %w", err)
	}
	defer rows.Close()

	count := 0
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return faults.Errorf("reading event: %w", err)
		}
		values := make(map[string]any, len(vals))
		for i, fd := range rows.FieldDescriptions() {
			values[fd.Name] = vals[i]
		}
		event, err := f.valuesToEvent(values)
		if err != nil {
			return faults.Wrap(backoff.Permanent(err))
		}
		if !f.accepts(event) {
			continue
		}

		next := *pos
		next.advance(event.ID)
		if err := f.sinker.Sink(context.Background(), event, sink.Meta{ResumeToken: next.token()}); err != nil {
			return faults.Wrap(backoff.Permanent(err))
		}
		*pos = next
		count++
		// it can take a long time, which does not count as time spent retrying
		b.Reset()

		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	if err := rows.Err(); err != nil {
		return faults.Errorf("reading events: %w", err)
	}

	slog.InfoContext(ctx, "Stored events forwarded", "slot", slotName, "count", count)
	return nil
}
