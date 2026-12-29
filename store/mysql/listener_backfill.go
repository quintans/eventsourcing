package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/go-mysql-org/go-mysql/mysql"
	driver "github.com/go-sql-driver/mysql"
	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/store"
)

const (
	resumeTokenSep   = ":"
	resumeTokenIDSep = ";"

	defaultSafetyMargin = time.Minute
	backfillBatchSize   = 500
	// backfillLockWait is how long, in seconds, the server waits for an event that is being saved, before the feed logs it and tries again.
	backfillLockWait = 5

	syntaxError     = 1064
	lockWaitTimeout = 1205
	// binlogReadError is the error of the server when it cannot send the binlog from the requested position.
	binlogReadError = 1236
)

// position is where the feed is. It is saved as the resume token.
type position struct {
	// binlog is the end of the last transaction that was completely forwarded.
	// It has no name while the stored events are being forwarded.
	binlog mysql.Position
	// eventID is the highest ID of the events forwarded so far. If the server no longer has the binlog position,
	// this tells which of the stored events are missing. It is zero in the tokens of older releases.
	eventID eventid.EventID
}

func parsePosition(token string) (position, error) {
	if token == "" {
		return position{}, nil
	}

	binlogStr, idStr, _ := strings.Cut(token, resumeTokenIDSep)
	id, err := eventid.Parse(idStr)
	if err != nil {
		return position{}, faults.Errorf("parsing event ID of resume token '%s': %w", token, err)
	}
	p := position{eventID: id}
	if binlogStr == "" {
		return p, nil
	}

	s := strings.Split(binlogStr, resumeTokenSep)
	if len(s) != 2 {
		return position{}, faults.Errorf("invalid resume token '%s': expecting <binlog file>%s<position>%s<event ID>", token, resumeTokenSep, resumeTokenIDSep)
	}
	pos, err := strconv.ParseUint(s[1], 10, 32)
	if err != nil {
		return position{}, faults.Errorf("unable to parse '%s' as uint32: %w", s[1], err)
	}
	p.binlog = mysql.Position{Name: s[0], Pos: uint32(pos)}
	return p, nil
}

func (p position) token() []byte {
	var token string
	if p.binlog.Name != "" {
		token = p.binlog.Name + resumeTokenSep + strconv.FormatUint(uint64(p.binlog.Pos), 10)
	}
	if !p.eventID.IsZero() {
		token += resumeTokenIDSep + p.eventID.String()
	}
	return []byte(token)
}

// after reports whether p is further than other.
//
// The event ID comes first because, unlike the binlog position, it is still comparable if the binlog is reset.
func (p position) after(other position) bool {
	if c := p.eventID.Compare(other.eventID); c != 0 {
		return c > 0
	}
	return p.binlog.Compare(other.binlog) > 0
}

// advance moves the event ID forward. Events can commit out of the order of their IDs, so it never moves back.
func (p *position) advance(id eventid.EventID) {
	if id.Compare(p.eventID) > 0 {
		p.eventID = id
	}
}

// backfill forwards the stored events that the binlog may no longer have.
//
// The binlog is then read from the position it had before the events table was read. Every event is in the table, in the
// binlog after that position, or in both:
//
//   - The server writes a transaction to the binlog before other sessions can see it, so an event can be before the
//     position and still be invisible. By then its row is inserted and locked. Reading uncommitted data finds its ID,
//     to know how far to read, and the locking reads wait for it to be committed.
//   - An event committed after the position, but before being read, is in both. These are in forwarded, for the feed
//     to skip them in the binlog.
//
// It does not read past the events that existed at the start. Otherwise it could forward an event ahead of
// an older one of the same aggregate, that was saved after the backfill went through its ID.
//
// It does not use a long transaction, nor does it block the insertion of events.
type backfill struct {
	// binlog is where to read the binlog from, when all the stored events are forwarded.
	binlog mysql.Position
	// cursor is the ID of the last event that was read.
	cursor eventid.EventID
	// until is the ID of the last event to read.
	until eventid.EventID
	count int
}

// runBackfill forwards the stored events that were not forwarded yet, keeping the position up to date.
// If it fails, bf has what is needed to continue.
func (f *Feed[K, PK]) runBackfill(ctx context.Context, bf *backfill, h *binlogHandler[K, PK]) error {
	db, err := f.openDB()
	if err != nil {
		return err
	}
	defer db.Close()
	// the settings are for the session
	conn, err := db.Conn(ctx)
	if err != nil {
		return faults.Errorf("connecting to read the stored events: %w", err)
	}
	defer conn.Close()

	if bf.binlog.Name == "" {
		if err := f.startBackfill(ctx, conn, bf, h); err != nil {
			return err
		}
	}

	for _, s := range []string{
		// so that the locking reads do not lock the gaps between the events, blocking inserts
		"SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
		fmt.Sprintf("SET SESSION innodb_lock_wait_timeout = %d", backfillLockWait),
	} {
		if _, err := conn.ExecContext(ctx, s); err != nil {
			return faults.Errorf("executing '%s': %w", s, err)
		}
	}

	// The last event is only forwarded when it is known to be the last, because its token has the binlog position.
	// Until then, the tokens have no position, so that an interrupted backfill continues in the next run.
	var last *eventsourcing.Event[K]
	forward := func(event *eventsourcing.Event[K], binlog mysql.Position) error {
		next := position{binlog: binlog, eventID: h.pos.eventID}
		next.advance(event.ID)
		if err := f.sinker.Sink(context.Background(), event, sink.Meta{ResumeToken: next.token()}); err != nil {
			return faults.Wrap(backoff.Permanent(err))
		}
		h.pos = next
		bf.cursor = event.ID
		if event.ID.Compare(h.forwardedAfter) > 0 {
			h.forwarded[event.ID] = struct{}{}
		}
		bf.count++
		return nil
	}

	cursor := bf.cursor
	for {
		events, err := f.storedEvents(ctx, conn, cursor, bf.until)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if isLockWait(err) || isDeadlock(err) {
			f.logger.Warn("Waiting for a transaction that is changing events", "after", cursor.String(), "error", err)
			h.backoff.Reset()
			continue
		}
		if err != nil {
			return err
		}
		// it can take a long time, which does not count as time spent retrying
		h.backoff.Reset()

		for _, event := range events {
			cursor = event.ID
			if !h.accepts(event) {
				continue
			}
			if last != nil {
				if err := forward(last, mysql.Position{}); err != nil {
					return err
				}
				h.backoff.Reset()
			}
			last = event
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
		if len(events) < backfillBatchSize {
			break
		}
	}
	if last != nil {
		if err := forward(last, bf.binlog); err != nil {
			return err
		}
	}
	h.pos.binlog = bf.binlog

	f.logger.Info("Stored events forwarded", "count", bf.count)
	return nil
}

func (f *Feed[K, PK]) startBackfill(ctx context.Context, conn *sql.Conn, bf *backfill, h *binlogHandler[K, PK]) error {
	// the order matters: every event before this position must be found by the next query
	binlog, err := currentBinlogPosition(ctx, conn)
	if err != nil {
		return err
	}

	if _, err := conn.ExecContext(ctx, "SET SESSION TRANSACTION ISOLATION LEVEL READ UNCOMMITTED"); err != nil {
		return faults.Errorf("setting the isolation level: %w", err)
	}
	var until eventid.EventID
	err = conn.QueryRowContext(ctx, fmt.Sprintf("SELECT id FROM %s ORDER BY id DESC LIMIT 1", f.eventsTable)).Scan(&until)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return faults.Errorf("getting the last event: %w", err)
	}

	// Transactions can commit out of the order of their event IDs, so it starts a bit before the last one.
	after := h.pos.eventID
	if !after.IsZero() {
		after = after.OffsetTime(-f.safetyMargin)
	} else if !f.startTime.IsZero() {
		after = eventid.TimeOnly(f.startTime)
	}
	*bf = backfill{binlog: binlog, cursor: after, until: until}
	// Only the events being saved at this moment can also be in the binlog after the position. The margin is for the ones
	// that take long to commit. If it is not enough, they are forwarded twice.
	h.forwardedAfter = eventid.TimeOnly(time.Now().Add(-max(f.safetyMargin, defaultSafetyMargin)))
	h.forwarded = map[eventid.EventID]struct{}{}

	f.logger.Info("Forwarding the stored events before reading the binlog",
		"eventsTable", f.eventsTable, "after", after.String(), "until", until.String(), "binlog", binlog)
	return nil
}

func (f *Feed[K, PK]) openDB() (*sql.DB, error) {
	cfg := driver.NewConfig()
	cfg.Net = "tcp"
	cfg.Addr = net.JoinHostPort(f.config.Host, strconv.Itoa(f.config.Port))
	cfg.User = f.config.Username
	cfg.Passwd = f.config.Password
	cfg.DBName = f.config.Database
	cfg.ParseTime = true
	connector, err := driver.NewConnector(cfg)
	if err != nil {
		return nil, faults.Wrap(err)
	}
	return sql.OpenDB(connector), nil
}

func isLockWait(err error) bool {
	var me *driver.MySQLError
	return errors.As(err, &me) && me.Number == lockWaitTimeout
}

// storedEvents returns the next batch of events, waiting for the ones that are being saved.
func (f *Feed[K, PK]) storedEvents(ctx context.Context, conn *sql.Conn, after, until eventid.EventID) ([]*eventsourcing.Event[K], error) {
	// MariaDB does not have FOR SHARE
	query := fmt.Sprintf("SELECT * FROM %s WHERE id > ? AND id <= ? AND migration = 0 ORDER BY id ASC LIMIT %d LOCK IN SHARE MODE", f.eventsTable, backfillBatchSize)
	rows, err := conn.QueryContext(ctx, query, after.String(), until.String())
	if err != nil {
		return nil, faults.Errorf("querying events: %w", err)
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return nil, faults.Wrap(err)
	}
	var events []*eventsourcing.Event[K]
	for rows.Next() {
		event, err := scanEvent[K, PK](rows, columns)
		if err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, faults.Errorf("reading events: %w", err)
	}
	return events, nil
}

func scanEvent[K eventsourcing.ID, PK eventsourcing.IDPt[K]](rows *sql.Rows, columns []string) (*eventsourcing.Event[K], error) {
	event := &eventsourcing.Event[K]{Discriminator: eventsourcing.Discriminator{}}
	var aggregateID string
	var hash int32
	var meta []byte
	discriminators := map[string]*sql.NullString{}

	dest := make([]any, len(columns))
	for i, name := range columns {
		switch name {
		case "id":
			dest[i] = &event.ID
		case "aggregate_id":
			dest[i] = &aggregateID
		case "aggregate_id_hash":
			dest[i] = &hash
		case "aggregate_version":
			dest[i] = &event.AggregateVersion
		case "aggregate_kind":
			dest[i] = &event.AggregateKind
		case "kind":
			dest[i] = &event.Kind
		case "body":
			dest[i] = &event.Body
		case "created_at":
			dest[i] = &event.CreatedAt
		case "migrated":
			dest[i] = &event.Migrated
		case store.MetadataColumn:
			dest[i] = &meta
		default:
			if key, ok := strings.CutPrefix(name, store.DiscriminatorColumnPrefix); ok {
				value := &sql.NullString{}
				discriminators[key] = value
				dest[i] = value
			} else {
				dest[i] = new(any)
			}
		}
	}
	if err := rows.Scan(dest...); err != nil {
		return nil, faults.Errorf("reading event: %w", err)
	}

	event.AggregateIDHash = uint32(hash)
	id := PK(new(K))
	if err := id.UnmarshalText([]byte(aggregateID)); err != nil {
		return nil, faults.Errorf("unmarshaling id '%s': %w", aggregateID, err)
	}
	event.AggregateID = *id
	for key, value := range discriminators {
		if value.Valid {
			event.Discriminator[key] = value.String
		}
	}
	var err error
	event.Metadata, err = store.DecodeMetadata(meta)
	if err != nil {
		return nil, faults.Errorf("event '%s': %w", event.ID, err)
	}
	return event, nil
}

// currentBinlogPosition returns the end of the binlog.
func currentBinlogPosition(ctx context.Context, conn *sql.Conn) (mysql.Position, error) {
	rows, err := queryStrings(ctx, conn, "SHOW MASTER STATUS")
	var me *driver.MySQLError
	if errors.As(err, &me) && me.Number == syntaxError {
		// MySQL 8.4 removed the other one
		rows, err = queryStrings(ctx, conn, "SHOW BINARY LOG STATUS")
	}
	if err != nil {
		return mysql.Position{}, faults.Errorf("getting the binlog position: %w", err)
	}
	if len(rows) == 0 || len(rows[0]) < 2 {
		return mysql.Position{}, faults.New("the server has no binlog position. Is the binary log enabled?")
	}
	pos, err := strconv.ParseUint(rows[0][1], 10, 32)
	if err != nil {
		return mysql.Position{}, faults.Errorf("parsing binlog position '%s': %w", rows[0][1], err)
	}
	return mysql.Position{Name: rows[0][0], Pos: uint32(pos)}, nil
}

func isBinlogReadError(err error) bool {
	var me *mysql.MyError
	return errors.As(err, &me) && me.Code == binlogReadError
}

// hasBinlogPosition reports whether the server still has the position.
func (f *Feed[K, PK]) hasBinlogPosition(ctx context.Context, pos mysql.Position) (bool, error) {
	db, err := f.openDB()
	if err != nil {
		return false, err
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		return false, faults.Wrap(err)
	}
	defer conn.Close()

	logs, err := queryStrings(ctx, conn, "SHOW BINARY LOGS")
	if err != nil {
		return false, faults.Errorf("listing the binlog files: %w", err)
	}
	for _, l := range logs {
		if len(l) < 2 || l[0] != pos.Name {
			continue
		}
		size, err := strconv.ParseUint(l[1], 10, 64)
		if err != nil {
			return false, faults.Errorf("parsing the size of binlog file '%s': %w", l[0], err)
		}
		return uint64(pos.Pos) <= size, nil
	}
	return false, nil
}

// queryStrings is for the statements whose columns depend on the version of the server.
func queryStrings(ctx context.Context, conn *sql.Conn, query string) ([][]string, error) {
	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		return nil, faults.Wrap(err)
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return nil, faults.Wrap(err)
	}
	var out [][]string
	for rows.Next() {
		values := make([]sql.NullString, len(columns))
		dest := make([]any, len(columns))
		for i := range values {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, faults.Wrap(err)
		}
		row := make([]string, len(columns))
		for i, v := range values {
			row[i] = v.String
		}
		out = append(out, row)
	}
	return out, faults.Wrap(rows.Err())
}
