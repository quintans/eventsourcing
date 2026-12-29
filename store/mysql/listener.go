package mysql

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-mysql-org/go-mysql/schema"
	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/encoding"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/store"
)

type Feed[K eventsourcing.ID, PK eventsourcing.IDPt[K]] struct {
	logger                *slog.Logger
	config                DBConfig
	eventsTable           string
	flavour               string
	backoffMaxElapsedTime time.Duration
	safetyMargin          time.Duration
	startTime             time.Time
	sinker                sink.Sinker[K]
	filter                *store.Filter
}

type FeedOption[K eventsourcing.ID, PK eventsourcing.IDPt[K]] func(*Feed[K, PK])

func WithFeedEventsTable[K eventsourcing.ID, PK eventsourcing.IDPt[K]](eventsCollection string) FeedOption[K, PK] {
	return func(p *Feed[K, PK]) {
		p.eventsTable = eventsCollection
	}
}

func WithFlavour[K eventsourcing.ID, PK eventsourcing.IDPt[K]](flavour string) FeedOption[K, PK] {
	return func(p *Feed[K, PK]) {
		p.flavour = flavour
	}
}

func WithBackoffMaxElapsedTime[K eventsourcing.ID, PK eventsourcing.IDPt[K]](duration time.Duration) FeedOption[K, PK] {
	return func(p *Feed[K, PK]) {
		p.backoffMaxElapsedTime = duration
	}
}

// WithFeedSafetyMargin sets how far before the last forwarded event the feed starts reading the stored events,
// when the server no longer has its position in the binlog. The default is one minute.
//
// Events do not commit in the order of their IDs. One that took longer than this to commit can be missed
// if the position is lost. The events inside the margin are forwarded again.
func WithFeedSafetyMargin[K eventsourcing.ID, PK eventsourcing.IDPt[K]](margin time.Duration) FeedOption[K, PK] {
	return func(p *Feed[K, PK]) {
		p.safetyMargin = margin
	}
}

// WithFeedStartTime sets the time from which the stored events are forwarded by a new feed, which has no resume token.
// The default is to forward all of them. The events that are saved after the feed starts are always forwarded.
//
// Use a fixed time, such as the one of the deployment. Until the first event is forwarded there is no resume token,
// so with the current time, the events saved while the feed is stopped would be missed.
func WithFeedStartTime[K eventsourcing.ID, PK eventsourcing.IDPt[K]](start time.Time) FeedOption[K, PK] {
	return func(p *Feed[K, PK]) {
		p.startTime = start
	}
}

func WithFilter[K eventsourcing.ID, PK eventsourcing.IDPt[K]](filter *store.Filter) FeedOption[K, PK] {
	return func(p *Feed[K, PK]) {
		p.filter = filter
	}
}

type DBConfig struct {
	Database string
	Host     string
	Port     int
	Username string
	Password string
}

// NewFeed creates a feed that reads the binlog.
//
// If it has no position in the binlog, because it is the first run, or if the server no longer has it,
// the feed first forwards the stored events that were not forwarded yet. For that, the user of the connection
// must be able to select from the events table, besides having the replication privileges
// (REPLICATION SLAVE and REPLICATION CLIENT).
func NewFeed[K eventsourcing.ID, PK eventsourcing.IDPt[K]](logger *slog.Logger, config DBConfig, sinker sink.Sinker[K], opts ...FeedOption[K, PK]) (*Feed[K, PK], error) {
	feed := &Feed[K, PK]{
		logger:                logger.With("feed", "mysql"),
		config:                config,
		eventsTable:           "events",
		flavour:               "mariadb",
		backoffMaxElapsedTime: 10 * time.Second,
		safetyMargin:          defaultSafetyMargin,
		sinker:                sinker,
	}
	for _, o := range opts {
		o(feed)
	}
	if config.Database == "" {
		return nil, faults.New("the database of the events table is missing")
	}
	if feed.safetyMargin < 0 {
		return nil, faults.Errorf("the safety margin cannot be negative, got %s", feed.safetyMargin)
	}

	return feed, nil
}

func (f *Feed[K, PK]) Run(ctx context.Context) error {
	f.logger.Info("Starting Feed", "eventsTable", f.eventsTable)
	// the furthest position in all partitions
	var pos position
	err := f.sinker.ResumeTokens(ctx, func(resumeToken encoding.Base64) error {
		p, err := parsePosition(resumeToken.AsString())
		if err != nil {
			return faults.Wrap(err)
		}
		if p.after(pos) {
			pos = p
		}
		return nil
	})
	if err != nil {
		return err
	}

	// TODO should be configurable
	b := backoff.NewExponentialBackOff()
	b.MaxElapsedTime = f.backoffMaxElapsedTime

	// it only connects when it is used
	db, err := f.openDB()
	if err != nil {
		return err
	}
	defer db.Close()
	clock := &serverClock{db: db}

	blh := &binlogHandler[K, PK]{
		logger:  f.logger,
		sinker:  f.sinker,
		pos:     pos,
		backoff: b,
		filter:  f.filter,
		toStoreTime: func(t time.Time) (time.Time, error) {
			return clock.convert(ctx, t)
		},
	}

	// the canal being run, so that it can be closed when the context is done
	var mu sync.Mutex
	var current *canal.Canal
	stop := context.AfterFunc(ctx, func() {
		f.logger.Info("closing canal on context cancel...")
		mu.Lock()
		defer mu.Unlock()
		if current != nil {
			current.Close()
			current = nil
		}
	})
	defer stop()

	// the backfill being run, so that a retry continues it
	var bf backfill

	return backoff.Retry(func() error {
		// A canal cannot be run again once it stops, so every attempt has its own,
		// resuming after the last transaction that the previous one went through.

		// drop the rows of a transaction that was interrupted. They will be read again.
		blh.events = nil

		if blh.pos.binlog.Name == "" {
			if err := f.runBackfill(ctx, &bf, blh); err != nil {
				// shutting down
				if ctx.Err() != nil {
					return nil
				}
				return faults.Errorf("forwarding the stored events: %w", err)
			}
			bf = backfill{}
		}

		// some servers write the names to the binlog in lower case, whatever the ones in the configuration are
		var lowerCase int
		if err := db.QueryRowContext(ctx, "SELECT @@lower_case_table_names").Scan(&lowerCase); err != nil {
			// shutting down
			if ctx.Err() != nil {
				return nil
			}
			return faults.Errorf("getting how the server compares the names of the tables: %w", err)
		}

		c, err := f.newCanal(tableFilter(f.config.Database, f.eventsTable, lowerCase != 0))
		if err != nil {
			return err
		}
		c.SetEventHandler(blh)

		mu.Lock()
		if ctx.Err() != nil {
			mu.Unlock()
			c.Close()
			return nil
		}
		current = c
		mu.Unlock()

		from := blh.pos.binlog
		f.logger.Info("Starting feeding", "from", from)
		err = c.RunFrom(from)

		// The position only moves at the end of a transaction, after its events were delivered.
		// It also covers the transactions without events for this feed.
		if synced := c.SyncedPosition(); synced.Name != "" && synced.Compare(blh.pos.binlog) > 0 {
			blh.pos.binlog = synced
		}

		mu.Lock()
		if current == c {
			c.Close()
			current = nil
		}
		mu.Unlock()

		// shutting down
		if ctx.Err() != nil {
			return nil
		}
		if isBinlogReadError(err) {
			// There are other reasons for this error, that forwarding the stored events would not fix.
			found, er := f.hasBinlogPosition(ctx, blh.pos.binlog)
			if er != nil {
				return faults.Errorf("checking if the server has the binlog position %s: %w", blh.pos.binlog, errors.Join(er, err))
			}
			if !found {
				f.logger.Warn("The server no longer has the binlog position. The stored events will be forwarded", "position", blh.pos.binlog, "error", err)
				blh.pos.binlog = mysql.Position{}
			}
		}
		if err != nil {
			return faults.Wrap(err)
		}
		return faults.New("binlog sync stopped unexpectedly")
	}, b)
}

func (f *Feed[K, PK]) newCanal(tableRegex string) (*canal.Canal, error) {
	cfg := canal.NewDefaultConfig()
	buf := make([]byte, 4)
	_, err := rand.Read(buf)
	if err != nil {
		return nil, faults.Wrap(err)
	}
	cfg.ServerID = binary.LittleEndian.Uint32(buf)

	cfg.Addr = fmt.Sprintf("%s:%d", f.config.Host, f.config.Port)
	cfg.User = f.config.Username
	cfg.Password = f.config.Password
	cfg.HeartbeatPeriod = 200 * time.Millisecond
	cfg.ReadTimeout = 300 * time.Millisecond
	cfg.Flavor = f.flavour
	cfg.Dump.ExecutionPath = ""
	// the default is the time zone of this process
	cfg.TimestampStringLocation = time.UTC
	// The syncer tries once to recover a broken connection. If it cannot, the feed takes over,
	// with its backoff, and gives up when the backoff is exhausted, instead of silently retrying forever.
	cfg.MaxReconnectAttempts = 1
	// cfg.Dump.Where = `"id='0'"`

	cfg.IncludeTableRegex = []string{tableRegex}

	c, err := canal.NewCanal(cfg)
	return c, faults.Wrap(err)
}

// tableFilter returns the regular expression that only matches the table, as <database>.<table>.
func tableFilter(database, table string, ignoreCase bool) string {
	filter := "^" + regexp.QuoteMeta(database+"."+table) + "$"
	if ignoreCase {
		filter = "(?i)" + filter
	}
	return filter
}

type binlogHandler[K eventsourcing.ID, PK eventsourcing.IDPt[K]] struct {
	canal.DummyEventHandler // Dummy handler from external lib
	logger                  *slog.Logger
	events                  []*eventsourcing.Event[K]
	sinker                  sink.Sinker[K]
	// pos is the position of the last transaction that was completely forwarded
	pos     position
	backoff *backoff.ExponentialBackOff
	filter  *store.Filter
	// toStoreTime converts a time in the binlog to the one that the store returns
	toStoreTime func(time.Time) (time.Time, error)
	// forwarded has the stored events, newer than forwardedAfter, that were forwarded by the backfill.
	// They are skipped if they are also in the binlog.
	forwarded      map[eventid.EventID]struct{}
	forwardedAfter eventid.EventID
}

func (h *binlogHandler[K, PK]) OnRow(e *canal.RowsEvent) (err error) {
	if e.Action != canal.InsertAction {
		return nil
	}

	// a row that cannot be read must stop the feed, otherwise the event would be silently lost
	defer func() {
		if r := recover(); r != nil {
			h.logger.Error("panic", "recover", r, "stack", string(debug.Stack()))
			err = faults.Wrap(backoff.Permanent(fmt.Errorf("reading binlog row: %v", r)))
		}
	}()

	columns := e.Table.Columns

	// base value for canal.InsertAction
	for i := 0; i < len(e.Rows); i++ {
		// Columns are added at the end of the table. A row from before that has fewer columns than the table.
		r := rec{row: e.Rows[i], cols: columns[:min(len(columns), len(e.Rows[i]))]}
		id, err := eventid.Parse(r.getAsString("id"))
		if err != nil {
			return faults.Wrap(err)
		}

		aggID := PK(new(K))
		aggIDStr := r.getAsString("aggregate_id")
		err = aggID.UnmarshalText([]byte(aggIDStr))
		if err != nil {
			return faults.Errorf("unmarshaling id '%s': %w", aggIDStr, err)
		}
		// discriminator
		disc := eventsourcing.Discriminator{}
		for k, v := range r.cols {
			if r.row[k] == nil || !strings.HasPrefix(v.Name, store.DiscriminatorColumnPrefix) {
				continue
			}

			c, ok := r.row[k].(string)
			if !ok {
				return faults.Errorf("discriminator for column '%s' must be a string, got %T", v.Name, r.row[k])
			}
			disc[v.Name[len(store.DiscriminatorColumnPrefix):]] = c
		}
		meta, err := r.getAsMetadata()
		if err != nil {
			return faults.Errorf("event '%s': %w", id, err)
		}
		createdAt := r.getAsTimeDate("created_at")
		if !createdAt.IsZero() {
			createdAt, err = h.toStoreTime(createdAt)
			if err != nil {
				return faults.Errorf("event '%s': %w", id, err)
			}
		}
		event := &eventsourcing.Event[K]{
			ID:               id,
			AggregateID:      *aggID,
			AggregateIDHash:  r.getAsUint32("aggregate_id_hash"),
			AggregateVersion: r.getAsUint32("aggregate_version"),
			AggregateKind:    eventsourcing.Kind(r.getAsString("aggregate_kind")),
			Kind:             eventsourcing.Kind(r.getAsString("kind")),
			Body:             r.getStringAsBytes("body"),
			Discriminator:    disc,
			Metadata:         meta,
			CreatedAt:        createdAt,
			Migrated:         r.getAsBool("migrated"),
		}
		// we check the first because all the rows are for the same transaction,
		// therefore for the same aggregate
		if i == 0 {
			// check if the event is to be forwarded to the sinker
			if !h.accepts(event) {
				// we exit the loop because all rows are for the same aggregate
				return nil
			}
		}
		h.events = append(h.events, event)
	}

	return nil
}

// accepts check if the event is to be forwarded to the sinker
func (h *binlogHandler[K, PK]) accepts(event *eventsourcing.Event[K]) bool {
	if h.filter == nil {
		return true
	}

	if !h.filter.AcceptsSplit(event.AggregateIDHash) {
		return false
	}

	if len(h.filter.AggregateKinds) > 0 && !slices.Contains(h.filter.AggregateKinds, event.AggregateKind) {
		return false
	}

	for _, v := range h.filter.Discriminator {
		val := event.Discriminator[v.Key]
		if val == "" || !slices.Contains(v.Values, val) {
			return false
		}
	}

	return true
}

type rec struct {
	row  []any
	cols []schema.TableColumn
}

func (r *rec) getStringAsBytes(colName string) []byte {
	s := r.getAsString(colName)
	if s == "" {
		return nil
	}
	return []byte(s)
}

func (r *rec) getAsMetadata() (eventsourcing.Metadata, error) {
	// the type depends on the database, since in MariaDB a JSON column is a text one
	switch v := r.find(store.MetadataColumn).(type) {
	case nil:
		return nil, nil
	case string:
		return store.DecodeMetadata([]byte(v))
	case []byte:
		return store.DecodeMetadata(v)
	default:
		return nil, faults.Errorf("unexpected type %T in column '%s'", v, store.MetadataColumn)
	}
}

func (r *rec) getAsString(colName string) string {
	if o := r.find(colName); o != nil {
		return o.(string)
	}
	return ""
}

func (r *rec) getAsTimeDate(colName string) time.Time {
	if o := r.find(colName); o != nil {
		t, _ := time.Parse("2006-01-02 15:04:05", o.(string))

		return t
	}
	return time.Time{}
}

func (r *rec) getAsUint32(colName string) uint32 {
	if o := r.find(colName); o != nil {
		return uint32(o.(int32))
	}
	return 0
}

func (r *rec) getAsBool(colName string) bool {
	if o := r.find(colName); o != nil {
		return o.(int8) == 1
	}
	return false
}

func (r *rec) find(colName string) any {
	for k := range r.cols {
		v := r.cols[k]
		if v.Name == colName {
			return r.row[k]
		}
	}
	return nil
}

func (h *binlogHandler[K, PK]) String() string { return "binlogHandler" }

// OnPosSynced is called at the end of every transaction, and when the canal is closed, without a header.
func (h *binlogHandler[K, PK]) OnPosSynced(header *replication.EventHeader, _ mysql.Position, _ mysql.GTIDSet, _ bool) error {
	// The feed is making progress, so the next failure starts a new series of retries.
	// Otherwise the time the feed was healthy would count as time spent retrying.
	if header != nil {
		h.backoff.Reset()
	}
	return nil
}

func (h *binlogHandler[K, PK]) OnXID(_ *replication.EventHeader, xid mysql.Position) error {
	events := make([]*eventsourcing.Event[K], 0, len(h.events))
	for _, event := range h.events {
		if _, ok := h.forwarded[event.ID]; ok {
			// it is only once in the binlog
			delete(h.forwarded, event.ID)
			continue
		}
		events = append(events, event)
	}
	h.events = nil

	next := position{binlog: xid, eventID: h.pos.eventID}
	for _, event := range events {
		next.advance(event.ID)
	}
	for k, event := range events {
		// only the last event of the transaction moves the resume position
		token := h.pos
		if k == len(events)-1 {
			token = next
		}
		err := h.sinker.Sink(context.Background(), event, sink.Meta{ResumeToken: token.token()})
		if err != nil {
			return faults.Wrap(backoff.Permanent(err))
		}
	}
	h.pos = next

	if len(events) > 0 {
		h.backoff.Reset()
	}
	return nil
}
