package postgresql

import (
	"context"
	"fmt"
	"log"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/encoding"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/sqlstore"
)

const (
	defaultSlotName     = "events_pub"
	defaultSafetyMargin = time.Minute
	outputPlugin        = "pgoutput"
)

type FeedOption[K eventsourcing.ID, PK eventsourcing.IDPt[K]] func(*Feed[K, PK])

func WithFeedEventsTable[K eventsourcing.ID, PK eventsourcing.IDPt[K]](eventsTable string) FeedOption[K, PK] {
	return func(p *Feed[K, PK]) {
		p.eventsTable = eventsTable
		p.publicationName = fmt.Sprintf("%s_pub", eventsTable)
	}
}

// WithFeedSafetyMargin sets how far before the last forwarded event the feed starts reading the stored events,
// when its replication slot is missing. The default is one minute.
//
// Events do not commit in the order of their IDs. One that took longer than this to commit can be missed
// if the slot is lost. The events inside the margin are forwarded again.
func WithFeedSafetyMargin[K eventsourcing.ID, PK eventsourcing.IDPt[K]](margin time.Duration) FeedOption[K, PK] {
	return func(p *Feed[K, PK]) {
		p.safetyMargin = margin
	}
}

func WithFeedBackoffMaxElapsedTime[K eventsourcing.ID, PK eventsourcing.IDPt[K]](duration time.Duration) FeedOption[K, PK] {
	return func(p *Feed[K, PK]) {
		p.backoffMaxElapsedTime = duration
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

func WithFeedFilter[K eventsourcing.ID, PK eventsourcing.IDPt[K]](filter *store.Filter) FeedOption[K, PK] {
	return func(p *Feed[K, PK]) {
		p.filter = filter
	}
}

type Feed[K eventsourcing.ID, PK eventsourcing.IDPt[K]] struct {
	dburl                 string
	eventsTable           string
	publicationName       string
	slotIndex             int
	totalSlots            int
	backoffMaxElapsedTime time.Duration
	safetyMargin          time.Duration
	startTime             time.Time
	sinker                sink.Sinker[K]
	filter                *store.Filter
}

// NewFeed creates a new Postgresql 12+ logic replication feed.
//
// If its replication slot does not exist, because it is the first run or because the slot was dropped,
// the feed forwards the stored events that were not forwarded yet, and then creates the slot. For that,
// the user of the connection must be able to select from the events table, and the server needs one more free slot.
//
// slotIndex is the index of this feed in a group of feeds. Its value should be between 1 and totalSlots.
// slotIndex=1 has a special maintenance behaviour of dropping any slot above totalSlots.
func NewFeed[K eventsourcing.ID, PK eventsourcing.IDPt[K]](connString string, slotIndex, totalSlots int, sinker sink.Sinker[K], options ...FeedOption[K, PK]) (Feed[K, PK], error) {
	if slotIndex < 1 || slotIndex > totalSlots {
		return Feed[K, PK]{}, faults.Errorf("slotIndex must be between 1 and %d, got %d", totalSlots, slotIndex)
	}
	f := Feed[K, PK]{
		dburl:                 connString,
		eventsTable:           sqlstore.DefaultEventsTable,
		publicationName:       defaultSlotName,
		slotIndex:             slotIndex,
		totalSlots:            totalSlots,
		backoffMaxElapsedTime: 10 * time.Second,
		safetyMargin:          defaultSafetyMargin,
		sinker:                sinker,
	}

	for _, o := range options {
		o(&f)
	}
	if f.safetyMargin < 0 {
		return Feed[K, PK]{}, faults.Errorf("the safety margin cannot be negative, got %s", f.safetyMargin)
	}

	return f, nil
}

// Run listens to replication logs and pushes them to sinker.
//
// The events of a transaction are forwarded when the transaction commits. The resume token is the end of the last
// transaction that was completely forwarded, so, after a restart, PostgreSQL sends again every transaction committed
// after that point, whatever the position of its changes in the log. A transaction interrupted halfway is sent again
// from its first event.
//
// If the connection is lost, it reconnects and resumes, until the backoff is exhausted.
//
// https://github.com/jackc/pglogrepl/blob/master/example/pglogrepl_demo/main.go
func (f *Feed[K, PK]) Run(ctx context.Context) error {
	var pos position
	err := f.sinker.ResumeTokens(ctx, func(resumeToken encoding.Base64) error {
		p, err := parsePosition(resumeToken.AsString())
		if err != nil {
			return err
		}

		// looking for the furthest position in all partitions.
		// Sending a message to partitions is done synchronously and in order, so we should start from the last successful sent message.
		if p.after(pos) {
			pos = p
		}
		return nil
	})
	if err != nil {
		return faults.Wrap(err)
	}

	b := backoff.NewExponentialBackOff()
	b.MaxElapsedTime = f.backoffMaxElapsedTime

	return backoff.Retry(func() error {
		err := f.stream(ctx, &pos, b)
		if err != nil && ctx.Err() != nil {
			return backoff.Permanent(err)
		}
		return err
	}, b)
}

// stream connects and forwards the transactions committed after pos, keeping it up to date.
func (f *Feed[K, PK]) stream(ctx context.Context, pos *position, b *backoff.ExponentialBackOff) error {
	conn, err := pgconn.Connect(ctx, f.dburl)
	if err != nil {
		return faults.Errorf("failed to connect to PostgreSQL server: %w", err)
	}
	defer conn.Close(context.Background())

	listSlots, err := f.listReplicationSlot(ctx, conn)
	if err != nil {
		return faults.Errorf("listReplicationSlot failed: %w", err)
	}
	if err = f.dropSlotsInExcess(ctx, conn, listSlots); err != nil {
		return faults.Errorf("dropSlotsInExcess failed: %w", err)
	}

	slotName := f.publicationName + "_" + strconv.Itoa(f.slotIndex)
	if !listSlots[slotName] {
		if err = f.createSlot(ctx, conn, slotName, pos, b); err != nil {
			return err
		}
	}

	pluginArguments := []string{"proto_version '1'", fmt.Sprintf("publication_names '%s'", f.publicationName)}
	if err = pglogrepl.StartReplication(ctx, conn, slotName, pos.lsn, pglogrepl.StartReplicationOptions{PluginArgs: pluginArguments}); err != nil {
		return faults.Errorf("StartReplication failed: %w", err)
	}

	standbyMessageTimeout := time.Second * 10
	nextStandbyMessageDeadline := time.Now().Add(standbyMessageTimeout)

	relations := map[uint32]*pglogrepl.RelationMessageV2{}
	typeMap := pgtype.NewMap()
	inStream := false
	// the events of the transaction being received
	var events []*eventsourcing.Event[K]
	inTx := false

	for {
		if time.Now().After(nextStandbyMessageDeadline) {
			err = pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{WALWritePosition: pos.lsn})
			if err != nil {
				return faults.Errorf("SendStandbyStatusUpdate failed: %w", err)
			}
			nextStandbyMessageDeadline = time.Now().Add(standbyMessageTimeout)
		}

		ctx2, cancel := context.WithDeadline(ctx, nextStandbyMessageDeadline)
		msg, err := conn.ReceiveMessage(ctx2)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return backoff.Permanent(ctx.Err())
			}
			if pgconn.Timeout(err) {
				continue
			}
			return faults.Errorf("ReceiveMessage failed: %w", err)
		}

		switch msg := msg.(type) {
		case *pgproto3.ErrorResponse:
			return faults.Errorf("replication failed: %s (%s)", msg.Message, msg.Code)
		case *pgproto3.CopyData:
			switch msg.Data[0] {
			case pglogrepl.PrimaryKeepaliveMessageByteID:
				pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(msg.Data[1:])
				if err != nil {
					return faults.Errorf("ParsePrimaryKeepaliveMessage failed: %w", backoff.Permanent(err))
				}

				// Outside of a transaction there is nothing pending up to the position of the server,
				// so we can acknowledge it, letting the server discard its log.
				if !inTx && pkm.ServerWALEnd > pos.lsn {
					pos.lsn = pkm.ServerWALEnd
				}

				if pkm.ReplyRequested {
					nextStandbyMessageDeadline = time.Time{}
				}

			case pglogrepl.XLogDataByteID:
				xld, err := pglogrepl.ParseXLogData(msg.Data[1:])
				if err != nil {
					return faults.Errorf("ParseXLogData failed: %w", backoff.Permanent(err))
				}

				logicalMsg, err := pglogrepl.ParseV2(xld.WALData, inStream)
				if err != nil {
					return faults.Errorf("error parsing %s: %w", string(xld.WALData), backoff.Permanent(err))
				}

				switch v := logicalMsg.(type) {
				case *pglogrepl.RelationMessageV2:
					relations[v.RelationID] = v
				case *pglogrepl.BeginMessage:
					inTx = true
					events = nil
				case *pglogrepl.InsertMessageV2:
					event, err := f.toEvent(v, relations, typeMap)
					if err != nil {
						return faults.Wrap(backoff.Permanent(err))
					}
					// check if the event is to be forwarded to the sinker
					if f.accepts(event) {
						events = append(events, event)
					}
				case *pglogrepl.CommitMessage:
					next := position{lsn: v.TransactionEndLSN, eventID: pos.eventID}
					for _, event := range events {
						next.advance(event.ID)
					}
					for k, event := range events {
						// only the last event of the transaction moves the resume position
						token := *pos
						if k == len(events)-1 {
							token = next
						}
						err = f.sinker.Sink(context.Background(), event, sink.Meta{ResumeToken: token.token()})
						if err != nil {
							return faults.Wrap(backoff.Permanent(err))
						}
					}
					*pos = next
					events = nil
					inTx = false
				case *pglogrepl.StreamStartMessageV2:
					inStream = true
				case *pglogrepl.StreamStopMessageV2:
					inStream = false
				}
			}
		default:
			log.Printf("Received unexpected message: %#v\n", msg)
		}

		b.Reset()
	}
}

// toEvent converts an inserted row of the events table into an event.
func (f *Feed[K, PK]) toEvent(v *pglogrepl.InsertMessageV2, relations map[uint32]*pglogrepl.RelationMessageV2, typeMap *pgtype.Map) (*eventsourcing.Event[K], error) {
	rel, ok := relations[v.RelationID]
	if !ok {
		return nil, faults.Errorf("unknown relation ID %d", v.RelationID)
	}
	values := map[string]any{}
	for idx, col := range v.Tuple.Columns {
		colName := rel.Columns[idx].Name
		switch col.DataType {
		case 'n': // null
			values[colName] = nil
		case 'u': // unchanged toast
			// This TOAST value was not changed. TOAST values are not stored in the tuple, and logical replication doesn't want to spend a disk read to fetch its value for you.
		case 't': // text
			val, err := decodeTextColumnData(typeMap, col.Data, rel.Columns[idx].DataType)
			if err != nil {
				return nil, faults.Errorf("error decoding column data: %w", err)
			}
			values[colName] = val
		}
	}

	return f.valuesToEvent(values)
}

// valuesToEvent converts the values of a row of the events table, by column name, into an event.
func (f *Feed[K, PK]) valuesToEvent(values map[string]any) (*eventsourcing.Event[K], error) {
	var id string
	var aggregateID string
	var aggregateIDHash int32
	var aggregateVersion int32
	var aggregateKind string
	var kind string
	body := []byte{}
	var createdAt time.Time
	var migrated bool
	err := extract(values, map[string]any{
		"id":                &id,
		"aggregate_id":      &aggregateID,
		"aggregate_id_hash": &aggregateIDHash,
		"aggregate_version": &aggregateVersion,
		"aggregate_kind":    &aggregateKind,
		"kind":              &kind,
		"body":              &body,
		"created_at":        &createdAt,
		"migrated":          &migrated,
	})
	if err != nil {
		return nil, faults.Wrap(err)
	}
	disc, err := extractDiscriminator(values)
	if err != nil {
		return nil, faults.Wrap(err)
	}

	meta, err := extractMetadata(values)
	if err != nil {
		return nil, faults.Errorf("event '%s': %w", id, err)
	}

	eid, err := eventid.Parse(id)
	if err != nil {
		return nil, faults.Wrap(err)
	}
	aggID := PK(new(K))
	err = aggID.UnmarshalText([]byte(aggregateID))
	if err != nil {
		return nil, faults.Errorf("unmarshaling id '%s': %w", aggregateID, err)
	}

	return &eventsourcing.Event[K]{
		ID:               eid,
		AggregateID:      *aggID,
		AggregateIDHash:  uint32(aggregateIDHash),
		AggregateVersion: uint32(aggregateVersion),
		AggregateKind:    eventsourcing.Kind(aggregateKind),
		Kind:             eventsourcing.Kind(kind),
		Body:             body,
		Discriminator:    disc,
		Metadata:         meta,
		CreatedAt:        createdAt,
		Migrated:         migrated,
	}, nil
}

func decodeTextColumnData(mi *pgtype.Map, data []byte, dataType uint32) (any, error) {
	if dt, ok := mi.TypeForOID(dataType); ok {
		v, err := dt.Codec.DecodeValue(mi, dataType, pgtype.TextFormatCode, data)
		if err != nil {
			return nil, faults.Errorf("error decoding column data: %w", err)
		}
		return v, nil
	}
	return string(data), nil
}

func extract(values map[string]any, targets map[string]any) error {
	for k, v := range targets {
		val := values[k]
		if val == nil {
			continue
		}
		err := assignTo(val, v)
		if err != nil {
			return faults.Errorf("failed to assign %s: %w", k, err)
		}
	}
	return nil
}

func assignTo(a, b any) error {
	var ok bool
	switch b := b.(type) {
	case *int32:
		*b, ok = a.(int32)
	case *int:
		*b, ok = a.(int)
	case *string:
		*b, ok = a.(string)
	case *time.Time:
		*b, ok = a.(time.Time)
	case *[]byte:
		*b, ok = a.([]byte)
	case *bool:
		*b, ok = a.(bool)
	default:
		return faults.Errorf("unsupported type %T", b)
	}

	if !ok {
		return faults.Errorf("failed to assign %T to %T", a, b)
	}

	return nil
}

func extractDiscriminator(values map[string]any) (eventsourcing.Discriminator, error) {
	meta := eventsourcing.Discriminator{}
	for k, v := range values {
		if v == nil || !strings.HasPrefix(k, store.DiscriminatorColumnPrefix) {
			continue
		}

		var s string
		err := assignTo(v, &s)
		if err != nil {
			return nil, faults.Errorf("failed to assign %s: %w", k, err)
		}
		meta[k[len(store.DiscriminatorColumnPrefix):]] = s

	}
	return meta, nil
}

// extractMetadata gets the metadata from the JSON column, already decoded by the driver.
func extractMetadata(values map[string]any) (eventsourcing.Metadata, error) {
	val := values[store.MetadataColumn]
	if val == nil {
		return nil, nil
	}
	obj, ok := val.(map[string]any)
	if !ok {
		return nil, faults.Errorf("unexpected type %T in column '%s'", val, store.MetadataColumn)
	}
	if len(obj) == 0 {
		return nil, nil
	}
	meta := make(eventsourcing.Metadata, len(obj))
	for k, v := range obj {
		s, ok := v.(string)
		if !ok {
			return nil, faults.Errorf("metadata '%s' must be a string, got %T", k, v)
		}
		meta[k] = s
	}
	return meta, nil
}

// accepts check if the event is to be forwarded to the sinker
func (f *Feed[K, PK]) accepts(event *eventsourcing.Event[K]) bool {
	if f.filter == nil {
		return true
	}

	if !f.filter.AcceptsSplit(event.AggregateIDHash) {
		return false
	}

	if len(f.filter.AggregateKinds) > 0 && !slices.Contains(f.filter.AggregateKinds, event.AggregateKind) {
		return false
	}

	for _, v := range f.filter.Discriminator {
		val := event.Discriminator[v.Key]
		if val == "" || !slices.Contains(v.Values, val) {
			return false
		}
	}

	return true
}

func (f *Feed[K, PK]) listReplicationSlot(ctx context.Context, conn *pgconn.PgConn) (map[string]bool, error) {
	sql := fmt.Sprintf("SELECT slot_name FROM pg_replication_slots WHERE slot_name LIKE '%s%%'", f.publicationName)
	mrr := conn.Exec(ctx, sql)
	results, err := mrr.ReadAll()
	if err != nil {
		return nil, faults.Wrap(err)
	}

	if len(results) != 1 {
		return nil, faults.Errorf("expected 1 result set for '%s', got %d", f.publicationName, len(results))
	}

	slots := map[string]bool{}
	result := results[0]
	for _, cols := range result.Rows {
		if len(cols) != 1 {
			return nil, faults.Errorf("expected 1 result column for '%s', got %d: %s", f.publicationName, len(cols), string(cols[0]))
		}

		slots[string(cols[0])] = true
	}

	return slots, nil
}

func (f *Feed[K, PK]) dropSlotsInExcess(ctx context.Context, conn *pgconn.PgConn, slots map[string]bool) error {
	// we only do the clean up when the listener has index 0
	if f.slotIndex != 1 {
		return nil
	}

	idx := len(f.publicationName) + 1 // +1 to account for the _
	for k := range slots {
		i, err := strconv.Atoi(k[idx:])
		if err != nil {
			return err
		}
		if i > f.totalSlots {
			pglogrepl.DropReplicationSlot(ctx, conn, k, pglogrepl.DropReplicationSlotOptions{})
		}
	}

	return nil
}
