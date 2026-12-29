package mongodb

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/oklog/ulid/v2"
	"github.com/quintans/faults"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
	"go.mongodb.org/mongo-driver/x/bsonx/bsoncore"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/store"
)

const (
	// By default, the server ends a transaction that takes more than a minute, checking it every 30 seconds.
	defaultSafetyMargin = 2 * time.Minute
	backfillBatchSize   = 500

	// the errors of a change stream that cannot start from the requested position
	cappedPositionLost      = 136
	invalidResumeToken      = 260
	changeStreamFatal       = 280
	changeStreamHistoryLost = 286
)

// The kinds of tokens. The first byte of a token is its kind, followed by the event ID and by what is in the comments.
//
// They are compact because a key-value store can have a limit for the size of a value.
const (
	tokenBackfilling byte = iota + 1 // nothing
	tokenStartAt                     // the timestamp
	tokenData                        // the data of the resume token of the server, which is hexadecimal, in binary
	tokenRaw                         // the resume token of the server
)

const dataField = "_data"

// position is where the feed is. It is saved as the resume token.
type position struct {
	// resumeToken is the position in the change stream after the last event that was forwarded.
	resumeToken bson.Raw
	// startAt is where the change stream starts when there is no resumeToken.
	// Without both, the stored events have to be forwarded.
	startAt primitive.Timestamp
	// eventID is the highest ID of the events forwarded so far. If the server no longer has the position,
	// this tells which of the stored events are missing. It is zero in the tokens of older releases.
	eventID eventid.EventID
}

func parsePosition(token []byte) (position, error) {
	if len(token) == 0 {
		return position{}, nil
	}
	// older releases save the resume token of the server
	if isDocument(token) {
		raw := bson.Raw(token)
		return position{resumeToken: slices.Clone(raw)}, nil
	}

	const header = 1 + len(ulid.ULID{})
	if len(token) < header {
		return position{}, faults.Errorf("invalid resume token '%x'", token)
	}
	var p position
	var id ulid.ULID
	copy(id[:], token[1:header])
	if id != (ulid.ULID{}) {
		var err error
		p.eventID, err = eventid.Parse(id.String())
		if err != nil {
			return position{}, faults.Errorf("parsing the event ID of resume token '%x': %w", token, err)
		}
	}
	rest := token[header:]
	switch kind := token[0]; {
	case kind == tokenBackfilling && len(rest) == 0:
	case kind == tokenStartAt && len(rest) == 8:
		p.startAt = primitive.Timestamp{T: binary.BigEndian.Uint32(rest), I: binary.BigEndian.Uint32(rest[4:])}
	case kind == tokenData && len(rest) > 0:
		raw, err := rawToken(strings.ToUpper(hex.EncodeToString(rest)))
		if err != nil {
			return position{}, err
		}
		p.resumeToken = raw
	case kind == tokenRaw && isDocument(rest):
		p.resumeToken = slices.Clone(bson.Raw(rest))
	default:
		return position{}, faults.Errorf("invalid resume token '%x'", token)
	}
	return p, nil
}

// isDocument reports whether b is a BSON document. The validation of the driver ignores what is after its end.
func isDocument(b []byte) bool {
	size, _, ok := bsoncore.ReadLength(b)
	return ok && int(size) == len(b) && bson.Raw(b).Validate() == nil
}

func rawToken(data string) (bson.Raw, error) {
	raw, err := bson.Marshal(bson.D{{Key: dataField, Value: data}})
	return raw, faults.Wrap(err)
}

func (p position) token() ([]byte, error) {
	var id ulid.ULID
	if !p.eventID.IsZero() {
		var err error
		id, err = ulid.ParseStrict(p.eventID.String())
		if err != nil {
			return nil, faults.Wrap(err)
		}
	}
	build := func(kind byte, rest []byte) []byte {
		return slices.Concat([]byte{kind}, id[:], rest)
	}

	if p.resumeToken == nil {
		if p.startAt.IsZero() {
			return build(tokenBackfilling, nil), nil
		}
		rest := binary.BigEndian.AppendUint32(nil, p.startAt.T)
		return build(tokenStartAt, binary.BigEndian.AppendUint32(rest, p.startAt.I)), nil
	}
	// only if nothing is lost
	if data, err := hex.DecodeString(p.data()); err == nil && len(data) > 0 {
		raw, err := rawToken(strings.ToUpper(hex.EncodeToString(data)))
		if err == nil && slices.Equal(raw, p.resumeToken) {
			return build(tokenData, data), nil
		}
	}
	return build(tokenRaw, p.resumeToken), nil
}

// data returns the part of the resume token that has the order of the events.
func (p position) data() string {
	s, _ := p.resumeToken.Lookup(dataField).StringValueOK()
	return s
}

func (p position) hasStream() bool {
	return p.resumeToken != nil || !p.startAt.IsZero()
}

// clusterTime returns the time in the change stream. In a resume token, it is after the byte with its type.
func (p position) clusterTime() primitive.Timestamp {
	if p.resumeToken == nil {
		return p.startAt
	}
	data, err := hex.DecodeString(p.data())
	if err != nil || len(data) < 9 {
		return primitive.Timestamp{}
	}
	return primitive.Timestamp{T: binary.BigEndian.Uint32(data[1:]), I: binary.BigEndian.Uint32(data[5:])}
}

// after reports whether p is further than other.
//
// The event ID comes first because, unlike the position in the change stream, it is still comparable
// if the database is moved to another server.
func (p position) after(other position) bool {
	if c := p.eventID.Compare(other.eventID); c != 0 {
		return c > 0
	}
	if p.resumeToken != nil && other.resumeToken != nil {
		return p.data() > other.data()
	}
	return p.clusterTime().Compare(other.clusterTime()) > 0
}

// advance moves the event ID forward. Events can commit out of the order of their IDs, so it never moves back.
func (p *position) advance(id eventid.EventID) {
	if id.Compare(p.eventID) > 0 {
		p.eventID = id
	}
}

func isPositionLost(err error) bool {
	var se mongo.ServerError
	return errors.As(err, &se) && slices.ContainsFunc(
		[]int{cappedPositionLost, invalidResumeToken, changeStreamFatal, changeStreamHistoryLost},
		se.HasErrorCode,
	)
}

// backfill is the state of the forward of the stored events that the change stream may no longer have.
//
// The change stream then starts right after the time that the database had before the events were read. What was
// committed until then is read from the collection, and the rest comes from the change stream. The events committed
// after it but before being read are in both. These are kept, to be skipped in the change stream.
//
// It does not read past the events that existed at the start. Otherwise it could forward an event ahead of
// an older one of the same aggregate, that was saved after the backfill went through its ID.
type backfill struct {
	// startAt is where the change stream starts, when all the stored events are forwarded.
	startAt primitive.Timestamp
	// cursor is the ID of the last event that was read.
	cursor eventid.EventID
	// until is the ID of the last event to read.
	until eventid.EventID
	count int
}

// runBackfill forwards the stored events that were not forwarded yet, keeping the position up to date.
// If it fails, the state has what is needed to continue.
func (f *Feed[K, PK]) runBackfill(ctx context.Context, coll *mongo.Collection, st *feedState, b *backoff.ExponentialBackOff) error {
	coll, err := coll.Clone(options.Collection().SetReadConcern(readconcern.Majority()))
	if err != nil {
		return faults.Wrap(err)
	}
	// In a causally consistent session, which is the default, a read sees at least everything that happened
	// until the time of the previous operation.
	session, err := coll.Database().Client().StartSession()
	if err != nil {
		return faults.Wrap(err)
	}
	defer session.EndSession(context.Background())
	sctx := mongo.NewSessionContext(ctx, session)

	bf := &st.backfill
	if bf.startAt.IsZero() {
		if err := f.startBackfill(sctx, coll, session, st); err != nil {
			return err
		}
	} else if err := session.AdvanceOperationTime(&bf.startAt); err != nil {
		return faults.Wrap(err)
	}

	forward := func(event *eventsourcing.Event[K], startAt primitive.Timestamp) error {
		next := position{startAt: startAt, eventID: st.pos.eventID}
		next.advance(event.ID)
		if err := f.sink(ctx, event, next); err != nil {
			return err
		}
		st.pos = next
		bf.cursor = event.ID
		if event.ID.Compare(st.forwardedAfter) > 0 {
			st.forwarded[event.ID] = struct{}{}
		}
		bf.count++
		// it can take a long time, which does not count as time spent retrying
		b.Reset()
		return nil
	}

	var filter store.Filter
	if f.filter != nil {
		filter = *f.filter
	}
	// The last event is only forwarded when it is known to be the last, because its token has the start of the change
	// stream. Until then, the tokens have none, so that an interrupted backfill continues in the next run.
	var last *eventsourcing.Event[K]
	cursor := bf.cursor
	for {
		query, opts := replayQuery(cursor, bf.until, backfillBatchSize, nil, filter)
		rows, err := coll.Find(sctx, query, opts)
		if err != nil {
			return faults.Errorf("querying events: %w", err)
		}
		var docs []Event
		if err := rows.All(sctx, &docs); err != nil {
			return faults.Errorf("reading events: %w", err)
		}
		b.Reset()

		for _, doc := range docs {
			event, err := toEvent[K, PK](&doc)
			if err != nil {
				return err
			}
			if last != nil {
				if err := forward(last, primitive.Timestamp{}); err != nil {
					return err
				}
			}
			last, cursor = event, event.ID
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
		if len(docs) < backfillBatchSize {
			break
		}
	}
	if last != nil {
		if err := forward(last, bf.startAt); err != nil {
			return err
		}
	}
	st.pos.startAt = bf.startAt

	f.logger.Info("Stored events forwarded", "count", bf.count)
	*bf = backfill{}
	return nil
}

func (f *Feed[K, PK]) startBackfill(ctx context.Context, coll *mongo.Collection, session mongo.Session, st *feedState) error {
	if err := coll.Database().RunCommand(ctx, bson.D{{Key: "ping", Value: 1}}).Err(); err != nil {
		return faults.Errorf("getting the time of the database: %w", err)
	}
	now := session.OperationTime()
	if now == nil {
		return faults.New("the database has no operation time. Is it a replica set?")
	}

	var last struct {
		ID string `bson:"_id"`
	}
	err := coll.FindOne(ctx, bson.D{}, options.FindOne().
		SetSort(bson.D{{Key: "_id", Value: -1}}).
		SetProjection(bson.D{{Key: "_id", Value: 1}}),
	).Decode(&last)
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return faults.Errorf("getting the last event: %w", err)
	}
	until, err := eventid.Parse(last.ID)
	if err != nil {
		return faults.Wrap(backoff.Permanent(err))
	}

	after := st.pos.eventID
	if after.IsZero() {
		if !f.startTime.IsZero() {
			after = eventid.TimeOnly(f.startTime)
		}
	} else {
		// Transactions can commit out of the order of their event IDs, so it starts a bit before the last one.
		after = after.OffsetTime(-f.safetyMargin)
	}

	// the reads see what was committed at this time, so the change stream starts right after it
	st.backfill = backfill{startAt: primitive.Timestamp{T: now.T, I: now.I + 1}, cursor: after, until: until}
	// Only the events being saved at this moment can also be in the change stream. The margin is for the ones
	// that take long to commit. If it is not enough, they are forwarded twice.
	st.forwardedAfter = eventid.TimeOnly(time.Now().Add(-max(f.safetyMargin, defaultSafetyMargin)))
	st.forwarded = map[eventid.EventID]struct{}{}

	f.logger.Info("Forwarding the stored events before opening the change stream",
		"eventsCollection", f.eventsCollection, "after", after.String(), "until", until.String())
	return nil
}

// feedState is what a feed keeps between its attempts to read the change stream.
type feedState struct {
	pos      position
	backfill backfill
	// forwarded has the stored events, newer than forwardedAfter, that were forwarded by the backfill.
	// They are skipped if they are also in the change stream.
	forwarded      map[eventid.EventID]struct{}
	forwardedAfter eventid.EventID
}

func (f *Feed[K, PK]) sink(ctx context.Context, event *eventsourcing.Event[K], pos position) error {
	token, err := pos.token()
	if err != nil {
		return faults.Wrap(backoff.Permanent(err))
	}
	if err := f.sinker.Sink(ctx, event, sink.Meta{ResumeToken: token}); err != nil {
		// Failing lets the feed be restarted from the last saved resume token.
		return faults.Errorf("sinking: %w", backoff.Permanent(err))
	}
	return nil
}

func toEvent[K eventsourcing.ID, PK eventsourcing.IDPt[K]](doc *Event) (*eventsourcing.Event[K], error) {
	id, err := eventid.Parse(doc.ID)
	if err != nil {
		return nil, faults.Wrap(backoff.Permanent(err))
	}
	event, err := doc.toEventSourcingEvent[K, PK](id)
	if err != nil {
		return nil, faults.Wrap(backoff.Permanent(err))
	}
	return event, nil
}
