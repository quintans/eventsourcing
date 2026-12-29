package mongodb

import (
	"context"
	"log/slog"
	"slices"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/quintans/faults"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/encoding"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/store"
)

type Feed[K eventsourcing.ID, PK eventsourcing.IDPt[K]] struct {
	logger           *slog.Logger
	connString       string
	dbName           string
	eventsCollection string
	sinker           sink.Sinker[K]
	filter           *store.Filter

	backoffMaxElapsedTime time.Duration
	safetyMargin          time.Duration
	startTime             time.Time
}

type FeedOption[K eventsourcing.ID, PK eventsourcing.IDPt[K]] func(*Feed[K, PK])

func WithFeedEventsCollection[K eventsourcing.ID, PK eventsourcing.IDPt[K]](eventsCollection string) FeedOption[K, PK] {
	return func(p *Feed[K, PK]) {
		p.eventsCollection = eventsCollection
	}
}

// WithFeedBackoffMaxElapsedTime sets for how long the feed tries to reconnect before stopping with an error.
// The default is 10s.
func WithFeedBackoffMaxElapsedTime[K eventsourcing.ID, PK eventsourcing.IDPt[K]](duration time.Duration) FeedOption[K, PK] {
	return func(p *Feed[K, PK]) {
		p.backoffMaxElapsedTime = duration
	}
}

// WithFeedSafetyMargin sets how far before the last forwarded event the feed starts reading the stored events,
// when the server no longer has its position in the change stream. The default is two minutes.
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

// NewFeed creates a feed that reads a change stream of the events collection.
//
// If it has no resume token, because it is the first run, or if the oplog no longer has its position,
// the feed first forwards the stored events that were not forwarded yet.
func NewFeed[K eventsourcing.ID, PK eventsourcing.IDPt[K]](logger *slog.Logger, connString, database string, sinker sink.Sinker[K], opts ...FeedOption[K, PK]) (Feed[K, PK], error) {
	feed := Feed[K, PK]{
		logger:           logger.With("feed", "mongo"),
		dbName:           database,
		connString:       connString,
		eventsCollection: "events",
		sinker:           sinker,

		backoffMaxElapsedTime: 10 * time.Second,
		safetyMargin:          defaultSafetyMargin,
	}

	for _, o := range opts {
		o(&feed)
	}
	if feed.safetyMargin < 0 {
		return Feed[K, PK]{}, faults.Errorf("the safety margin cannot be negative, got %s", feed.safetyMargin)
	}

	return feed, nil
}

type ChangeEvent struct {
	FullDocument Event `bson:"fullDocument,omitempty"`
}

func (f *Feed[K, PK]) Run(ctx context.Context) error {
	f.logger.Info("Starting Feed", "dbName", f.dbName, "eventsCollection", f.eventsCollection)
	// the furthest position in all partitions
	var st feedState
	err := f.sinker.ResumeTokens(ctx, func(resumeToken encoding.Base64) error {
		p, err := parsePosition(resumeToken)
		if err != nil {
			return err
		}
		if p.after(st.pos) {
			st.pos = p
		}
		return nil
	})
	if err != nil {
		return err
	}

	ctx2, cancel := context.WithTimeout(ctx, 10*time.Second)
	client, err := mongo.Connect(ctx2, options.Client().ApplyURI(f.connString))
	cancel()
	if err != nil {
		return faults.Errorf("Unable to connect to '%s': %w", f.connString, err)
	}
	defer func() {
		client.Disconnect(context.Background())
	}()

	match := bson.D{
		{Key: "operationType", Value: "insert"},
	}
	if f.filter != nil {
		if f.filter.Splits > 1 && len(f.filter.SplitIDs) != int(f.filter.Splits) {
			match = append(match, splitFilter("fullDocument.aggregate_id_hash", f.filter.Splits, f.filter.SplitRemainders()))
		}
		if len(f.filter.AggregateKinds) > 0 {
			match = append(match, bson.E{Key: "fullDocument.aggregate_kind", Value: bson.D{{Key: "$in", Value: f.filter.AggregateKinds}}})
		}
		for _, kv := range f.filter.Discriminator {
			match = append(match, bson.E{Key: "fullDocument.discriminator." + kv.Key, Value: bson.D{{Key: "$in", Value: kv.Values}}})
		}
	}

	matchPipeline := bson.D{{Key: "$match", Value: match}}
	pipeline := mongo.Pipeline{matchPipeline}

	eventsCollection := client.Database(f.dbName).Collection(f.eventsCollection)

	b := backoff.NewExponentialBackOff()
	b.MaxElapsedTime = f.backoffMaxElapsedTime

	return backoff.Retry(func() error {
		var err error
		if !st.pos.hasStream() {
			err = f.runBackfill(ctx, eventsCollection, &st, b)
		}
		if err == nil {
			err = f.stream(ctx, eventsCollection, pipeline, &st, b)
		}
		if ctx.Err() != nil {
			f.logger.Info("Shutting down feed", "dbName", f.dbName, "eventsCollection", f.eventsCollection)
			return backoff.Permanent(ctx.Err())
		}
		if isPositionLost(err) {
			f.logger.Warn("The server no longer has the position in the change stream. The stored events will be forwarded", "error", err)
			st.pos = position{eventID: st.pos.eventID}
		}
		return err
	}, b)
}

// stream opens a change stream at the position and forwards its events, keeping the position up to date.
//
// A change stream that fails cannot be used again, so every attempt opens its own.
func (f *Feed[K, PK]) stream(
	ctx context.Context,
	eventsCollection *mongo.Collection,
	pipeline mongo.Pipeline,
	st *feedState,
	b *backoff.ExponentialBackOff,
) error {
	opts := options.ChangeStream()
	f.logger.Info("Starting feeding", "filter", f.filter, "from", st.pos.clusterTime())
	if st.pos.resumeToken != nil {
		opts.SetResumeAfter(st.pos.resumeToken)
	} else {
		opts.SetStartAtOperationTime(&st.pos.startAt)
	}

	eventsStream, err := eventsCollection.Watch(ctx, pipeline, opts)
	if err != nil {
		return faults.Errorf("opening the change stream: %w", err)
	}
	defer eventsStream.Close(context.Background())

	// The database is reachable, so the next failure starts a new series of retries.
	// Otherwise the time the feed was healthy would count as time spent retrying.
	b.Reset()

	for eventsStream.Next(ctx) {
		var changeEvent ChangeEvent
		if err := eventsStream.Decode(&changeEvent); err != nil {
			return faults.Wrap(backoff.Permanent(err))
		}
		event, err := toEvent[K, PK](&changeEvent.FullDocument)
		if err != nil {
			return err
		}

		next := position{resumeToken: slices.Clone(eventsStream.ResumeToken()), eventID: st.pos.eventID}
		if _, ok := st.forwarded[event.ID]; ok {
			// it is only once in the change stream
			delete(st.forwarded, event.ID)
			st.pos = next
			continue
		}
		next.advance(event.ID)
		if err := f.sink(ctx, event, next); err != nil {
			return err
		}
		// only a delivered event moves the position to resume from
		st.pos = next
	}
	// All the events that were received are forwarded, so it can resume from where the server was,
	// which can be long after the last event of this feed.
	if token := eventsStream.ResumeToken(); token != nil {
		st.pos.resumeToken = slices.Clone(token)
	}

	if err := eventsStream.Err(); err != nil {
		return faults.Errorf("reading the change stream: %w", err)
	}
	return faults.New("the change stream was closed")
}
