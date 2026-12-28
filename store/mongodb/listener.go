package mongodb

import (
	"bytes"
	"context"
	"encoding/hex"
	"log/slog"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/quintans/faults"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/encoding"
	"github.com/quintans/eventsourcing/eventid"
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

func WithFilter[K eventsourcing.ID, PK eventsourcing.IDPt[K]](filter *store.Filter) FeedOption[K, PK] {
	return func(p *Feed[K, PK]) {
		p.filter = filter
	}
}

func NewFeed[K eventsourcing.ID, PK eventsourcing.IDPt[K]](logger *slog.Logger, connString, database string, sinker sink.Sinker[K], opts ...FeedOption[K, PK]) (Feed[K, PK], error) {
	feed := Feed[K, PK]{
		logger:           logger.With("feed", "mongo"),
		dbName:           database,
		connString:       connString,
		eventsCollection: "events",
		sinker:           sinker,

		backoffMaxElapsedTime: 10 * time.Second,
	}

	for _, o := range opts {
		o(&feed)
	}

	return feed, nil
}

type ChangeEvent struct {
	FullDocument Event `bson:"fullDocument,omitempty"`
}

func (f *Feed[K, PK]) Run(ctx context.Context) error {
	f.logger.Info("Starting Feed", "dbName", f.dbName, "eventsCollection", f.eventsCollection)
	var lastResumeToken []byte
	err := f.sinker.ResumeTokens(ctx, func(resumeToken encoding.Base64) error {
		if bytes.Compare(resumeToken, lastResumeToken) > 0 {
			lastResumeToken = resumeToken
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
		err := f.stream(ctx, eventsCollection, pipeline, &lastResumeToken, b)
		if ctx.Err() != nil {
			f.logger.Info("Shutting down feed", "dbName", f.dbName, "eventsCollection", f.eventsCollection)
			return backoff.Permanent(ctx.Err())
		}
		return err
	}, b)
}

// stream opens a change stream after the last resume token and forwards its events, keeping the token up to date.
//
// A change stream that fails cannot be used again, so every attempt opens its own.
func (f *Feed[K, PK]) stream(
	ctx context.Context,
	eventsCollection *mongo.Collection,
	pipeline mongo.Pipeline,
	lastResumeToken *[]byte,
	b *backoff.ExponentialBackOff,
) error {
	opts := options.ChangeStream()
	if len(*lastResumeToken) != 0 {
		f.logger.Info("Starting feeding",
			"filter", f.filter,
			"lastResumeToken", hex.EncodeToString(*lastResumeToken),
		)
		opts.SetResumeAfter(bson.Raw(*lastResumeToken))
	} else {
		f.logger.Info("Starting feeding from the beginning",
			"filter", f.filter,
		)
		opts.SetStartAtOperationTime(&primitive.Timestamp{})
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
		eventDoc := changeEvent.FullDocument

		resumeToken := []byte(eventsStream.ResumeToken())
		id, err := eventid.Parse(eventDoc.ID)
		if err != nil {
			return faults.Wrap(backoff.Permanent(err))
		}
		aggID := PK(new(K))
		err = aggID.UnmarshalText([]byte(eventDoc.AggregateID))
		if err != nil {
			return faults.Errorf("unmarshaling id '%s': %w", eventDoc.AggregateID, backoff.Permanent(err))
		}

		event := &eventsourcing.Event[K]{
			ID:               id,
			AggregateID:      *aggID,
			AggregateIDHash:  uint32(eventDoc.AggregateIDHash),
			AggregateVersion: eventDoc.AggregateVersion,
			AggregateKind:    eventDoc.AggregateKind,
			Kind:             eventDoc.Kind,
			Body:             eventDoc.Body,
			Discriminator:    toDiscriminator(eventDoc.Discriminator),
			Metadata:         eventDoc.Metadata,
			CreatedAt:        eventDoc.CreatedAt,
			Migrated:         eventDoc.Migrated,
		}
		err = f.sinker.Sink(ctx, event, sink.Meta{ResumeToken: resumeToken})
		if err != nil {
			// Failing lets the feed be restarted from the last saved resume token.
			return faults.Errorf("sinking: %w", backoff.Permanent(err))
		}
		// only a delivered event moves the position to resume from
		*lastResumeToken = resumeToken
	}

	if err := eventsStream.Err(); err != nil {
		return faults.Errorf("reading the change stream: %w", err)
	}
	return faults.New("the change stream was closed")
}
