package test_test

// The examples of the README. They are compiled with the tests, so they cannot drift from the API,
// but they are not run, because they need a database and a message bus.
// When changing one, change the README as well.

import (
	"context"
	"database/sql"
	"log/slog"
	"time"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/dist"
	"github.com/quintans/eventsourcing/dist/consullock"
	"github.com/quintans/eventsourcing/projection"
	pkafka "github.com/quintans/eventsourcing/projection/kafka"
	"github.com/quintans/eventsourcing/sink"
	skafka "github.com/quintans/eventsourcing/sink/kafka"
	snats "github.com/quintans/eventsourcing/sink/nats"
	"github.com/quintans/eventsourcing/sink/poller"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/mongodb"
	"github.com/quintans/eventsourcing/store/mysql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/util/ids"
	"github.com/quintans/eventsourcing/worker"
)

var (
	ctx       = context.Background()
	logger    = slog.Default()
	dbURL     = "user:password@tcp(localhost:3306)/accounts?parseTime=true"
	kafkaURIs = []string{"localhost:9092"}
	natsURL   = "localhost:4222"
	mongoURL  = "mongodb://localhost:27017/?replicaSet=rs0"
	consulURL = "localhost:8500"
)

func Example_writingAndReading() {
	repo, _ := mysql.NewStoreWithURL[ids.AggID](
		dbURL,
		// without a snapshots table there are no snapshots
		mysql.WithSnapshotsTable[ids.AggID]("snapshots"),
	)
	// a snapshot is saved when 50 or more events were applied since the last one
	es, _ := eventsourcing.NewEventStore[*test.Account](repo, test.NewJSONCodec(), eventsourcing.EsSnapshotThreshold(50))

	// change the aggregate and save its events
	acc, _ := test.NewAccount("Paulo", 100)
	acc.Deposit(10)
	acc.Withdraw(20)
	_ = es.Create(ctx, acc)

	// load, change and save. It fails with ErrConcurrentModification if the aggregate was changed in the meantime
	_ = es.Update(ctx, acc.GetID(), func(a *test.Account) (*test.Account, error) {
		a.Deposit(5)
		return a, nil
	})

	// load
	acc2, _ := es.Retrieve(ctx, acc.GetID())
	_ = acc2.Balance() // 95
}

func Example_forwarder() {
	// where the position in the binlog is saved, to resume after a restart
	kvStore, _ := mysql.NewKVStoreWithURL(dbURL, "resumes")

	sinker, _ := skafka.NewSink[ids.AggID](logger, kvStore, "accounts", kafkaURIs, nil)
	defer sinker.Close()

	feed, _ := mysql.NewFeed[ids.AggID](logger, mysql.DBConfig{
		Host:     "localhost",
		Port:     3306,
		Database: "accounts",
		Username: "user",
		Password: "password",
	}, sinker)

	// Without a locker factory there is no lock.
	// With several replicas forwarding the same events, use a distributed lock, so that only one of them is active.
	forwarder := worker.EventForwarder(logger, "accounts-forwarder", nil, feed.Run)
	worker.RunSingleBalancer(ctx, logger, forwarder, 5*time.Second)
}

// BalanceProjection is a read model with the balance of every account.
type BalanceProjection struct {
	// ApplyOnce records the event ID and updates the read model in the same transaction.
	ApplyOnce func(context.Context, *sink.Message[ids.AggID]) error
}

func (*BalanceProjection) Name() string {
	return "balances-v1"
}

func (*BalanceProjection) CatchUpOptions() projection.CatchUpOptions {
	return projection.CatchUpOptions{
		AggregateKinds: []eventsourcing.Kind{test.KindAccount},
	}
}

func (p *BalanceProjection) Handle(ctx context.Context, msg projection.Message[ids.AggID]) error {
	// msg.Meta.Kind tells if the event comes from the catchup or from the message bus
	return p.ApplyOnce(ctx, msg.Message)
}

func Example_projection() {
	// The events are replayed from the event store when the projection is new or was stopped for too long.
	// If the projection is in another service, without access to the database, use the gRPC repository:
	// repo, _ := projection.NewGrpcRepository[ids.AggID](serviceAddr)
	repo, _ := mysql.NewStoreWithURL[ids.AggID](dbURL)

	sub, _ := pkafka.NewSubscriberWithBrokers[ids.AggID](ctx, logger, kafkaURIs, "accounts", nil)
	kvStore, _ := mysql.NewKVStoreWithURL(dbURL, "projection_resumes")
	proj := &BalanceProjection{ApplyOnce: func(context.Context, *sink.Message[ids.AggID]) error { return nil }}

	// the last argument is the number of splits replaying the events in parallel during a catchup
	projector := projection.Project(logger, nil, repo, sub, proj, kvStore, 1)
	_, _ = projector.Start(ctx)
}

func Example_outbox() {
	db, _ := sql.Open("mysql", dbURL)

	repo, _ := mysql.NewStore[ids.AggID](
		db,
		// adds every saved event to the outbox, in the transaction that saves it
		mysql.WithTxHandler(mysql.OutboxInsertHandler[ids.AggID]("outbox")),
	)
	outbox, _ := mysql.NewOutboxStore(db, "outbox", repo)

	// the poller does not use resume tokens. An event leaves the outbox once it is forwarded
	kvStore, _ := mysql.NewKVStore(db, "resumes")
	sinker, _ := skafka.NewSink[ids.AggID](logger, kvStore, "accounts", kafkaURIs, nil)
	defer sinker.Close()

	// Several pollers can share an outbox. Each one takes only the events selected by its options.
	p := poller.New(logger, outbox,
		poller.WithAggregateKinds[ids.AggID](test.KindAccount),
		// the interval doubles while the outbox is empty, and is reset when there are events
		poller.WithPollInterval[ids.AggID](200*time.Millisecond),
		poller.WithMaxPollInterval[ids.AggID](2*time.Second),
	)
	forwarder := worker.EventForwarder(logger, "accounts-poller", nil, func(ctx context.Context) error {
		return p.Feed(ctx, sinker)
	})
	worker.RunSingleBalancer(ctx, logger, forwarder, 5*time.Second)
}

func Example_discriminators() {
	repo, _ := mysql.NewStoreWithURL[ids.AggID](
		dbURL,
		// A key needs a column, created here as 'disc_tenant'. Keys that are not declared are ignored.
		mysql.WithDiscriminatorKeys[ids.AggID]("tenant"),
	)
	es, _ := eventsourcing.NewEventStore[*test.Account](repo, test.NewJSONCodec())

	// The events are saved with the discriminator in the context, and only the ones matching it are loaded.
	ctx := eventsourcing.SetCtxDiscriminator(ctx, eventsourcing.Discriminator{"tenant": "acme"})
	acc, _ := test.NewAccount("Paulo", 100)
	_ = es.Create(ctx, acc)

	// feeds, pollers and projections can select events by discriminator
	filter := store.Filter{}
	filter.Discriminator.Add("tenant", "acme", "globex")
	_ = mysql.WithFilter[ids.AggID](&filter)
	_ = poller.WithDiscriminatorKV[ids.AggID]("tenant", "acme", "globex")
	_ = projection.CatchUpOptions{Discriminator: filter.Discriminator}
}

func Example_forget() {
	repo, _ := mysql.NewStoreWithURL[ids.AggID](dbURL, mysql.WithSnapshotsTable[ids.AggID]("snapshots"))
	es, _ := eventsourcing.NewEventStore[*test.Account](repo, test.NewJSONCodec())

	var id ids.AggID

	// Rewrites the events of the given kind, and the snapshots, of an aggregate.
	// The function receives each one and returns it without the personal data.
	_ = es.Forget(ctx,
		eventsourcing.ForgetRequest[ids.AggID]{AggregateID: id, EventKind: test.KindOwnerUpdated},
		func(k eventsourcing.Kinder) (eventsourcing.Kinder, error) {
			switch t := k.(type) {
			case *test.OwnerUpdated:
				t.Owner = ""
			case *test.Account:
				t.Forget()
			}
			return k, nil
		},
	)
}

func Example_migration() {
	repo, _ := mysql.NewStoreWithURL[ids.AggID](dbURL, mysql.WithSnapshotsTable[ids.AggID]("snapshots"))
	// the codec knows the old and the new kinds
	codec := test.NewJSONCodecWithUpcaster()
	es, _ := eventsourcing.NewEventStore[*test.AccountV2](repo, codec)

	_ = es.MigrateInPlaceCopyReplace(ctx,
		1,  // revision of this migration. The replaced events are marked with it
		50, // snapshot threshold. With 0 no snapshot is created
		// Receives all the events of an aggregate and returns the ones that replace them.
		// It must not return events of the kinds being migrated.
		func(events []*eventsourcing.Event[ids.AggID]) ([]*eventsourcing.EventMigration, error) {
			var migration []*eventsourcing.EventMigration
			for _, e := range events {
				m := eventsourcing.DefaultEventMigration(e)
				var err error
				switch e.Kind {
				case test.KindAccountCreated:
					m, err = test.MigrateAccountCreated(e, codec)
				case test.KindOwnerUpdated:
					m, err = test.MigrateOwnerUpdated(e, codec)
				}
				if err != nil {
					return nil, err
				}
				migration = append(migration, m)
			}
			return migration, nil
		},
		test.KindAccountV2, // the kind of the aggregate after the migration
		test.KindAccount,   // the kind of the aggregates to migrate
		[]eventsourcing.Kind{test.KindAccountCreated, test.KindOwnerUpdated}, // only the aggregates with these events
	)
}

func Example_partitionedForwarders() {
	// 12 partitions, forwarded by 2 workers with 6 partitions each
	const partitions = uint32(12)
	slots, _ := worker.ParseSlots([]string{"1-6", "7-12"})

	lockPool, _ := consullock.NewPool(consulURL)
	lockFactory := func(lockName string) dist.Locker {
		return lockPool.NewLock(lockName, 10*time.Second)
	}

	kvStore, _ := mongodb.NewKVStoreWithURI(mongoURL, "accounts", "resumes")
	sinker, _ := snats.NewSink[ids.AggID](kvStore, logger, "accounts", partitions, natsURL)
	defer sinker.Close()

	// one task for each slot, forwarding only the events of its partitions
	taskFactory := func(partitionLow, partitionHi uint32) worker.Task {
		filter := &store.Filter{Splits: partitions}
		for p := partitionLow; p <= partitionHi; p++ {
			filter.SplitIDs = append(filter.SplitIDs, p)
		}
		feed, err := mongodb.NewFeed(logger, mongoURL, "accounts", sinker, mongodb.WithFilter[ids.AggID](filter))
		if err != nil {
			return func(context.Context) error { return err }
		}
		return feed.Run
	}

	workers := worker.PartitionedEventForwarders(logger, "accounts-forwarder", lockFactory, taskFactory, slots)

	// The balancer spreads the workers over the instances of the service that share the ledger.
	ledger, _ := worker.NewConsulLedger(consulURL, "accounts-forwarder", 10*time.Second)
	balancer := worker.NewWorkBalancer(logger, "accounts-forwarder", ledger, workers)
	<-balancer.Start(ctx)
}

func Example_idempotentChanges() {
	repo, _ := mysql.NewStoreWithURL[ids.AggID](dbURL)
	es, _ := eventsourcing.NewEventStore[*test.Account](repo, test.NewJSONCodec())

	var (
		id      ids.AggID
		eventID string
	)

	_ = es.Update(ctx, id, func(a *test.Account) (*test.Account, error) {
		return a, a.Deposit(5)
	}, eventsourcing.WithIdempotencyKey("refunds/"+eventID))
}

func Example_metadata() {
	repo, _ := mysql.NewStoreWithURL[ids.AggID](dbURL)
	es, _ := eventsourcing.NewEventStore[*test.Account](repo, test.NewJSONCodec())

	var (
		id                ids.AggID
		userID, requestID string
	)

	// all the events created with this context are saved with the metadata
	ctx := eventsourcing.SetCtxMetadata(ctx, eventsourcing.Metadata{
		"actor":          userID,
		"correlation_id": requestID,
	})
	_ = es.Update(ctx, id, func(a *test.Account) (*test.Account, error) {
		return a, a.Deposit(5)
	})

	// When handling an event, pass its metadata on to the changes that it causes.
	handle := func(ctx context.Context, msg projection.Message[ids.AggID]) error {
		ctx = eventsourcing.SetCtxMetadata(ctx, msg.Message.Metadata)
		ctx = eventsourcing.MergeCtxMetadata(ctx, eventsourcing.Metadata{"causation_id": msg.Message.ID.String()})
		return es.Update(ctx, id, func(a *test.Account) (*test.Account, error) {
			return a, a.Deposit(5)
		})
	}
	_ = handle
}
