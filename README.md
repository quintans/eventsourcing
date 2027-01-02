# Event Sourcing

[![CI](https://github.com/quintans/eventsourcing/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/quintans/eventsourcing/actions/workflows/ci.yml)

An event sourcing library that uses a database as the event store, with the infrastructure to stream events to a message bus and build projections (CQRS).

## Introduction

This project implements an event store that can be used with Event Sourcing + CQRS architecture patterns, where the write and read sides can scale independently.

The library provides a common interface to store domain events in databases (MongoDB, MySQL, PostgreSQL) and stream events to message buses (NATS, Kafka) for consumption by projections.

Beyond the event store and streaming capabilities, this project includes complete infrastructure for building and managing projections.

> **Note**: Creating projections may take hours or days depending on event history volume. It's recommended to create projections using a blue/green deployment strategy.

## Requirements

- Go 1.27 or later. The library uses generic methods.
- One of the supported databases. Change streaming needs MongoDB as a replica set, PostgreSQL with `wal_level=logical`, or MySQL/MariaDB with row based binary logs.

```sh
go get github.com/quintans/eventsourcing
```

## Supported Technologies

| Component | Implementations |
|---|---|
| Event stores | MySQL, PostgreSQL, MongoDB, in memory (for tests) |
| Message buses | NATS (JetStream), Kafka |
| Distributed locks | Redis, Consul |

## Key Features

* **Event Store Database**: Persistent storage for domain events
* **Snapshots**: Performance optimization for aggregate reconstruction
* **Idempotent Changes**: Commands that can be safely repeated
* **GDPR Compliance**: Event forgetting capabilities
* **Discriminators**: Additional fields/columns for event filtering
* **Process Managers**: Changes that span several aggregates, with an [example](./examples/transfer/README.md)
* **Event Metadata**: Who made a change, correlation IDs, or anything else about the circumstances of an event
* **Reactive Streaming**: Real-time database change propagation to message buses
* **Outbox Pattern**: Reliable event publishing with polling mechanism
* **Transaction Hooks**: Custom logic execution during event persistence
* **Projections**: Read model generation and management, with an [example](./examples/rebuild/README.md) of a rebuild without downtime
* **Event Replay**: Historical event processing from any point in time
* **Message Bus Partitioning**: Load distribution for non-key-partitioned systems
* **Event Migration & Upcasting**: Schema evolution support

## Quick Start

This example uses a MySQL event store, forwards its events to Kafka and projects them. The other databases and NATS follow the same shape.

The examples in this document use the `Account` aggregate of the [test](./test/aggregate.go) package and omit error handling. They are compiled with the tests, in [test/readme_examples_test.go](./test/readme_examples_test.go).

### Aggregate and Codec

An aggregate embeds `eventsourcing.RootAggregate` and registers a handler for each of its events. A change is made by applying an event, which calls the handler and records the event to be saved.

```go
type Account struct {
	eventsourcing.RootAggregate[ids.AggID]
	_reg *eventsourcing.Registry

	status  Status
	balance int64
	owner   string
}

func (a *Account) GetKind() eventsourcing.Kind {
	return KindAccount
}

func (a *Account) Deposit(money int64) error {
	return a._reg.ApplyChange(&MoneyDeposited{Money: money})
}

func (a *Account) handleMoneyDeposited(event *MoneyDeposited) {
	a.balance += event.Money
}

// DehydratedAccount creates an account without state, to be filled from its events or from a snapshot.
func DehydratedAccount(id ids.AggID) *Account {
	reg := eventsourcing.NewRegistry()
	a := &Account{
		RootAggregate: reg.NewRootAggregate(id),
		_reg:          reg,
	}
	reg.EventHandler(a.handleAccountCreated)
	reg.EventHandler(a.handleMoneyDeposited)
	reg.EventHandler(a.handleMoneyWithdrawn)
	reg.EventHandler(a.handleOwnerUpdated)
	return a
}
```

The codec turns events and snapshots into bytes and back. Every aggregate and event has to be registered, to be decoded.

```go
func NewJSONCodec() *jsoncodec.Codec[ids.AggID] {
	c := jsoncodec.New[ids.AggID]()
	c.RegisterAggregate(DehydratedAccount)
	c.RegisterEvent[*AccountCreated]()
	c.RegisterEvent[*MoneyDeposited]()
	c.RegisterEvent[*MoneyWithdrawn]()
	c.RegisterEvent[*OwnerUpdated]()
	return c
}
```

The kind is the one returned by `GetKind`, and the type is the one that the event handler receives. Registering a kind twice panics. To register a type under a kind that is not its own, such as the old name of an event, use `RegisterFactory`.

The built-in `jsoncodec` persists events and snapshots without requiring JSON tags or serialization methods on domain types. It includes private fields such as `balance`, writes `Owner` as `owner`, and skips underscore-prefixed fields such as `_reg`. Keep runtime-only state out of snapshots by following that convention. These rules are private to the codec and do not change how the rest of the program encodes JSON.

Any other format can be used by implementing `eventsourcing.Codec`.

### Writing and Reading

```go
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
```

The constructors create the tables, or collections, and add what is missing after an upgrade. If the user of the application has no permission to change the schema, call them first, for instance in a deployment job, with a user that has it. When there is nothing to change, the PostgreSQL and MySQL constructors only read the schema. The option `WithSkipSchemaCreation` leaves it as it is, for the event store of any database.

### Event Forwarder

The forwarder listens to the inserts in the event store and publishes them to the message bus.

```go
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
```

The MySQL feed reads the binlog as a replica of MariaDB by default. If the server is MySQL, add the option `mysql.WithFlavour[ids.AggID]("mysql")` to `NewFeed`, so that it uses the replication settings of MySQL.

The user of the feed needs to select from the events table, and the `REPLICATION SLAVE` and `REPLICATION CLIENT` privileges.

### Projection

A projection handles the events, coming first from the event store during the catchup and then from the message bus.

```go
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
```

```go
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
```

A projection can receive the same event more than once. See [Idempotency](#idempotency).

## Guides

### Snapshots

Snapshots use the memento pattern to capture the state of an aggregate, so that loading it does not replay all of its events.

They are enabled by giving the repository a snapshots table (`WithSnapshotsTable`, `WithSnapshotsCollection` in MongoDB) and the event store a threshold (`eventsourcing.EsSnapshotThreshold`). A snapshot is saved when the events applied since the last one reach the threshold.

Raise the version of the snapshots whenever the fields of the aggregate, or what its event handlers do to them, change. The snapshots saved with another version are ignored, and the aggregate is loaded from its events. Without raising it, the aggregate is loaded with an outdated state, without an error. An aggregate without this method has version 0.

```go
func (*Account) SnapshotVersion() uint32 { return 1 }
```

Snapshots improve the retrieval of aggregates but don't affect consistency. If a snapshot cannot be loaded, the aggregate is loaded from its events. A failed snapshot save is acceptable, since the aggregate is still loaded from its events. `Create` and `Update` don't return its error. It is logged, or passed to the function set with `eventsourcing.EsSnapshotErrorHandler`, and the next change tries again.

### Idempotent Changes

A command can be repeated, because a client retries a request or a message is delivered again. With an idempotency key, the change is applied only once.

```go
_ = es.Update(ctx, id, func(a *test.Account) (*test.Account, error) {
	return a, a.Deposit(5)
}, eventsourcing.WithIdempotencyKey("refunds/"+eventID))
```

The key is saved with the events, in the same transaction. If the aggregate already has the key, `Update` returns without calling the function.

- Use a key that is the same in every attempt, with the name of the process that makes the change. A key reused for another change silently skips it. It can have up to 255 bytes.
- An event that is replaced by a [migration](#event-migration) is delivered again with another ID. If that can happen, use what the change is for, such as an order and a step, instead of the ID of the event.
- Each key belongs to one aggregate. If a process changes several and stops halfway, a retry skips the ones that are done.
- Simultaneous calls can still return `ErrConcurrentModification`. Try again with the same key.
- If the function does not produce events, the key is not saved, and it runs again the next time.
- `Forget` does not change the keys, so they must not have personal data.

`Create` does not need a key. Derive the ID of the aggregate from the request, and treat `ErrConcurrentModification` as already created.

### Discriminators

Discriminators are labels saved with every event, such as a tenant or a region, used to select events.

```go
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
```

A discriminator can also be set for all the events of a repository, with `WithDiscriminator`, or computed for each call, with `WithDiscriminatorHook`.

### Event Metadata

Metadata has the circumstances in which an event was created, such as who made the change or the ID of the request. It is saved with the events and delivered to the projections. The keys are free and don't need to be declared.

```go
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
```

- To select events by a value, such as a tenant, use a [discriminator](#discriminators). Metadata is not used to filter events.
- The aggregates don't receive it. What affects their state belongs in the event.
- `Forget` does not change it, so it must not have personal data. Use the ID of the user instead of the name or the email.
- A [migration](#event-migration) keeps it if the handler uses `DefaultEventMigration` or copies `Metadata`.

### Process Managers

A process that spans several aggregates, such as a transfer between two accounts, cannot be saved in one transaction. A process manager is a projection that, instead of updating a read model, reacts to each event by changing the next aggregate.

```go
func (p *Process) Handle(ctx context.Context, msg projection.Message[ids.AggID]) error {
	// ... decode the event and pass on its discriminators and metadata
	switch e := event.(type) {
	case *TransferRequested:
		return p.askAccount(ctx, e.From, transferID, "debit", func(a *Account) error { return a.Debit(transferID, e.Money) })
	case *MoneyDebited:
		return p.answer(ctx, e.TransferID, "debit", (*Transfer).debited)
	// ...
	}
	return nil
}
```

- Change only one aggregate for each event, with an [idempotency key](#idempotent-changes), so that every step can be repeated after a crash.
- Keep the state of the process in an aggregate of its own, whose events are the decisions.
- When a step is refused, save the refusal as an event and undo the previous steps with new changes.
- If an answer can take too long, save a deadline with a [transaction handler](#consistent-projections), and have a periodic job refuse the step with the same idempotency key.

The full example, with a refund and deadlines, is in [examples/transfer](./examples/transfer/README.md).

### Outbox and Polling

When change streaming is not available, the events can be added to an outbox table in the transaction that saves them, and a poller forwards them.

```go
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
```

The polling frequency adapts to the load. While there are events, the outbox is polled at the poll interval (200ms by default). Every time it is found empty the interval doubles, up to the maximum (2s by default), which is the longest that an event can wait to be noticed after a quiet period. For a fixed interval, set both to the same value.

### Splits

A split is a slice of the events, by the hash of the aggregate ID. Splits are used to forward or replay events in parallel while keeping the order of the events of each aggregate.

`store.Filter` selects them with `Splits`, the number of slices, and `SplitIDs`, the slices to take. **Split IDs are 1-based**, from 1 to `Splits`, for stores, feeds and pollers alike. They are the partitions returned by `util.CalcPartition`.

### Forgetting Personal Data

GDPR requires the complete removal of personally identifiable information. This means that event store data must change, which is an exception to the append-only rule.

`Forget` rewrites the events of a kind, and the snapshots, of an aggregate. A snapshot that can no longer be decoded is deleted.

```go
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
```

Events already published to a message bus are not changed. A bus with a retention window within the time allowed to answer a request avoids the issue.

### Event Migration

As an application evolves, its events change. There are two ways of dealing with the events already stored.

**Upcasting** converts an event to its current version when it is read, leaving the stored event untouched. Register the old and the new events in the codec, and the function that converts one into the other. Upcasters are chained until a kind without an upcaster is reached. Snapshots of an old aggregate are converted in the same way.

```go
c.RegisterEvent[*AccountCreated]()
c.RegisterEvent[*AccountCreatedV2]()
c.Upcast(func(old *AccountCreated) (*AccountCreatedV2, error) {
	owner, err := toNameVO(old.Owner)
	if err != nil {
		return nil, err
	}
	return &AccountCreatedV2{Money: old.Money, Owner: owner}, nil
})
```

The full example is in [test/aggregatev2.go](./test/aggregatev2.go).

**Migration** rewrites the stream, following the [copy-and-replace](https://leanpub.com/esversioning/read#leanpub-auto-copy-and-replace) pattern. For every aggregate with events of the given kinds, the handler receives all of its events and returns the ones that replace them. In one transaction, the old events are marked with the revision of the migration, becoming invisible, and the new ones are appended, flagged as migrated and saved under the target aggregate kind.

```go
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
```

The new events keep the discriminators and the metadata of the old ones if the handler starts from `DefaultEventMigration`, as above. All the [discriminator](#discriminators) keys of the events table must be declared in the repository that runs the migration.

A migration is safe to run while the service is running. If an aggregate changes during its migration, it is migrated again with its new events.

### Consistent Projections

A consistent projection is written in the transaction that saves the events, therefore in the event store database. Use a transaction handler (`WithTxHandler`), which receives every saved event with the transaction in its context.

This is the easiest to implement and the projection is immediately available, but it has an impact on the performance of the writes.

Two transactions that update the same rows of a projection in a different order can block each other. The database ends one of them with a deadlock error, and the PostgreSQL and MySQL stores execute it again, up to 10 times. The handler is then called again with the same event, so it should only change the database, with the transaction in its context. If the transaction was started by the application, with `TxRunner`, it gets the error and has to repeat it.

#### Migrating a consistent projection

`MigrateConsistentProjection` rebuilds a consistent projection into a new table. It is only available for PostgreSQL.

Consider that we want to migrate a projection for a table called `users` that stores all users in the system.

Here are the steps to migrate:

1) create the new `users2` table. The `users` table is still used to process incoming events

2) when a new event is processed, we update `users` and the new `users2` will only be updated if the given aggregate already exists

3) if a new aggregate is being created, we insert it both in `users` and `users2`

4) finally, for each aggregate (user) in the system, we calculate the new state from all events of the aggregate, and save the result to `users2`. In each transaction which updates the state for a single aggregate, we additionally insert a **no-op** event for that aggregate with an incremented version number. This blocks the update process of any commands that might produce events for this aggregate concurrently. By inserting an event with the next version number, we ensure that we won’t miss any events during the snapshot reconstruction. The no-op event has the [discriminators](#discriminators) of the event before it, so all the discriminator keys of the events table must be declared in the repository that runs the migration.

5) once this is done, we can remove any logic that updated or used `users` and drop it from the database.

### Testing Without a Database

The `store/memory` package has an event store that keeps everything in memory, so the code that uses aggregates can be tested without a database.

```go
repo := memory.NewStore[ids.AggID]()
es, _ := eventsourcing.NewEventStore[*test.Account](repo, test.NewJSONCodec())

acc, _ := test.NewAccount("Paulo", 100)
_ = es.Create(ctx, acc)

// what was saved
events, _ := repo.GetAggregateEvents(ctx, acc.GetID(), -1)
```

It passes the same tests as the databases for optimistic locking, snapshots, idempotency keys, metadata, discriminators, `Forget` and migrations. Snapshots are enabled with `memory.WithSnapshots()`. As in a database, the discriminator keys must be declared, with `memory.WithDiscriminatorKeys`. The events are also returned by `GetEvents`, which a projection uses to catch up.

It has no transactions, transaction handlers, outbox or feed. Test what depends on them with a database.

### Remote Event Store

A projection in another service, without access to the database of the event store, can replay events through gRPC.

```go
// in the service that owns the event store
go projection.StartGrpcServer(ctx, ":3000", repo)

// in the service with the projection
remote, _ := projection.NewGrpcRepository[ids.AggID]("accounts:3000")
defer remote.Close()
projector := projection.Project(logger, nil, remote, sub, proj, kvStore, 1)
```

The events are streamed in messages of about 1 MB. `projection.WithGrpcTimeout` (default: 10 seconds) is how long the client waits for each message, including the query for the first one. Clients and servers of older releases, which use a single response, are still supported.

The connection is not encrypted unless transport credentials are given with `projection.WithGrpcDialOptions` and to the server.

To regenerate the gRPC code:

```sh
./codegen.sh ./api/proto/*.proto
```

## Architecture

### Components

- **Event Store**: Database utility for reading/writing events
- **Database Change Listeners (feeds)**: Propagate database changes to message streams
- **Outbox and Poller**: Reliable message delivery without change streaming
- **Sinks**: Publish events to a message bus
- **Subscribers and Projections**: Build read models from event streams
- **Workers, Balancers and Locks**: Run forwarders and projections once across the instances of a service

### Eventually Consistent Projections

A service **writes** to a **database** (the event store), a **forwarder** component listens to database inserts (change stream) and forwards them to an **event bus**. A **projection** service then listens to the event bus and creates the necessary read models.

![Design](eventstore-design.png)

![CQRS](cqrs-es.png)

> The forwarder could be a separate service, but accessing another service's database is generally discouraged.
>
> To use CQRS, it's not mandatory to have separate databases or plug change streams into the database.
> We can write the read model to the same database in the same transaction as the write model. See [Consistent Projections](#consistent-projections).

#### Forwarder

After storing the events in a database we need to publish them into an event bus.

In a distributed system where we can have multiple instance replicas of a service, we need to avoid duplication of events being forwarded to the message bus, for performance reasons.
To avoid duplication and **keep the order of events** we can have only one active instance of the forwarding process/service using a distributed lock to elect the leader.

A feed saves its position in the change stream after each event it forwards, and resumes from it after a restart. If the connection to the database is lost, it reconnects and resumes. If it cannot reconnect within its backoff time (10s by default), it stops with an error, so that its worker can release the lock and be started again. Delivery is at least once: after a failure, the events of the last transaction can be forwarded again.

The PostgreSQL feed reads from a replication slot, which only has the events saved after its creation. If the slot does not exist, because it is the first run or because it was dropped, the feed first forwards the stored events that are missing, and then creates the slot. It starts one minute before the last forwarded event (`postgresql.WithFeedSafetyMargin`), so recent events can be forwarded again. This needs PostgreSQL 12 or later, one more free slot than the ones in use (`max_replication_slots`), and a user that can select from the events table.

If the server invalidated the slot, because of `max_slot_wal_keep_size`, the feed stops with an error. Drop the slot, with `pg_drop_replication_slot`, and the feed recovers in its next run.

The MySQL feed reads from the binlog, and the server removes its old files. If the feed has no position, because it is the first run, or if the server no longer has it, because the feed was stopped for too long, the feed first forwards the stored events that are missing, and then reads the binlog. It starts one minute before the last forwarded event (`mysql.WithFeedSafetyMargin`), so recent events can be forwarded again. It waits for the events that are being saved at that moment, without blocking new ones. If it restarts before there are newer events, it can forward those again.

The position is the name of a binlog file and an offset. If the database moves to another server, or its binlog is reset, a file with the same name can exist with other content, and the feed does not notice it. In that case, delete the resume tokens of the feed, and it forwards all the stored events again.

The MongoDB feed reads from a change stream, which only has the events that are still in the oplog of the server. If the feed has no position, or if the server no longer has it, because the feed was stopped for too long, the feed first forwards the stored events that are missing, and then opens the change stream. It starts two minutes before the last forwarded event (`mongodb.WithFeedSafetyMargin`), so recent events can be forwarded again. The margin must be longer than a transaction takes.

A new feed forwards all the stored events. To leave out the old ones, for instance because the message bus already has them, set the time of the first event with `WithFeedStartTime`, which the three feeds have. It is only used while the feed has not forwarded any event.

#### Rebuilding a projection

If a projection needs to be rebuilt, due to a breaking change, the best strategy is to create a **new** projection, replay all events, and switch to it when the catchup is done. This way there is never downtime for a projection.

> Depending on the number of events to be processed, this can take hours or even days. This can be mitigated by using a large batch size and discriminators when defining a projection.

The process for creating a new projection at boot time is as follows:

Boot Partitioned Projection
- Wait for lock release (if any)
- Replay all events from the last recorded position from the event store up to a safe time margin (Catchup).
- Switch to the event bus and start consuming from the last event position (Live).

The projector periodically saves a resume token for each catchup split in the supplied key-value store. After an interruption, replay starts at the earliest saved position across all splits. A split without a token requires replay from the beginning. Once all splits are marked done, a restart resumes live consumption directly, however long ago the catchup was, as long as the message bus still has all the messages after the last position of the projection. If it does not, the projection catches up again.

The projector does not know when the readers can use the new projection. The example in [examples/rebuild](./examples/rebuild/README.md) runs both, checks that the new one has everything that the old one has, and switches the readers in a single step.

#### Idempotency

A projection can receive the same event more than once. A crash can happen after the read model is updated but before the resume token is saved. Catchup and live delivery also overlap, and the broker can redeliver messages.

For a non-idempotent update such as incrementing a balance, implement `applyOnce` in a database transaction. Insert the projection name and event ID into a table with a unique constraint on that pair. Apply the update only if the insert succeeds, treating a duplicate key as an already processed event. Commit both writes together. Use the same logic during catchup and live delivery.

#### Replay

**Replay Process:**
1. Save the current position of the event bus, or the one from X ago (`CatchUpOptions.StartOffset`, default: 1 minute) if it comes first
2. Consume all the events from the event store, saving the last consumed event ID as it goes. The ones from the last X are read at once
3. Start consuming the event bus from the saved position
4. On restart, continue from the last position in the event bus. If the event bus may no longer have all the events after it, replay from the event store again, starting 1 minute (`CatchUpOptions.RecoveryMargin`) before the last saved progress

An event is published after it is committed, so what the replay does not see is after the saved position. It does not depend on the clocks, nor on how long the transactions take. The [design](docs/design/replay-to-live.md) has the details.

- **Everything published during a replay is delivered again after it.** After a replay of 2 hours, it is 2 hours of events.
- An interrupted replay continues exactly after its last saved event, and keeps the first position of the event bus.
- **The event bus should keep the messages for longer than a replay takes.** If it removes messages after the saved position, a warning is logged and the replay continues X before its last saved event, with a new position. An event is missed if its transaction took longer than that.
- **If the event bus removes messages that a running projection did not consume yet**, because it was too slow or stuck, a warning is logged, it stops consuming and catches up from the event store.
- **The progress of a live projection is saved every minute**, in the key-value store under `<projection>:<topic>#live`, so that a new catchup starts from a recent point. It is only saved when the projection has consumed everything that was in the event bus, in all the partitions and instances. If one is stuck, it does not advance.
- **`RecoveryMargin` must be longer than an event takes to reach the event bus**, including a long transaction or a stopped forwarder, plus the difference between the clocks. An event that takes longer can be missed, if the event bus also removes its message before it is consumed. A larger margin only costs more repeated events in a recovery.
- The events must be read from the primary database. A replica that is behind can miss events that were already published.
- If the event store, the event bus or the key-value store fail, the projection keeps trying, continuing from its last saved event.

With Kafka, the position is the committed offset of the consumer group. With NATS, it is a durable consumer for each partition, that is kept when the projection stops. Delete it if the projection is retired. If the stream removes old messages, a projection that has no acknowledged message left in the stream is replayed, since NATS does not tell if it missed any. For the same reason, a projection with several instances can be replayed if the stream removes messages less than 10 seconds after they are consumed.

A custom `projection.Consumer` can implement `projection.Resumer` and `projection.Positioner` to do the same. Without the first, a restart replays if the last catchup is older than the catchup window (`CatchUpOptions.CatchUpWindow`, default: 3 days). To recover while it is running, it has to support `projection.WithLostHandler`. To save its progress while live, it has to implement `projection.Tracker`; otherwise, a new catchup starts where the last one ended. Without `Positioner`, the replay stops X ago and the event bus is consumed from 2×X ago, which can miss events if the clocks differ or a transaction takes too long.

The overlap between the two sources is the reason a projection must be idempotent.

If the handler returns an error, the same event is tried again, during the replay and after it, and the events that follow wait. An event that can never be handled blocks them, so the handler should skip it, or save it somewhere else, instead of returning an error.

## Design Rationale

This section explains the reasoning behind key design decisions.

### Event Bus Challenges

One key challenge is storing events in a database and propagating them to an event bus without losing events. It's impossible to write to a database and publish to an event bus in a single transaction with guaranteed consistency.

Publishing events only after successful database insertion doesn't guarantee success, as the commit may still fail, creating inconsistency between the database and published events.

**Solution**: Write to the database first, then have a separate process capture database changes.

Two approaches are implemented: **Polling** and **Pushing** (recommended).

### Event Ordering

Initially, monotonic event IDs were intended for easy event replay when building projections.

Global monotonic events are impossible without a single-node writer (creating a bottleneck). Even with single-node writes, concurrent transactions don't guarantee order without node-level locks (creating greater bottlenecks).

**Challenges with Distributed ID Generation:**
- No guarantee of monotonic IDs between nodes due to clock skews and algorithm randomness  
- Records may not become available in ID order

	Consider two concurrent transactions relying on database sequence. One acquires the ID 100 and the other the ID 101. If the one with ID 101 is faster to finish the transaction, it will show up first in a query than the one with ID 100. The same applies to time based IDs.
	If we have a polling process that relies on this number to determine from where to start polling, it could miss the last added record, and this could lead to events not being tracked. Luckily this can be addressed by using the outbox pattern.

**Solution**: Save the position of the event bus before replaying the events, and consume from there after it. What was not available during the replay is published after that position. See [Replay](#replay).

### Event IDs

Event IDs are incremental (monotonic) to improve insert performance.

**Requirements:**
1. Monotonic per aggregate
2. Global time-based ordering

**Implementation**: [oklog/ulid](https://github.com/oklog/ulid) addresses both requirements.

Since SQL databases use numbers for incremental keys and NoSQL databases use strings/UUIDs, string-based event IDs are used.

### Change Data Capture (CDC) Strategies

Events in the event store must be forwarded to processes building projections. This requires monitoring the event store for new events.

Since the event store only allows inserts (events are immutable), CDC focuses solely on insert operations.

Two strategies are implemented: **Pushing** (recommended) and **Polling**.

#### Pushing (Recommended)

Modern databases provide change streaming capabilities. When events are inserted, change listeners capture and forward them.

**Examples:**
- MongoDB: [Change Streams](https://docs.mongodb.com/manual/changeStreams/)
- PostgreSQL: Logical replication
- MySQL: Binary logs

All change streams must support resumption from specific positions or timestamps.

**Supported databases:**
- MongoDB
- PostgreSQL  
- MySQL

#### Polling with Outbox Pattern

Polling works with any database supporting transactions. Use when databases lack change streaming or require expensive licenses.

**Process:**
1. Store events with incremental, sortable keys (monotonic per aggregate)
2. Write to both event store and outbox table
3. Poller queries outbox for new events
4. Publish events to message bus and delete from outbox

Several pollers can share one outbox. Each one takes only the events selected by its options (`poller.WithAggregateKinds`, `poller.WithDiscriminatorKV`, `poller.WithSplits`) and leaves the others for the poller they belong to. Split IDs are 1-based, as in every other filter.

**Advantages:**
- Easy to implement
- Works with all databases

**Disadvantages:**
- Network overhead with infrequent updates, reduced by polling less often while the outbox is empty
- Higher latency for the first event after a quiet period

## Performance Optimization

### Key Partitioning for Message Buses

Read sides may become bottlenecks with increased aggregates and database operations. Key partitioning distributes load across service instances.

> No stream messaging solution provides dynamic key partitioning with automatic rebalancing as nodes change.

**Implementation Example (12 partitions):**

**Forwarder Side:**
```go
// the events of an aggregate always go to the same partition, keeping their order
partition := util.CalcPartition(event.AggregateIDHash, 12) // 1 to 12
// Publish to topic#1, topic#2, ..., topic#12
```

**Consumer Side:**
Create partition slots balanced across instances. Each instance tracks all instances and adjusts slot ownership.

**Example: 3 replicas with slots `PARTITION_SLOTS=1-4,5-8,9-12`**

Formula: `x = (number of slots) / (number of members)`

- 1 instance: locks all slots (x=3/1=3)
- 2 instances: instance #1 releases 1 slot (x=3/2≈2)  
- 3 instances: each locks 1 slot (x=3/3=1)

**Limitation:** Not elastic - adding/removing partitions requires manual intervention. Start with sufficient partitions to minimize impact.

**Load Distribution Example:**
```
2 instances: #1(1-6), #2(7-12)
3 instances: #1(1-4), #2(5-8), #3(9-12)
```

Idempotency is maintained for each aggregate.

### Event Forwarder Scaling

When event write rates exceed forwarder capacity, creating additional forwarding processes distributes the load.

> Using one forwarder service per write service typically prevents bottlenecks.

#### Discriminator-Based Distribution

Filter events by discriminators (business-specific labels). Examples:
- One forwarder per aggregate type
- One forwarder per aggregate type set
- Events stored with generic labels for filtering

Each forwarder sends events to separate event bus topics.

#### Partition-Based Distribution

Distribute events across partitions and balance partitions among forwarder instances.

**Example:** 2 forwarder instances with 12 partitions = 6 partitions per instance.

```go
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
```

> Client-side balancing requires distributed locks. Redis and Consul implementations provided.

### Client Balancing for Message Buses

For message queues lacking consumer groups, the internal client balancer ensures only one worker handles messages per partition.

![Balancing Projection Partitioning](balancing-projection-partitions.png)

**Example Scenario:**
- Topic X: 2 partitions  
- Topic Y: 3 partitions
- Server #1: consumes Y1, Y2, X1
- Server #2: consumes X2, Y3

**Load Distribution Formula:** `locks = workers / instances`

Workers are distributed to prevent any instance from locking all workers. If remainder exists, instances lock additional workers only after all have their share.

**Scaling Example (4 workers, increasing replicas):**
1. Replica #1: locks all 4 workers
2. Replica #2 joins: #1 releases 2, #2 locks them  
3. Replica #3 joins: #1 and #2 each release 1, #3 locks 1
4. Additional replicas balance remaining workers

## Testing

Unit tests need nothing else. The other suites start their dependencies in Docker. The MongoDB and Kafka suites also use the `docker compose` CLI with `up --wait` support.

| Suite | Command |
|---|---|
| Unit | `go test -tags unit -race ./...` |
| PostgreSQL | `go test -tags pg -race ./...` |
| MySQL | `go test -tags mysql -race ./...` |
| MongoDB | `go test -tags mongo -race ./...` |
| Redis | `go test -tags redis -race ./...` |
| Consul | `go test -tags consul -race ./...` |
| Kafka and NATS, end to end | `go test -tags integration -race ./...` |

The MySQL suite runs on MariaDB. To run it on MySQL, set the image: `MYSQL_TEST_IMAGE=mysql:8.4 go test -tags mysql -race ./...`.

With [Task](https://taskfile.dev): `task test`, `task test-pg`, `task test-mysql`, `task test-mysql8`, `task test-mongo`, `task test-redis`, `task test-consul`, `task test-integration`, or `task test-all`.

[GitHub Actions](.github/workflows/ci.yml) runs all the suites on every pull request and on every push to `master`.

## Upgrading

Breaking changes in the latest revision:

- **`Aggregater` has a new method, `PendingEvents`.** Aggregates that embed `RootAggregate` already have it. The pending events are cleared only after they are saved, so a failed `Create` can be retried with the same aggregate.
- **`Create` and `Update` no longer return an error when only the snapshot fails.** Use `EsSnapshotErrorHandler` to receive it.
- **Split IDs are 1-based everywhere.** Stores used 0-based IDs. Callers of `GetEvents` with `SplitIDs` must add 1.
- **Migrated events are saved under the target aggregate kind**, not the original one. A migration handler that returns events of the kinds being migrated now gets an error.
- **A discriminator key must be declared** with `WithDiscriminatorKeys` to be saved or filtered on, including by a poller.
- **Poller filters are applied.** `poller.Repository.PendingEvents` takes a `store.Filter`. The MongoDB outbox stores the fields it filters on, so drain the outbox before upgrading if pollers use filters.
- **The poller polls less often while the outbox is empty**, up to every 2 seconds by default, instead of always at the poll interval. For a fixed interval, set `poller.WithMaxPollInterval` to the poll interval.
- `KVStore.Get` returns `store.ErrResumeTokenNotFound` for a missing key in every database.
- `projection.NewGrpcRepository` returns `(*GrpcRepository, error)` and has a `Close`.
- `projection.PartitionedWorkers` lost its unused `splitIds` parameter.
- The PostgreSQL and MySQL stores share their logic in `store/sqlstore`. Their `Event`, `Snapshot` and `OutboxRepository` types are aliases of the ones in that package.
- **A projection is no longer replayed only because its last catchup is older than the catchup window.** It is replayed if the message bus may no longer have the events after its last position.
- **The NATS durable consumers are kept when a projection stops**, instead of being deleted. Projections that were stopped by an older release catch up once more in their next start.
- **The tables have new columns**, added when the store is created: `idempotency_key`, with a unique index, in the events table and `state_version` in the snapshots table. MongoDB has a new index in the events collection. See [below](#adding-the-idempotency-key-to-a-large-events-table) for large tables.
- **`EsRepository` has a new method, `HasIdempotencyKey`**, and `EventStorer.Update` accepts options. Custom repositories also have to save `EventRecord.IdempotencyKey` and `Snapshot.StateVersion`, and to delete a snapshot when the function given to `Forget` returns `ErrDiscardSnapshot`.
- **The events table has a new `metadata` column**, `JSONB` in PostgreSQL and `JSON` in MySQL, added when the store is created. Custom repositories have to save `EventRecord.Metadata`, and custom sink codecs have to include `Event.Metadata`.
- **A snapshot that cannot be loaded no longer fails `Retrieve` and `Update`.** The error goes to `EsSnapshotErrorHandler`.
- **A migration keeps the discriminators of the events**, instead of replacing them with the ones of the context or of the repository. The SQL stores refuse to migrate a table with discriminators that were not declared. See [below](#repairing-the-discriminators-lost-in-a-migration) to repair events migrated by an older release.
- **`MigrateConsistentProjection` saves the no-op events with the discriminators of the aggregate.** Without them, an aggregate loaded by its tenant could not be updated after the migration. It also refuses a table with discriminators that were not declared. See [below](#repairing-the-no-op-events-without-discriminators) to repair the ones saved by an older release.
- **An error of a projection handler during the replay no longer stops the projection.** The event is tried again until it succeeds, as it already was after the replay.
- **A Kafka partition without a valid offset is consumed from its oldest message**, instead of the newest. With `NewSubscriberWithClient`, set `Consumer.Offsets.Initial` to `sarama.OffsetOldest` in the client.
- **A projection receives again everything that was published during its replay**, instead of only the last 2 minutes. In return, it no longer misses events because of different clocks, long transactions or an interrupted replay. A projection that overwrites its state without checking the event ID or the version shows old values until it catches up. See [Replay](#replay).
- **A projection that fails to start keeps trying**, instead of stopping, when the event store, the message bus or the key-value store fail.
- **A running projection catches up again if the message bus removes messages before they are consumed**, instead of silently skipping them. It starts 1 minute before its last saved progress. A projection has none until a few minutes after the upgrade, and until then it starts where its last catchup ended. While instances of an older release are still running, they can hide it by consuming the messages that are left.
- **A Kafka consumer that is running keeps trying after an error of the consumer group**, instead of stopping until the service is restarted.
- **The last minute of a replay is read with a single query.** With many events per second, reduce `CatchUpOptions.StartOffset` to use less memory. Through gRPC, the events come in several messages and the timeout is for each one. If the server is of an older release, they come in one, and the timeout may have to be raised.
- `jsoncodec` no longer changes the global jsoniter configuration.
- **The PostgreSQL feed forwards the stored events when its replication slot is missing**, including all the existing events on its first run. It needs PostgreSQL 12 or later and select permission on the events table. Its resume tokens now include an event ID. Tokens saved by older releases are accepted, but if the slot is missing all the events are forwarded again. An older release cannot read the new tokens.
- **The MySQL feed forwards the stored events when the server does not have its position in the binlog**, including all the existing events on its first run, instead of skipping the ones that are no longer in the binlog, or failing. Its user needs select permission on the events table and `REPLICATION CLIENT`. Its resume tokens now include an event ID. Tokens saved by older releases are accepted, but if their position is lost all the events are forwarded again. An older release cannot read the new tokens.
- **The MySQL feed delivers the same `CreatedAt` that the event store returns.** It was wrong for the events read from the binlog, unless the feed and the database server had the same time zone. The messages already published are not corrected.
- **The MySQL feed only reads its own events table.** It also forwarded the events of the tables with a longer name, such as `events_old`, and of the ones with the same name in other databases of the server. `DBConfig.Database` is now mandatory.
- **The MongoDB feed forwards the stored events when the server does not have its position in the oplog**, including all the existing events on its first run, instead of failing, or skipping the ones that are no longer in the oplog. Its user needs read permission on the events collection. Its resume tokens now include an event ID. Tokens saved by older releases are accepted, but if their position is gone all the events are forwarded again. An older release cannot read the new tokens.

### Adding the idempotency key to a large events table

The store creates the column and the index when they do not exist. In PostgreSQL, creating the index blocks the writes to the table until it is done, and the user needs to own the table. To avoid it, create them before upgrading. An older release keeps working with them.

```sql
-- PostgreSQL. Replace 'events' with the name of the table
ALTER TABLE events ADD COLUMN idempotency_key VARCHAR(255) NULL;
CREATE UNIQUE INDEX CONCURRENTLY events_idem_key_uk ON events (aggregate_id, idempotency_key) WHERE idempotency_key IS NOT NULL;

-- MySQL
ALTER TABLE events ADD COLUMN idempotency_key VARBINARY(255) NULL;
CREATE UNIQUE INDEX evt_idem_key_uk ON events (aggregate_id, idempotency_key);
```

With MySQL, upgrade the services that run the feed before adding this column or the `metadata` one. The feed of older releases stops when it reads the events from before a column was added.

With MongoDB and `WithSkipSchemaCreation`, create the index by hand.

```js
db.events.createIndex(
  { aggregate_id: 1, idempotency_key: 1 },
  { name: "unique_idempotency_key", unique: true, partialFilterExpression: { idempotency_key: { $exists: true } } }
)
```

### Repairing the discriminators lost in a migration

In older releases, the events created by `MigrateInPlaceCopyReplace` did not have the discriminators of the ones they replaced. In SQL they had the ones of the context or of the repository that ran the migration, and in MongoDB the ones of the repository. An aggregate could no longer be found by its tenant, or could be found by another.

The replaced events are still in the table, so the values can be recovered. This is for the key `tenant`, when all the events of an aggregate have the same value, which is the normal case. If a migration was meant to change the discriminator, don't run it. Make a backup, stop the writes and repeat it for each key.

```sql
-- PostgreSQL. Replace 'events' and 'snapshots' with the names of the tables
UPDATE events e SET disc_tenant = o.disc_tenant
FROM (
	SELECT aggregate_id, MAX(disc_tenant) AS disc_tenant FROM events
	WHERE migration > 0 AND migrated = false AND kind <> 'Invalidated' GROUP BY aggregate_id
) o
WHERE e.aggregate_id = o.aggregate_id AND e.migration = 0;

-- MySQL
UPDATE events e JOIN (
	SELECT aggregate_id, MAX(disc_tenant) AS disc_tenant FROM events
	WHERE migration > 0 AND migrated = false AND kind <> 'Invalidated' GROUP BY aggregate_id
) o ON e.aggregate_id = o.aggregate_id
SET e.disc_tenant = o.disc_tenant
WHERE e.migration = 0;

-- both, if there are snapshots. They are created again
DELETE FROM snapshots WHERE aggregate_id IN (SELECT aggregate_id FROM events WHERE migration > 0);
```

The events that were already forwarded are not corrected. Rebuild the projections that select events by discriminator.

### Repairing the no-op events without discriminators

In older releases, the no-op events added by `MigrateConsistentProjection` had no discriminators. If an aggregate was saved with a tenant, updating it with that tenant in the context always fails with `ErrConcurrentModification`, because the no-op event is not loaded but its version is taken.

This gives them the value of the event before them, for the key `tenant`. Make a backup and repeat it for each key. If the events also lost their discriminators in a [migration](#repairing-the-discriminators-lost-in-a-migration), repair that first.

```sql
-- PostgreSQL. Replace 'events' with the name of the table
UPDATE events n SET disc_tenant = (
	SELECT e.disc_tenant FROM events e
	WHERE e.aggregate_id = n.aggregate_id AND e.aggregate_version < n.aggregate_version AND e.kind <> 'NoOp'
	ORDER BY e.aggregate_version DESC LIMIT 1
)
WHERE n.kind = 'NoOp' AND n.disc_tenant IS NULL;
```
