# From the replay to the message bus without losing events

Status: implemented.

## Summary

A new projection replays the event store and then switches to the message bus. The switch is decided by comparing clocks, and it can lose events without an error.

The proposal is to record the position of the message bus **before** reading the event store, and to start consuming from there. What is saved too late to be in the replay is published after that position. It no longer depends on the clocks being right, and the databases and feeds do not change.

The cost is more repeated events after a long replay. See [Trade-offs](#trade-offs).

## How it worked before

1. Replay the events with an ID up to 1 minute ago (`StartOffset`).
2. Consume the messages published since 2 minutes ago, counting from the start of the replay.
3. On a restart, continue from the last position, or replay again if the bus no longer has it.

This is right only if all of these are true:

- The clocks of the writers, of the forwarder and of the projection differ by less than 1 minute.
- No transaction takes longer than 1 minute.
- The message bus keeps the messages for longer than the replay takes. It is assumed to be 3 days (`CatchUpWindow`) and is not checked.

## What goes wrong

All of these were reproduced: 1 to 4 with the code of the projections and a simulated bus and event store, and 5 to 7 with the subscriber and a Kafka server. None of the losses returns an error.

| # | Situation | Result |
| --- | --- | --- |
| 1 | The clock of a writer is 5 minutes ahead, and the event was saved 3 minutes before the replay | Lost: its ID is too recent for the replay and its message is too old for the bus |
| 2 | The clock of the forwarder is 5 minutes behind, and the event was saved 30 seconds before the replay | Lost, for the same reason |
| 3 | A replay is interrupted, and an event with an older ID is committed before it continues | Lost: the replay continues after that ID, and the message is older than 2 minutes |
| 4 | The handler fails once during a replay | The projection stops, and nothing starts it again. The same failure after the switch is retried |
| 5 | The bus removes messages while the replay is running | Lost: consuming starts at the oldest message that is left |
| 6 | The committed offset expires while the projection is stopped or behind | Kafka continues from the **newest** message, skipping even the ones that it still has. A restart of the projection detects it, but a rebalance does not |
| 7 | A partition is added to the topic of a running projection | The messages published to it before the projection notices are lost |

6 and 7 have the same cause: the default of the Kafka client for a missing or invalid offset is the newest message.

Step 1 of the plan fixed 4 and 7, and step 2 fixed 1, 2, 3 and 5. Step 3 fixed what was left of 6: the messages that the bus had already removed.

## Proposal

```text
bus            ──────────────┬────────────────────────────►
                             │ position           consume from here
                             ▼
projection     record position ─► replay the event store ─► consume
```

1. **Record the position** of every partition of the bus, and save it before reading anything.
2. **Replay** all the events, without a limit in the recent ones.
3. **Consume** from the recorded position. If the bus no longer has it, go back to 1.
4. **Mark the catchup as done**, only after the bus has accepted the position.

### Why it does not lose events

An event is published only after its transaction is committed, by the feeds and by the outbox. So, for any event:

- if the replay could see it, it was replayed;
- if not, it was committed after the replay read that part of the event store, so it was published after the recorded position, and it is consumed.

Many are both, and are delivered twice. None is neither. The IDs and the clocks do not matter.

### The exception, and the overlap

The argument needs an event to be visible to the replay by the time it is published, and databases do not promise it. With PostgreSQL waiting for a synchronous standby, logical replication delivered an event while other sessions could not read it yet. MySQL also writes the binlog before the changes become visible, but the effect was not tested.

So the recorded position is the **earlier** of the current end of the bus and where the bus was 1 minute ago. This keeps `StartOffset`, with a new meaning. A wrong clock changes the size of the overlap, but it cannot move the start after the end of the bus. An event that takes longer than the overlap to become visible can still be missed.

### Interrupted replays

A replay does not start again from the beginning. Two things are saved:

- **The progress in the event store**, as today: the last event handled by each split, saved every second (`UpdateResumeInterval`). After a restart, the replay continues exactly after the earliest of them.
- **The position of the bus**, recorded once and kept until the catchup is done. A replay that continues hours later still consumes from the first position.

There is no safety margin, because the first position makes it unnecessary. An event that was committed after the replay went past its ID was also published after the first position, so it is consumed, however long its transaction took. This fixes 3.

**If the position expired**, that is no longer true: the message of such an event may be one of those that the bus removed. A new position is recorded and, only in this case, the replay continues 1 minute before its last saved event. It makes a loss less likely, but does not exclude it: an event is missed if it was committed later than the margin allows. The retention of the bus should be longer than a replay takes, and a warning is logged when this happens.

### Order of the events of an aggregate

The replay reads pages ordered by ID. An event committed late can have an ID from a page that was already read, while the next event of the same aggregate is in a later page. The handler would receive version 3 and only later version 2. The limit of 1 minute hides this today, so it cannot just be removed.

- **Pages** are read as today, up to 1 minute ago.
- **The rest** is read with a single query. In PostgreSQL and MySQL it sees one moment of the database, where version 3 is never without version 2.

MongoDB does not guarantee it for a query that returns several batches, unless it uses a snapshot session. No event is lost, but the order can be wrong until the bus delivers them again.

The whole replay could be a single query, but a long one prevents PostgreSQL from cleaning old rows, and MongoDB keeps a snapshot for only 5 minutes by default.

Progress is saved only while reading the pages. If the last part is interrupted, it is read again.

### Failures

- **Event store, bus or resume store, before the switch:** try again, with a growing interval, continuing from the saved progress.
- **Handler, during the replay:** retry the same event, with a growing interval, until it succeeds or the projection is stopped. It is what happens after the switch.
- **Messages lost after the switch:** the consumer stops, instead of skipping them, and tells the projection, which does what it does in a restart: if the bus still has everything after the last position it resumes, otherwise it starts another catchup. With several instances, each one that notices it stops, one does the catchup, and the others check again after it.
- **Where a new catchup starts:** at the [progress of the live projection](#progress-of-a-live-projection), instead of where the last catchup ended, which can be months ago.
- **Another instance is replaying:** the lock of the catchup is kept until the bus accepts the position, as today.

### Progress of a live projection

Messages do not arrive in the order of the IDs, and one partition can be stuck while the others continue. So the last handled event does not tell that the ones before it were handled. Every minute, an instance of the projection:

1. takes note of the latest event it handled, and then of the end of the bus in all the partitions;
2. from then on, checks if the projection has consumed everything until that end, whatever the instance;
3. when it has, saves the event, less a margin (`RecoveryMargin`, 1 minute by default), and starts again.

What was not in the bus at step 1 was published later. It can only have an ID before the saved one if it took longer than the margin to reach the bus, or if the clocks differ by more than that. Even then, it is only missed if the bus also removes its message before it is consumed. If the forwarder stops, no newer events are handled and the progress does not advance. The exception is having several forwarders, when only some of them stop.

A larger margin only costs repeated events, and only in a recovery. It should be raised if there are transactions of more than 1 minute, or several forwarders that can stop separately.

The progress has its own key, `<projection>:<topic>#live`, because the tokens belong to the catchup. It is only used when a new catchup starts. An interrupted one continues from its own progress.

## API

A consumer opts in with a new interface, as it does with `Resumer`. Custom consumers that do not implement it work as today.

```go
// Positioner is implemented by a Consumer that can start from a recorded position.
type Positioner interface {
	// Position returns the end of the message bus, or where it was before the overlap, whichever comes first.
	// Its format is private to the consumer.
	Position(ctx context.Context, overlap time.Duration) (string, error)
	// CheckPosition returns ErrPositionExpired if the message bus no longer has all the messages after the position.
	// It is called before an interrupted replay continues.
	CheckPosition(ctx context.Context, position string) error
}

// WithStartPosition makes StartConsumer start from a recorded position.
// It returns ErrPositionExpired if the message bus no longer has all the messages after it.
func WithStartPosition[K eventsourcing.ID](position string) ConsumerOption[K]

// WithLostHandler sets the function called when a running consumer finds out that it missed messages.
// It is called once, with ErrMessagesLost, after the consumer has stopped.
func WithLostHandler[K eventsourcing.ID](lost func(error)) ConsumerOption[K]

var ErrPositionExpired = errors.New("the message bus no longer has the position")
```

```go
// Tracker is implemented by a Consumer that can tell what a projection has already consumed.
type Tracker interface {
	// End returns the current end of all the partitions, including the ones consumed by other instances.
	End(ctx context.Context) (string, error)
	// Consumed reports whether the projection, in any of its instances, consumed all the messages before the end.
	Consumed(ctx context.Context, projectionName, end string) (bool, error)
}
```

`Projection`, `Project` and the databases keep their interfaces. `CatchUpWindow` is used only by consumers without `Positioner`.

| | Kafka | NATS |
| --- | --- | --- |
| Position | Next offset of each partition | Next sequence of each stream, and when the stream was created |
| Overlap | Offset by timestamp | Sequence by time, read from a temporary consumer |
| Start | Commit the offsets when the group starts, as today | Replace the durable consumer, starting at the next sequence |
| Expired | The oldest offset is after it, or the end is before it | The first sequence is after it, or the stream was created again |
| Lost after the switch | The group has an offset, but the client did not start from it because it is invalid. Or there is no offset and the partition no longer has its first message | The stream no longer has the message after the last one known to be handled |

In NATS, a gap in the sequences is not enough, because other instances may have handled the missing ones, and the server moves the position of the consumer over removed messages. Each instance keeps the last sequence that it knows to be handled. It is updated with the messages it handles and, every 10 seconds or when there is a gap, with the position of the consumer, which is only trusted if the stream still has the message after the known one. In doubt, the messages are considered lost.

To know what was consumed, Kafka has the committed offsets of the group and NATS the acknowledged position of the durable consumers, with the same care about removed messages.

The position is saved in the same `KVStore` as the resume tokens, under `<projection>:<topic>#position`. It is replaced at the start of every new catchup. The tokens do not change, so an older release can still read them.

### Upgrading

- A projection that finished its catchup is not affected.
- One that was interrupted has no position. It records one and continues 1 minute before its last saved event.
- The gRPC repository has to receive the last part of the replay in one message. The client no longer limits the size to 4 MB, but the timeout, by default 10 seconds, may have to be raised, or the call changed to a stream.

## Trade-offs

- **More repeated events.** Everything published during the replay is delivered again. After a replay of 2 hours, it is 2 hours of events instead of 2 minutes. Projections must already be idempotent, but one that overwrites its state without checking the event or its version shows old values until it catches up. This has to be in the release notes.
- **The last minute of events is read at once.** At 1,000 events per second it is around 60,000 events in memory. A smaller `StartOffset` reduces it.
- **The replay must read from the primary database.** A replica that is behind can miss events that were published before the recorded position. This is already true today, for a replica more than 1 minute behind.

## Alternatives

- **Larger margins.** Simple, but it only makes the losses less likely, and does nothing for 4 to 7.
- **Compare positions of the database**, such as the WAL or the binlog. Every message would need one, each database has a different kind, and the outbox has none. It would avoid most repeated events, but projections have to be idempotent anyway.
- **Start at the exact end of the bus**, without an overlap. Fewer repeated events, but it can lose the ones that are published before they are [visible](#the-exception-and-the-overlap).
- **Record another position every time a replay is interrupted**, relying on a margin in the event store. Fewer repeated events, but it loses the ones of longer transactions.
- **Refuse to replay while the consumer group is running.** Safer, but it would get in the way of rolling deployments, and the lock already avoids two replays at the same time.
- **A sequence number for all the events.** It would need all the writes to wait for each other. See [Event Ordering](../../README.md#event-ordering).

## Plan

Each step is a pull request that is useful without the next ones.

1. **Fixes that do not need the design** (done). Retry the handler during a replay (4). Use the oldest message when Kafka has no valid offset, which fixes 7 and avoids the worst of 6.
2. **The handoff**, in the projector, Kafka and NATS (1, 2, 3 and 5) (done). It also keeps trying when the event store, the bus or the resume store fail, instead of stopping the projection.
3. **Recovering from messages lost after the switch** (6) (done).

### Tests

- Each situation of the table, as a test that fails before the change.
- A simulation with the in-memory store and a simulated bus: random commit delays, clocks, interruptions and retention. Every event must be handled, and in the first delivery of each one, the versions of an aggregate must be in order. Orders that depend on an expired position or on a transaction longer than the margin are left out.
- A replay that is interrupted continues exactly from its progress. If the position expired, it continues 1 minute before.
- A replay with constant writes, interrupted in the middle, with Kafka and NATS, reading from MySQL.

## Decisions

1. **What is published during the replay can be delivered again.** It is what allows the clocks to be ignored.
2. **A restart continues exactly from the last saved progress**, without a margin, because the first position of the bus is kept.
3. **If the position expires during a replay, the replay continues 1 minute before its last saved progress.** Starting again would not miss the events of long transactions, but it might never finish if the replay takes longer than the retention.
4. **A live projection saves its progress, and a new catchup starts from there with a margin.** Unlike an interrupted replay, there is no kept position of the bus that makes the margin unnecessary.
