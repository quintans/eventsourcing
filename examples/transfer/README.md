# Money transfer

An example of a process manager. It moves money between two accounts, which are different aggregates and are saved in different transactions. If the destination refuses the money, it is given back.

## How it works

`Process` is run as a [projection](../../README.md#projection), but instead of updating a read model it changes aggregates. Its memory is an aggregate as well, the [Transfer](transfer.go). For each event, it does one of two things:

1. **The transfer decided something**, so an account is asked to do it.
2. **An account answered**, so the transfer decides what to do next.

```text
 Transfer                      Account
 TransferRequested ──────────► MoneyDebited, or DebitRefused
 CreditApproved ◄───────────── MoneyDebited
 TransferFailed ◄───────────── DebitRefused

 CreditApproved ─────────────► MoneyCredited, or CreditRefused
 TransferCompleted ◄────────── MoneyCredited
 RefundApproved ◄───────────── CreditRefused

 RefundApproved ─────────────► MoneyRefunded
 TransferFailed ◄───────────── MoneyRefunded
```

## Why it is built this way

- **Only one aggregate is changed for each event.** If the same event debited one account and credited the other, a crash in between would leave the work half done. Here, each step is an event that is already saved, so it is delivered again until the next one is saved.
- **Every change has an [idempotency key](../../README.md#idempotent-changes)**, with the transfer and the step. An event delivered twice does not debit twice. The key does not use the ID of the event, because an event that is replaced by a [migration](../../README.md#event-migration) is delivered again with another ID.
- **A refusal is an event, not an error.** The process has to know about it, and it has to be the same answer in every repetition. With an error, a repetition could find enough money and debit an account of a transfer that already failed.
- **An error means "try again".** The event is delivered again, and the ones after it wait. What can never succeed must not be an error in the handler. This is why `Request` checks that both accounts exist.
- **Version conflicts are retried in the handler.** They are solved right away, while an error makes the events that follow wait longer.
- **Discriminators and [metadata](../../README.md#event-metadata) are passed on.** What the process saves belongs to the same tenant and request, and `causation_id` has the ID of the event that caused it.

## Deadlines

A transfer can wait for too long, for instance because the process is stopped. After a time limit, it is [stopped](deadlines.go):

- **The deadline is saved in the transaction that saves the event**, by a transaction handler, so no transfer is left without one. It is removed when the transfer ends or starts a refund.
- **A periodic job refuses the step that the transfer is waiting for**, in the name of the account. The rest is as in any other refusal: the transfer fails, with a refund if the money was already taken.
- **The refusal has the idempotency key of the step**, so there is only one answer. If the account already did it, but the transfer does not know yet, the refusal does nothing. If the refusal came first, the step is not done when its event is delivered.

The job can run in several instances. The deadlines are only for PostgreSQL and MySQL. For another database, implement `Deadlines`.

## Running it

```go
deadlines, _ := transfer.NewSQLDeadlines(ctx, db, "transfer_deadlines")
repo, _ := postgresql.NewStore(db.DB, postgresql.WithTxHandler(transfer.DeadlineHandler(deadlines, time.Hour)))

process, _ := transfer.NewProcess(repo)
go process.WatchDeadlines(ctx, deadlines, time.Minute, func(err error) { logger.Error("Expiring transfers", "error", err) })
projector := projection.Project(logger, lockerFactory, repo, subscriber, process, kvStore, 1)
_, _ = projector.Start(ctx)

id, _ := process.Request(ctx, from, to, 30)
```

`Request` returns before the money is moved. Load the transfer, or project its events, to know how it ended.

The [tests](process_test.go) use the in-memory store and deliver the events in random order, repeated, with crashes before and after saving, and with deadlines that end at any moment. They don't need Docker:

```sh
go test -tags unit ./examples/transfer
```

[Another test](../../test/integration/kafka/transfer_test.go) runs it with a database and Kafka, and [another one](../../test/pg/transfer_deadlines_test.go) has the deadlines in PostgreSQL.

## Adapting it

- **If the process creates aggregates**, derive their ID from the event, for example by putting it in the decision, and treat `ErrConcurrentModification` as already created. It has to be a new ID: aggregates of different kinds cannot share one, because they are in the same table, and it would look as if the aggregate was already created.
- **It handles the past.** In its first start, a projection receives all the stored events. If there are old ones that must not be acted upon, skip them in the handler.
