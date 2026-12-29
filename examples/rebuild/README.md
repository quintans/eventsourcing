# Rebuilding a projection without downtime

An example of how to change a projection while it is being used. The first version has the balance of each account of the [money transfer](../transfer/README.md) example. The second one also has the number of transfers that the account refused, which is only in the old events, so all of them have to be handled again.

The new version is built next to the one in use, and the readers are switched to it when it has everything that the other one has.

## How it works

1. **Each version has its own table, name and progress** ([projection.go](projection.go)). With a new name, the projector replays all the events, without touching the version in use.
2. **The readers use a view**, which points to the table of one version. They don't know which.
3. **`ReplaceWith` changes the view** ([switch.go](switch.go)) in a transaction. It blocks the writes of the old version, waits until the new one has the same events of every account, and only then changes the view. Readers are not blocked while it waits, and never see an account go back in time.
4. **`Retire` removes the old table**, unless the view still uses it.

If the new version is still replaying, `ReplaceWith` returns `ErrBehind` and nothing changes. Call it again later. The old version stops being updated while it waits, so the time should be short, such as a few seconds.

## Running it

First, both versions run:

```go
v1, _ := rebuild.New(ctx, db, "balances", rebuild.V1())
_ = v1.Publish(ctx) // only does something if there is no view
projection.Project(logger, lockerFactory, repo, subscriber, v1, kvStore, 1).Start(ctx)

v2, _ := rebuild.New(ctx, db, "balances", rebuild.V2())
projection.Project(logger, lockerFactory, repo, subscriber, v2, kvStore, 1).Start(ctx)
```

Then, for instance from a command or an endpoint for the operators:

```go
if err := v1.ReplaceWith(ctx, v2, 5*time.Second); errors.Is(err, rebuild.ErrBehind) {
	// not yet
}
```

In the next release, without the projector of `v1`, call `v1.Retire(ctx)`.

The [test](../../test/pg/rebuild_test.go) replaces the version while the accounts are changing, with readers that check that the balance never goes back. It needs Docker:

```sh
go test -tags pg -run Rebuild ./test/pg
```

## Adapting it

- **Each row has the version of its aggregate.** It is what skips the events that are delivered again, and what tells if a version is behind. If a row has data of several aggregates, keep these versions in another table, changed in the same transaction.
- **The version has to change with every event of the aggregate**, even with the ones that do not change the read model. Otherwise, two versions interested in different events can never be compared.
- **A view can only be extended**, with new columns at the end. To remove or change a column, use a view with another name, and let the readers move to it. For the same reason, to go back to a version with fewer columns, the view has to be created again.
- **Never use the number of a version again.** Its progress is still in the key-value store and in the message bus, so it would not replay the events. With NATS, delete the durable consumers of the version that was retired.
- **Another database** needs its own way of blocking the writes of the old version and of changing what the readers use in a single step.
