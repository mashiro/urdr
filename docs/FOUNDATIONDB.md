# FoundationDB domains and shards

Build with `go build -tags=fdb`, cgo enabled and FoundationDB 8.0.1
C headers and client library installed. Use the matching server and
[Go binding](https://github.com/apple/foundationdb/tree/8.0.1/bindings/go)
pinned in go.mod. Ordinary builds and PostgreSQL Apps need none of these.

The 8.0.1 binding supports API versions 200 through 800. The client
and its C placement probe retain API 740 to preserve process-wide
behavior. Neither uses features introduced in API 800. This does not
imply that different server releases can share a cluster.
The [native tests](../proofs/foundationdb/README.md) exercise both paths.
The placement probe copies each address pointer into aligned storage
because [the upstream Go call](https://github.com/apple/foundationdb/issues/14894)
can still fail pointer checks on Linux arm64 with 8.0.1.

## Embedded store

Use `OpenStore` for the same application and worker engine as an embedded
PostgreSQL store. A single App connects directly to the database. Start
additional Apps with the same cluster file, domain, source, shard count
and reactor registrations. Set the shard count between 1 and 256.

```go
db, err := foundationdb.OpenStore(clusterFile, "orders", "orders-a", 64)
if err != nil {
    return err
}
app := urdr.New(db)
// Register stream types, commands and workers here.
if err := app.Migrate(ctx); err != nil {
    return err
}
app.Run(ctx)
return ctx.Err()
```

The store accepts multiple stream types. The pair of type and ID names a
stream. Command IDs are scoped to the whole store. Use a distinct ID for
each logical request and reuse it with the same payload after a timeout
or lost reply. The transaction may already have committed. Retain command
outcomes longer than the maximum resend window.

A command checks the expected versions of both streams and changes their
heads, events, shard counters, snapshots, unique claims and outcome in a
single transaction. A rejected command can record its outcome without
moving either stream. A conflict can repeat the transaction and the
decision. Keep both free of external effects. Application SQL runs on the
application's own connection. See [the API migration notes](API.md#13-the-adapter-contract).

Each touched shard allocates a contiguous sequence by updating its head.
Concurrent writers to a hot shard contend on that key even when they
change different streams. A two-stream write can contend on two heads.
Additional workers can distribute independent work. They cannot increase
one shard's write concurrency. The timer worker reads an ordered deadline
index. Administrative request IDs share a counter within the domain.
Some administrative listings, outcome cleanup and request scans still
read a whole key range. Measure those operations with the intended data
volume. No distributed throughput or failover rate is implied.

Observers, replay, relays, reactions, steps, Send, scheduling, persistent
pause and failure controls use the same APIs as on PostgreSQL. Run
`ServeEvents` for external subscribers and `AdminServer` for the management
service and console. Progress and the reaction's internal writes commit
together after a position check. Application writes, remote commands and
broker acknowledgements remain separate commits. A crash can repeat
delivery. Deduplicate on the full source-scoped position in the destination.
Await confirms the named follower passed a position, including skipped
events. A skip does not establish that an external write succeeded.

Keep App clocks synchronized. The store uses host UTC for timestamps,
retention, timer deadlines and lease expiry. Clock skew can change
cross-shard timer ordering or cause early claims. Sequence checks protect
progress even if workers overlap. The 20-second leases are renewed every
four seconds. A stopped process leaves its claims until expiry. Notifications
poll heads and control counters every 50 ms. A database outage affects
every domain there. Operations fail or retry and resume from durable
positions when service returns. Independent databases have independent
failure boundaries.

The adapter sets a five-second transaction timeout and a retry limit of 20.
Large JSON values use 80,000-byte chunks within the original transaction.
FoundationDB key and aggregate transaction limits still apply. Allow for
base64 expansion, both log and history entries and all indexes. Large
appends, deletes and long reads can fail. Never split an atomic command
into independent commits to work around these limits.

### Recovery and format selection

`OpenStore` reserves the domain and source using the same two reservation
keys as `Open`. Its format is `store-v1`. Either opener rejects the other's
format, even during concurrent first use. The embedded keys start with
`("urdr-store", domain)`. Overflow keys start with `("urdr-chunks", "urdr-store", domain)`.
The reservations start with `("dense", "layout", domain)` and
`("dense", "source", source)`. Keep all of them in the same consistent backup.

Fence writers and workers before switching databases. Restore the full
backup to an isolated destination. Reopen with the original identifiers
and shard count, check readiness, compare heads, claims and worker positions
and replay a known command ID before enabling traffic. Reconcile external
effects after a restore. Never run two writable copies of a source. To roll
back before accepting new writes, stop the destination and reopen the
untouched original. After new writes, reconcile those writes first.

There is no in-place conversion from PostgreSQL or the cluster client,
no automatic movement of existing streams and no live change of shard
count. Use a fresh domain and source when changing formats. Plan a separate
migration of history, outcomes, claims, timers and subscriber checkpoints.
The cluster client's stamp audits and grants below are specific to `Open`.
Embedded readiness checks the binding and connectivity.

## Cluster client

The Go binding caches database handles by cluster file. Use a dedicated
cluster file because Open sets a five-second transaction timeout and a
retry limit of 20 on that handle. Reuse the client across requests.

A single App can issue independent cart and task commands with the same
stream ID and command ID. Supply stable IDs on retries. Each command
commits separately, so the cart can exist even if task creation fails.

```go
package example

import (
    "context"

    "github.com/mashiro/urdr"
    "github.com/mashiro/urdr/examples/cart"
    cartv1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
    task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
    "github.com/mashiro/urdr/examples/starter/tasks"
    "github.com/mashiro/urdr/store/foundationdb"
)

func create(ctx context.Context, file, id, commandID string) error {
    client, err := foundationdb.Open(file, "work", "work-east-1", 3, "cart", "task")
    if err != nil {
        return err
    }
    app := urdr.ConnectClient(client)
    carts := urdr.NewStream[cart.Cart, *cartv1.CartEvent](app, "cart")
    stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
    command := task.NewTaskServiceCreateTaskCommand(stream, tasks.Task.Create)
    createCart := cartv1.NewCartServiceCreateCartCommand(carts, cart.Cart.Create)
    if _, err := createCart.Execute(ctx, cartv1.CreateCartRequest_builder{
        CartId: id, CommandId: commandID,
    }.Build()); err != nil {
        return err
    }
    _, err = command.Execute(urdr.WithActor(ctx, "alice"), task.CreateTaskRequest_builder{
        TaskId: id, CommandId: commandID, Title: "Pack order",
    }.Build())
    return err
}
```

See [TestTasks and TestRelayAndSaga](../store/foundationdb/client_test.go) for
two writers, a lost response, a cold `State` read, `Observe`, `ObserveTo`,
cross-stream sagas with `SendDelivery` and `Delivery.EffectKey`, broker outbox
relays (`NewRelay`, `Publish`, `Relay.Await`), `Run`, `Await`, `App.Status`,
`urdrtest.Settle`, and `foundationdb.Audit`. The client implements all
`ClusterService` operations directly (`ReadHistory`, `ReadStreamPage`,
`LookupDecision`, `CommitDecision`, `Pull`, `RenewGrant`, `Ack`, `Passed`,
`CaptureReplay`, and `ReadReplay`) as well as `urdr.ClusterStatus` (enabling
`App.Status`, `urdrtest.Settle`, and OpenTelemetry `urdr.lag.events` /
`urdr.stopped` metrics), including per-stream snapshots (up to 64 KiB; larger
snapshots are skipped without failing the commit) when `SnapshotEvery` is
configured and adaptive sharded background pruning of ephemeral unkeyed
outcomes after one hour (use `foundationdb.OpenWithOptions` with
`foundationdb.WithOutcomeRetention` to expire explicit command outcomes as well
— positive values below 10s are raised to 10s, and after expiry a retried or
redelivered command with the same key executes again, so size retention above
your maximum retry and redelivery window). For fast unit and integration tests
without a running FoundationDB server or cgo, pass
`urdrtest.NewCluster(streamTypes...)` to `urdr.ConnectClient`. App.Store returns
nil and App.Migrate does nothing. App.Check verifies the durable binding and
fails with `DataLoss` if the log audit has halted the cell; it does not certify
delivery progress. Use an embedded store for multi-stream commands, Unique,
timers and step-recorded reactions. The storage server
CLI and dynamic placement remain PostgreSQL features.

## Write and delivery limits

Open atomically binds layout 17, a durable source ID, 1–256 shards and
a nonempty set of distinct stream types to the domain. Reordering the
types is safe. Changing the set, source or shard count fails on reopen.
Use a fresh domain and source for a new layout. There is no migration
from layout 16 or live resharding. Names and IDs must be nonempty UTF-8
of at most 512 bytes. The packed configuration must fit in 64 KiB.

Heads, command outcomes and history directories use separate type and ID
tuple fields. `store.Shard` hashes both fields. Types share each shard's
log and subscriber cursor. A position contains the source, a one-byte
shard number, the transaction stamp and an event ordinal unique within
the packet. Delivery follows log order within a shard. There is no order
across shards. A reactor advances past types it does not observe. Keep
the same handlers on all workers sharing a reactor name.

A decision can contain up to 256 events and fit in a 1 MiB request
(excluding snapshots larger than 64 KiB, which are skipped on FoundationDB).
Each encoded record and outcome including stamp must fit in 64 KiB. The
client can group up to eight different streams in one transaction. An
admitted write may complete after cancellation. Retry the same command ID
with the same payload to resolve uncertain results.

Each subscriber has durable per-shard grants. Commit application effects
before returning success and deduplicate on the full Delivery.Position.
The grant lasts ten seconds with a 1 s clock skew allowance. While a slow
handler runs, the client automatically renews its grant up to a maximum
grant age of five minutes by default (configurable via
`foundationdb.WithMaxGrantAge`; after that cap `RenewGrant` returns
`Aborted` and the client cancels the batch context). Keep clocks
synchronized and handlers bounded. A lost acknowledgement or expired grant
can cause redelivery. Await confirms progress through the token on its
shard. It cannot make external effects atomic with the acknowledgement.

Delivery RPCs renew the shared audit incrementally in parallel across shards
from each shard's recorded `audit_cut` watermark, with proactive background
renewal after 45 seconds and singleflight coalescing with exponential backoff
on failure. Call `foundationdb.Audit(ctx, client)` to run an on-demand full
audit from offset 0 across every shard. If audit renewal lags past the
90-second validity window, delivery RPCs return retryable `Unavailable` until
renewal succeeds. A detected shard log or directory integrity failure writes
`"halt"` to the cell's audit key so `Check()` (`/readyz`), `CommitDecision`,
and all delivery RPCs fail with `DataLoss`. A corrupt subscriber `lane` is
isolated by marking only that subscriber lane halted without halting cell
writes or unrelated subscribers. Stop writers, investigate and recover a
consistent copy before clearing a cell halt (see [OPERATIONS.md](OPERATIONS.md#foundationdb-audit-and-recovery)).
Never clear a halt to bypass verification.

## Where a decision spends its time

When the caller's span is recording, a lookup and a commit add where
their storage transaction spent its time, in microseconds. A commit
adds `urdr.fdb.tx.attempts`, `urdr.fdb.tx.issue_us` (sending the reads),
`urdr.fdb.tx.read_us` (waiting for them), `urdr.fdb.tx.stage_us` (staging
the writes) and `urdr.fdb.tx.commit_us` (waiting for the commit). A
retried transaction reports its last attempt. `urdr.fdb.tx.hinted` marks
a reused read version. Through the co-located client the span also has
`urdr.fdb.packet` (decisions sharing the transaction), `urdr.fdb.queue_us`
(waiting for the packet to leave) and `urdr.fdb.dispatch_us`. A packet
whose members committed separately has no transaction steps, and
`urdr.fdb.tx.split` marks a shared attempt that fell back to them. A
lookup adds `urdr.fdb.lookup.attempts`, `issue_us`, `outcome_us` and
`head_us` under the same prefix. Nothing is recorded for a caller
without a recording span.

## Connected commands

The [Fleet workload](../tools/fleet/fdbload/main.go) runs generated
commands beside the client with the default lookup. An App opts into
[speculative execution](API.md#speculative-execution) per command. The
[historical comparisons](FDB_HISTORY.md) use different workloads and layouts.

## Ownership and recovery

Reserve the database keyspace for the adapter. Assign every independent
log a unique source. The binding only protects one database. Independent
databases can both accept the same source and domain. Route a domain to
one writable database and keep its cluster file stable. A hot stream
contends on its head and a hot shard shares subscriber progress. A database
outage interrupts its domains. There is no automatic failover to a second
database. New domains can start on new databases. To move existing data,
stop and fence the old writers and consumers, copy the complete database
including source bindings, outcomes and grants, verify the restored log
and application receipts, then switch routing before resuming. Keep the
old copy offline. The [bounded models](../proofs/foundationdb/README.md)
cover fixed ownership, typed routing, cursor isolation and stamp ordering.
