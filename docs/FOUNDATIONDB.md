# FoundationDB domains and shards

Building either FoundationDB package or checking the entire repository
requires cgo, a C compiler, the C headers and the native client library.
Install the [FoundationDB 8.0.1 client package](https://github.com/apple/foundationdb/releases/tag/8.0.1)
for your platform. On macOS the package supplies the headers under
`/usr/local/include/foundationdb` and `libfdb_c.dylib` under `/usr/local/lib`.
On a disposable Debian or Ubuntu runner, `sudo scripts/install-fdb-client`
verifies the client package against the [pinned hashes](../tools/fleet/fdb-release.sh)
and installs its files. The client library must also be available at runtime.
Use the matching server and [Go binding](https://github.com/apple/foundationdb/tree/8.0.1/bindings/go)
pinned in go.mod. The CLI and PostgreSQL applications need none of these.

The 8.0.1 binding supports API versions 200 through 800. The client
and its C placement probe retain API 740 to preserve process-wide
behavior. Neither uses features introduced in API 800. This does not
imply that different server releases can share a cluster.
The [native tests](#run-tests-against-a-local-cluster) exercise both paths.
The placement probe copies each address pointer into aligned storage
because [the upstream Go call](https://github.com/apple/foundationdb/issues/14894)
can still fail pointer checks on Linux arm64 with 8.0.1.

The Go binding caches database handles by cluster file. Use a dedicated
cluster file because Open sets a five-second transaction timeout and a
retry limit of 20 on that handle. Reuse the client across requests.

For [application startup](API.md#choosing-a-database-by-import), use
`foundationdb.Open` or pass a configured `Driver.Open` method.
Set `Driver.Options` with `WithOutcomeRetention`, `WithTokenLifetime` and
`WithMaxGrantAge` from the same package. `urdr.Run` closes the Cell after the App,
canceling queue watches and leaving the shared handle and binding intact.
The App supports Actions, steps,
timers and the admin service. The standalone console reads the Cell
registry and the record of what operators did.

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
    client, err := foundationdb.OpenDomain(file, "work", "work-east-1", 64)
    if err != nil {
        return err
    }
    app := urdr.New(client)
    carts := cartv1.NewCartStream[cart.Cart](app)
    stream := task.NewTaskStream[tasks.Task](app)
    command := task.NewTaskServiceCreateTaskCommand(stream, tasks.Task.Create)
    createCart := cartv1.NewCartServiceCreateCartCommand(carts, cart.Cart.Create)
    if _, err := createCart.Execute(ctx, cartv1.CreateCartRequest_builder{
        CartId: id, CommandId: commandID,
    }.Build()); err != nil {
        return err
    }
    _, err = command.Execute(ctx, task.CreateTaskRequest_builder{
        TaskId: id, CommandId: commandID, Title: "Pack order",
    }.Build())
    return err
}
```

See [TestTasks and TestRelayAndSaga](../store/foundationdb/client_test.go) for
two writers, a lost response, a cold `State` read, `Observe`, `ObserveTo`,
cross-stream sagas with Actions, broker outbox
relays (`NewRelay`, `Publish`, `Relay.Await`), `Run`, `Await`, `ops.ReadStatus`,
`urdrtest.Settle`, and `foundationdb.Audit`. To serve that same domain over HTTP,
[mount `cluster.Handler(client)`](API.md#independent-storage-service)
after migration. A client of that server needs no FoundationDB binding.
`Open` verifies the domain before serving. Closing the Cell keeps the
shared database handle alive.

The returned `urdr.Cell` implements all
`ClusterService` operations directly (`ReadHistory`, `ReadStreamPage`,
`LookupDecision`, `CommitDecision`, `Pull`, `RenewGrant`, `Ack`, `Passed`, `PassedEvent`,
`CaptureReplay`, and `ReadReplay`) as well as `SubscriberProgress` (enabling
`ops.ReadStatus`, `urdrtest.Settle`, and OpenTelemetry `urdr.lag.events` /
`urdr.stopped` metrics), including per-stream snapshots (up to 64 KiB; larger
snapshots are skipped without failing the commit) when `SnapshotEvery` is
configured and adaptive sharded background pruning of ephemeral unkeyed
outcomes after one hour or the configured retention, whichever is shorter (use `foundationdb.OpenDomain` with
`foundationdb.WithOutcomeRetention` to expire explicit command outcomes as well
— positive values below 10s are raised to 10s, and after expiry a retried
command with the same key executes again, so size retention above the longest
time that callers retry; an outcome of `Send` also stays until its Action is done
with the event; a [prepared
request](API.md#sending-a-command-again) gets its stored result while present).
Cleanup waits another minute for clock skew. To answer that a prepared
request has expired, a lookup with no matching outcome declares a write
conflict on the outcome key. A concurrent attempt for that ID must retry
even if it skipped the outcome read on an empty stream or an index miss.
Other IDs on a hot stream can commit without conflicting with that lookup.

For fast unit and integration tests
without a running FoundationDB server or cgo, pass
`urdrtest.NewCluster()` to `urdr.New`. On FoundationDB, `App.Migrate`
reapplies the binding check used by Open. `App.Check` verifies the durable binding and
fails with `DataLoss` if the log audit has halted the cell; it does not certify
delivery progress.

Two-stream decisions use one transaction outside the packet of independent
commands. The gateway reads both heads, checks both versions and assigns
one sequence of ordinals to the two event blocks. It stores both resulting
versions, both block lengths, the domain's epoch and the end of the token's
query period under the first stream, with the type and ID of the second one. A
[restore](OPERATIONS.md#checking-a-restored-database) checks both streams by them.
After an ambiguous commit, `LookupAtomic` reconstructs the same token from
those and the committed versionstamp. Every other outcome has the same fields,
so a command recovered from a packet names only its own events. A wait reads
both shards at one read version.

A claim uses a forward key under the shard of the namespace and value,
plus a reverse key under the stream's shard. Lookup reads the forward
key, then checks the owner's namespace generation and stream-wide
invalidation marker at the same read version. Generation zero omits the
generation field. Later reverse keys include the generation before
the namespace. Commands with claims run outside the packet. They read
the values named by the command and their generations with conflict
tracking. When two streams race for a value, one can win. The loser
rolls back its entire command.
Distinct values spread by hash, while heavy contention for one value
remains concentrated on its key.

A stream can hold any number of values. The 256-operation limit applies
to a single command. `ReleaseAll` counts once and advances the generation
of the stream's namespace. A deletion invalidates every namespace with a
single marker if the stream has claims. Both queue cleanup on shard zero
in the same transaction. The queue and its wake counter are shared by
bulk releases and deletions. Ordinary commands do not touch either key.

A sweep reads at most 64 reverse entries. It clears a forward key only
if the owner and generation still match, then clears the corresponding
reverse entry in the same transaction. Conflicting claims force a retry.
A committed page leaves the next page at the front of the range. A watch
on the wake counter suppresses idle database transactions.

A prepared decision sets a permanent `proof` key in the first target's
shard. Collection of outcomes leaves this key alone. It holds the committed
versions, rejection bit and a checksum bound to the request fingerprint.
The key omits the stream IDs and the value omits the response and token.

Cell state uses the shard prefix of layout 57. A timer, its due index,
its committed firings and the records of its reservations share the shard
selected by the timer name. Every shard also names the
[ledger](OPERATIONS.md#the-ledger-of-scheduled-commands) that a change of its
timers needs. Steps and
failures live on the event shard. A pause or resume updates the subscriber
lanes and writes one generation marker and one audit entry on shard zero.
It does not scan the failure records. A stale worker cannot restore a
previous generation's failure.

Each shard has a control record under `"emission"`: the domain's epoch, the
version of the [emission contract](SPEC.md#emission-contract) and a stop
mark. Every transaction that writes the shard reads it with conflict
tracking. That is one read per shard, next to the reads that the transaction
does anyway, and it needs no extra round trip. A packet of decisions reads
the record of each of its shards. The contract itself is kept on shard zero,
one entry per version in parts of at most 64 KiB. A version never changes,
so a process reads each one once.

A change of the contract writes the control records of all shards in one
transaction, and so does an audit halt. Each write that has read the former
record conflicts and runs again. A packet that starts at a reused read
version reads old control records too. It cannot commit if one has changed
since. When it finds a reason to refuse a decision, it runs again at a new
read version before it answers.

`ops.BeginEmissionChange` and the activation also depend on how far required
processing has got. They read its lanes without conflict tracking, because a
busy subscriber writes them all the time and the change would never commit.
An acknowledgement only moves a checkpoint forward, so an answer that the
events before the change are handled stays true. For every other write of a
lane there is a key per lane, `"lane-back"`, that never has a value. The change
adds a read conflict with it. A write adds a write conflict with it when it
starts or pauses the subscriber, changes its handler version, parks a stream,
or halts the lane. The change then runs again and sees the new lane. The
contract entry of the subscriber, the control records and the operation are
read with conflict tracking as before, so another contract, an audit halt of
the Cell, a restored epoch and another process that ends the operation also
make it run again.

A parked stream holds the change back if its shard has events from before the
change. An entry says nothing about the cut, so this includes a stream that was
parked for a later event. The change reads the lanes of all shards, also those
without events, and the records of the registration. It returns `DataLoss`
with the names of [all that are damaged](OPERATIONS.md#repairing-the-records-of-a-subscriber).

The lane counts at least the streams that are parked, so a lane that counts
none needs no other read. For a lane that counts some, the change reads one of
their entries, and goes on if there is none. It does not wait for the count,
because only the next event may correct it. Only parking a stream adds an
entry, and that writes `"lane-back"`.

The key costs no read and no round trip, and stores nothing. Grants, renewals
and acknowledgements do not touch it. Commands do not either. Clearing a lane
by hand adds no conflict. Only clear one that is
[halted](OPERATIONS.md#recovering-from-an-isolated-subscriber-lane-halt): the
halt has added it.

A switch of a tracked View stops and limits the grants of some subscribers. It
cannot do that in their lanes, which it would have to read while deliveries
write them. The limit is a key per lane, `"lane-limit"`, that counts the events
of the shard which the lane may get. The switch writes it without a read. Every
transaction that issues a grant to a View or an Action reads it with conflict
tracking, so none misses it. Renewals and plain acknowledgements do not read it.
The key exists only during a switch and after a generation has retired.

Claims that an operation rebuilt are stored under their own namespace name,
which contains the number of the operation. Activation changes the
number in the contract, so that all readers and writers move at once.

A handover writes the lanes of its groups in the transaction of each stage.
A frozen lane says so, and a pull reads the lane anyway. The stage conflicts
with every grant and acknowledgement of the group, so it retries at most until
the worker is done. A deletion reads the parked entry of its stream with
conflict tracking while a lane is frozen, because a page of the move may be
copying it.

Each lane stores the fixed group's contract ID. The contract itself is a
state entry on shard zero that registration writes once and a handover
replaces. It decides
registrations and skips, so a damaged lane cannot change what the group is.
Registration also checks one key per Action processing ID on shard zero in
the same transaction. These keys have no shared counter. A pull checks the
contract on the lane it already reads. Appends read neither.

The first start of a subscriber also writes a start record with the contract
ID on shard zero. A pull reads it only for a lane that is missing or has not
started while events wait there. If the record exists, an operator
[cleared the lane](OPERATIONS.md#recovering-from-an-isolated-subscriber-lane-halt)
and the pull goes on to the other shards. If it does not, the first grant of
a relay starts every shard. Registration compares the contract entry with
the lanes and the start record, and returns `DataLoss` if they disagree. A
change of the emission contract makes the same comparison.

A lane is JSON followed by a CRC-32C of it. It always says where it started.

The subscriber lane also holds the control generation and a failure flag.
Failure and skip writes update the lane in the same transaction. An
ordinary grant uses the lane it already reads with conflict tracking. It
reads the failure key, which also holds the skips, only if the flag is set.

Each parked stream has one entry under the subscriber's failure key, with
the first unread version, the failure and the next retry. The lane holds
their number and the earliest retry, so a shard without one reads no more
than the lane. Any number of streams can be parked, so no delivery reads all entries.
Those that are due come first in an index, `"parked"`, by the event for which a worker
is needed, the generation and the time of the retry. A page of new events looks up the
entries of the streams in it. Every change to an entry also writes the lane, and the
conflict read of the lane covers both. Only the [deletion of a
stream](#deleting-streams) removes an entry alone. It must not wait for the lane, so it
adds to a counter of its own, `"unparked"`, with an atomic addition. The lane then counts
too many, never too few. The next pull or acknowledgement that reads the lane takes the
counter off it, and progress and the room for more parked streams subtract it. The
transaction that creates a lane clears the entries, the index and the counters of a
former one, which an operator may have
[cleared](OPERATIONS.md#recovering-from-an-isolated-subscriber-lane-halt). A
retry reads the events of its streams through the stream index, not by
scanning the shard. Progress reads the entries only of shards with parked
streams, and a bounded number of them.

Each gateway watches one wake counter per shard without due timers. Changes
to the due index advance the counter in the same transaction.
A watch error, a changed counter or the earliest deadline triggers another
read. A shard's timer poller holds a three-second lease while work is ready.
Processes share a lease only if they can run the same commands. Each such set of commands has a lease record on every shard, which
stays when no process uses it any more. Two releases with different commands
therefore scan a busy shard side by side during a deployment. A process that
refuses a command of its own set, because the request names no stream for it,
reads the shard without the lease until no such command is due. Reading
on behind commands that a process cannot run does not renew the lease either.
Standbys recheck the lease on expiry. Conditional claims still protect each
timer if a worker stalls or clocks disagree. More gateways add watches and
wakeups, even though an idle poll with a live watch needs no transaction.

## Local diagnostics

Obtain `inspector, ok := cell.(foundationdb.Inspector)`
from a Cell opened by `foundationdb.Open` or `OpenDomain`. Check `ok` when
the Cell may come from another source. The HTTP client does not expose these
diagnostics.

- `Audit(ctx)` verifies the log and subscriber lanes.
- `Progress(subscriber)` reads total events and acknowledged events across
  all shards at one read version.
- `Placement(ctx, subscriber, samples)` returns the domain boundary count
  and counts of sampled keys by category and storage team. Each
  `foundationdb.PlacementSample` names a stream (`Ref`) and a `CommandID`.
  Set `Position` to include the event's log key. The probe also checks the
  audit key and active shards' log tips, counters and subscriber lanes.
  The result describes placement at sampling time. FoundationDB may move
  ranges as the cluster changes.

## Deleting streams

`DeleteStream` reads the subscriber range on the stream's shard. It checks
all stored positions and the calling App's subscribers except names explicitly
ignored for this deletion. Workers write their lanes every few milliseconds,
so the deletion does not conflict with grants, acknowledgements, renewals or
retries. A lane never moves back, so a subscriber that has read the stream
still has when the deletion commits. What can leave events unread meanwhile
forces a retry of the check. That is a new event on the stream, a new
subscriber or the first start of one. Once the check passes, it replaces the
head with a permanent deletion marker. The same transaction removes the
stream's failures of ignored subscribers without writing their lanes,
releases claims, clears snapshots and saves the current directory head in
one temporary `deleting` key on that shard. The low 63 bits of the shard
counter still count every event. An atomic bit operation sets the high bit
during cleanup so a grant reads the deletion cursor only while it is needed.
Ordinary appends still add their event count atomically.

An [erasure](API.md#erasing-a-stream) decides some time before it deletes. Its
decision writes an `erasing` key on the shard, which the start of the deletion
removes. Each grant of new events reads the range of these keys beside its
page. The range is empty unless an erasure of the shard is between the two, and
the read makes a grant conflict with a decision that it has not seen. Each page
of a replay and the start of an operator's read of the latest events read it at
the read version of the events.

Commands that write to the stream without a pause can still hold back its
deletion, because each event changes what the deletion has to check. The
deletion starts its reads together to keep that window short, and succeeds as
soon as an attempt fits between two commands. Deletions on one shard take
turns.

Readers exclude the marked stream immediately. Cleanup walks the frozen
directory in transactions of at most 32 log rows. Each row becomes a digest of
its exact key without event data. Audits count these tombstones and reject
missing or misplaced ones. Replay and delivery advance across them without
passing them to handlers.

Later transactions visit the steps of the shard, 32 at a time, and erase those
whose event is a tombstone. They read the steps without conflict tracking,
because Actions record steps of other streams all the time. The last one
removes the directory and cursor and clears the high bit. Repeat an interrupted
deletion to finish it.

A worker can still hold an event of the stream and record a step of it. That
transaction also reads the log row of the event, in parallel with the step, and
conflicts with its removal. A step that commits first is there when the cleanup
visits the steps. A later one is dropped, though the call succeeds and the
handler gets its result. So no step of the stream is left once the deletion
has succeeded, and none comes back.

## Stored events

A log row holds the hash of its other bytes, the epoch of the commit and the
event. This format belongs to the adapter. The epoch is not part of the record
that a client gets, which has it only inside the opaque position. Every read,
replay, delivery and deletion, the audit and `Inspect` compare the stored epoch
with the one that the domain's history has for the row's place in the log. A row
without an epoch, with a damaged one or with the one of another place returns
`DataLoss`, and the audit then halts the domain. An epoch that the process does
not know returns `FailedPrecondition`, because the process can be from before a
restore. In an isolated domain `Inspect` reports it as damage of the `log`.

## Write and delivery limits

Open atomically binds layout 57, a durable source ID and 1–256 shards to the
domain. It also stores the domain's epochs and the key that signs [command
tokens](API.md#command-tokens). Every query reads the current epoch, beside its
other reads and at the same read version. That is one key of the domain,
`("audit", domain, source)`, so its storage servers see the queries of all
shards. A write of events reads the control record of its shard instead, which
has the epoch, the version of the [emission
contract](SPEC.md#emission-contract) and the stop mark. Every write conflicts
with a [restore](OPERATIONS.md#restoring-a-foundationdb-domain) that starts
another epoch, also when it reuses an earlier read version. Changing the source or shard count fails on
reopen. Adding a stream type with `urdr.NewStream` leaves the binding
unchanged. Use a fresh domain and source for a new layout. There is no
migration from another layout and no live resharding. Names and IDs must
be nonempty UTF-8 of at most 512 bytes without NUL. If a previous build stored
stream IDs containing NUL, rebuild the data in a fresh domain with valid IDs
before upgrading. Such records fail delivery validation and can halt the domain
during audit. The packed configuration must fit in 64 KiB.

Within a domain, the shard number precedes the key kind for log rows,
counters, subscriber lanes, heads, snapshots, history directories, outcomes
and their expiry index. The audit key and domain binding remain shared.
This lets FoundationDB split ranges containing both log rows and the keys
updated alongside them. A hot stream still maps to one shard. A worker
polling every shard may read from multiple storage servers.

Heads, command outcomes and history directories use separate type and ID
tuple fields. `store.Shard` hashes both fields. Types share each shard's
log and subscriber cursor. The ordering key of a position is 12 bytes, the
transaction stamp and an event ordinal unique within the packet. Only this
adapter knows that. Preserve the full opaque position in receipts and in
`caused_by`, including when the triggering event came from another source.
Delivery follows log order within a shard. There is no order
across shards. A group advances past types it does not observe. Keep
the same handlers on all workers sharing a group name.

A decision can contain up to 256 events and fit in a 1 MiB request
(excluding snapshots larger than 64 KiB, which are skipped on FoundationDB).
Each encoded record and outcome including stamp must fit in 64 KiB. An outcome
of two streams includes the name of the second one, up to 1 KiB. The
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
synchronized and handlers bounded. When work fails or time runs short,
the worker can acknowledge a completed prefix. The Cell checks that
position against the granted log entries and counts intervening tombstones.
A full acknowledgement needs no extra log read. A lost acknowledgement or expired grant
can cause redelivery. Await confirms that the subscriber handled every event
of the token. It cannot make external effects atomic with the acknowledgement.

Delivery RPCs renew the shared audit incrementally in parallel across shards
from each shard's recorded `audit_cut` watermark, with proactive background
renewal after 45 seconds and singleflight coalescing with exponential
backoff on failure. Call `foundationdb.Audit(ctx, client)` to run an
on-demand full audit from offset 0 across every shard. If audit renewal lags
past the 90-second validity window, delivery RPCs return retryable
`Unavailable` until renewal succeeds. A detected shard log or directory
integrity failure writes a halt to the cell's audit key and the stop mark
to the control record of every shard in one transaction, so `Check()`
(`/readyz`), `CommitDecision`, and all delivery RPCs fail with `DataLoss`.
Steps, timers and other state do not change either. A successful audit only
extends the audit key and never touches a control record. A corrupt
subscriber `lane` is isolated by marking only that subscriber lane halted
without halting cell writes, unrelated subscribers or the subscriber's other
shards. The audit reads the lane again in the transaction that halts it, so
it never overwrites one repaired meanwhile. Stop writers, investigate and
recover a consistent copy before clearing a cell halt (see
[OPERATIONS.md](OPERATIONS.md#foundationdb-audit-and-recovery)). Never clear
a halt to bypass verification.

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

## Commands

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
stop the old writers and consumers, copy the complete domain and follow
[Restoring a FoundationDB domain](OPERATIONS.md#restoring-a-foundationdb-domain).
Keep the old copy offline. The [bounded models](../proofs/README.md)
cover fixed ownership, typed routing, cursor isolation and stamp ordering.

## Why a transaction failed

A call that got no result from FoundationDB returns `Unavailable` with the text
`storage outcome unresolved`. The process that runs the direct adapter, which is
the Cell server behind HTTP, logs the cause with the FoundationDB error `code`,
at most once a second for each code. `unlogged` counts the failures in between. For
example, 1031 says that a transaction took longer than five seconds, which
points to a database that is stalled or recovering.

## Run tests against a local cluster

`mise run test:cells foundationdb` needs none of this. When it fails, it leaves
the status and traces of the servers in `foundationdb-logs`, and CI uploads
them. To run the tests with the host's Go, install the client and start
disposable 8.0.1 clusters.

- `go test ./cluster` creates new domains. Set
  `URDR_TEST_FDB_CLUSTER_FILE` to any disposable cluster file.
- The tests in `store/foundationdb` and the root package need two fresh
  databases at `/tmp/4500.cluster` and `/tmp/4501.cluster`, and
  `URDR_TEST_FDB_CLUSTER_FILE=/tmp/4500.cluster`. The restore tests copy a
  domain from the first to the second one, which must be ahead. Run this once:
  `fdbcli -C /tmp/4501.cluster --exec "writemode on; advanceversion 1000000000000"`.

The macOS client package has no server. Run the release's Linux
`fdbserver` in a container with the public address `127.0.0.1:<port>` and
`-l 0.0.0.0:<port>`, and publish it on the host's loopback at the same
port. Write the cluster file (`cell:c4500@127.0.0.1:4500`) and run
`configure new single ssd` with the Mac's `fdbcli`. `TestRecovery`,
`TestSourceScope` and `TestTypedPacket` in `store/foundationdb` need
PostgreSQL on the Unix socket `/var/run/postgresql`, which macOS lacks.
Run them in the container.
