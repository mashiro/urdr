# urdr — Specification (draft 3)

urdr is a Go framework for building distributed CQRS + Event Sourcing
applications easily, without having to think about the machinery.

§1 lists the requirements. Everything else follows one rule: **choose
what makes the better CQRS implementation; where the better choice depends
on the use case, let the application choose.**

The full storage contract below describes PostgreSQL. An optional
[FoundationDB client](FOUNDATIONDB.md) supports multiple stream types
per domain and a fixed initial shard count (1–256). It uses fixed
ownership, per-stream compare-and-set, atomic commands and
opaque, source-scoped positions. Its delivery order is per shard.

The [backend package](API.md#choosing-a-database-at-startup) opens either
configuration as an App. On FoundationDB it is a connected App with
commands on one or two streams, state reads, observers, reactions,
timers, uniqueness and the admin server. Command outcome
retention is configured on the selected store. Such an App owns the storage it
opened and releases it when it is closed; an App closes nothing it was
given. Opening an App does not move data or change cell ownership.

## 1. Requirements

- **Easy**: an application developer writes domain logic and typed read
  models in plain Go; the framework handles storage, sharding, batching,
  pagination, event delivery, reactions, timers and operations.
- **Horizontally scalable, easy to operate**: one container and one Go
  process is a complete local deployment. Multiple stateless Go processes
  can share one PostgreSQL database. An App uses a single event store. No mandatory sidecar.
- **Go**.
- **Clients call commands and queries over Connect** (connect-go v2), or
  through another web framework's handlers, which call them as Go
  functions; `httpjson` answers them over plain HTTP with JSON as a
  Connect server would.
- **Commands, events and queries are types defined in `.proto`.**
- **The database sits behind an adapter (`store.Store`)**, so another
  transactional database can be plugged in. The sole built-in adapter is
  **PostgreSQL** (`store/postgres`), built on `pgx/v5` and PostgreSQL's
  `SERIALIZABLE` transactions.
- **Read models belong to applications.** Current state is available
  immediately. Applications own their connections and write read models
  in observers outside the command transaction. An asynchronous index
  can wait for delivery by token.

## 2. What a developer writes

Commands, events and queries in `.proto`. State, command handlers,
uniqueness rules (`Unique`), observers and reactors in Go using the
generated types. The developer API is in [API.md](API.md).

**Testing**: handlers are tested as given events, a command, and the
events decided (or the rejection), without a database, and a reactor's
reaction as an event, and the commands it sends and the timers it sets
or cancels, with the commands' outcomes as the test says. Test
reactors and queries against a fresh PostgreSQL database per
test, waiting until background work has caught up.

## 3. Commands

A connected App may opt into [speculative execution](API.md#speculative-execution)
for a pure decision. The first attempt may use an unverified cache prefix.
Only the authoritative command outcome and stream version determine whether
it commits. Ordinary calls retain their lookup order.

- **Streams**: a command names its stream by type and id (e.g. `cart-42`).
  A stream with no events starts at version 0 from the state type's zero
  value. Every stream maps deterministically to a logical shard
  (`fnv32a(stream_type, "\x00", stream_id) % shard_count`, default 64).
- **Execution**: loads the stream's state from its events, runs the
  handler, and appends the new events in one PostgreSQL `SERIALIZABLE`
  transaction (automatically retrying transient serialization conflicts,
  SQLSTATE `40001`). On success the response carries the stream's new
  version and an opaque consistency `token` naming the `(shard, seq)`
  pair(s) written and the database source identity.
- **Events kept in memory**: a process keeps the events of the streams its
  commands used last in a bounded sharded cache, and builds a command's
  state from them without reading the stream. Of a stream with
  `SnapshotEvery` it keeps the latest snapshot it read or stored and the
  events after it. They may be behind the
  database when another process appended since: the append's version check
  refuses such a decision and the command is decided again on the
  database's events. Once a fresh read reveals missing events in a cached
  stream, that cache entry is treated as shared: subsequent commands load
  only its tail before deciding, until three commands in a row found
  nothing new, after which commands decide on the kept events again. The
  database's version check remains authoritative. A handler's error, a
  version other than the one expected and a stream deleted since are what
  the append does not check, so they count only once decided on the
  database's events. The rejection of a command with an id is the
  exception: the statement that records it under the id records it only
  while the streams are at the versions of the kept events, so the command
  reads nothing first, and is decided again on the database's events when
  the statement refuses. A stream the decision leaves without an event has its
  version checked by the append like one it writes to. The state at the
  version of a command sent again is built from the events kept when they
  reach that version. Nothing kept is needed by another process.
- **Streams taken for new**: a command that read four streams in a row and
  found each without events decides on the next stream the process does not
  keep as on a new one, without reading it. The state counts as kept state:
  when the stream has events the append's version check refuses the
  decision and the command is decided on them, and a refusal of the handler
  is decided again on the database's events. One wrong guess costs a round
  trip and a rolled-back transaction, and makes the command read first
  again until it has found four more. Without the state cache
  (`WithStateCache(0)`) no stream is taken for new.
- **Handlers only decide**: a handler decides events from the state and the
  command; it does not call external services. This is what makes
  re-decision safe. Side effects belong in reactors (§6).
- **Inputs from outside the stream**: what a decision needs from elsewhere
  (another service, another database, an index, another stream's state) is
  loaded once per run of the command, before the handler, and passed to it;
  a re-decision reuses it. Loading only reads.
- **The time of an event**: an event is recorded with the clock of the
  process that appends it. The commands of one
  process on a stream take turns, so its events' times follow their
  versions; processes whose clocks differ can record a stream's later event
  with an earlier time. Order is the version in a stream and the sequence
  in a shard, never that time. Across shards, where there is no sequence,
  the store orders by its own clock at the append, which it keeps beside
  the event's time.
- **Creating a stream**: a command may name the new stream's id itself
  when the request names none, and reports it; repeated with the same
  command id, it reports the stream it created the first time.
- **Commands on two streams**: a command may decide on two streams'
  states and append to both in one transaction,
  or to neither, for a decision that needs both to agree (a transfer
  between two accounts). When the two streams belong to different shards,
  PostgreSQL updates them in ascending order to prevent deadlocks.
  The returned consistency `token` names both final positions
  within the same source namespace. This is the only consistency across streams
  besides unique claims (§5); urdr does not take the tag-based (DCB)
  approach.
- **Concurrent commands on one stream**: optimistic concurrency. The append
  checks the stream's version; a command that lost the race is decided
  again on the new state. After a limited number of lost races in a row it
  fails with `Aborted`. The commands of one process on a stream take turns
  (a command on two streams has the turns of both), so only commands of
  different processes race; a command waits for its turn until its context
  ends. A command sent while another is being run in the same context,
  such as from a decide function, does not wait. A command may also name the version the client
  expects the stream at (`WithExpectedVersion`): at another version a
  client's command fails with `Aborted` without being decided; a command a
  reaction sends or a scheduled one is rejected with `FailedPrecondition`
  and recorded as its outcome.
- **Repeated commands**: the client may give a command an id, recorded in
  the same transaction as the append; without an id it is not
  deduplicated. A command sent again with the same id appends nothing and
  gets the first result, including a rejection and its structured error
  details. The command
  learns from the append's claim of the id that it was sent again: its
  authorization, its load function and its handler run again for nothing,
  whatever they fail with or decide then, and its first run costs no read.
  The refusal of a taken id, of an append or of a rejection, comes with
  the outcome recorded under it. Ids are one namespace for all clients (UUIDs), kept forever by
  default or purged after the retention period configured on the store.
- **Errors** map to Connect codes: a handler rejection is a Connect error
  with its code; a conflict → `Aborted`; a unique-value collision (§5) →
  `AlreadyExists`. Any other error from the handler is `Internal` and is
  not recorded under the command id.
- **Authentication / authorization** is the application's, through Connect
  interceptors or `WithAuthorization`. For requests it runs on every
  attempt, including replays, and a denial records no outcome. For a
  reaction's or scheduled command it runs once and a denial is recorded.

## 4. Events and Sharded Log

- Each stream type's events are one proto message with a `oneof` (a closed
  union), stored in binary protobuf so proto evolution rules apply.
- **Sharded log**: every event belongs to its stream's shard (`0..N-1`,
  default `N = 64`) and receives a strictly contiguous, gap-free per-shard
  sequence number `seq` (`1, 2, 3, ...`) assigned atomically inside the
  appending `SERIALIZABLE` transaction.
- **Event addressing**:
  - An opaque, source-scoped position identifies each event in history,
    delivery, failures, skipped events, `caused_by` and admin inspection.
    A consumer must preserve the whole position.
  - Natural identity `(stream_type, stream_id, version)` is immutable
    across restores and used to derive idempotency keys.
  - An opaque, source-scoped consistency `Token` lets a query wait on only
    the shard(s) a command wrote. Exported event keys include the source too.
  - Subscription `Cursor` is an opaque shard-watermark token encoding the
    last `seq` seen per shard and its source identity.
- **No global bottleneck, no held events**: because each shard's counter
  row serializes writes only within that shard, concurrent writes across
  shards can proceed independently. Logical shards share the database's resources; throughput depends on
  contention, transaction cost, and available resources. Followers
  reading `(shard, seq > last)` never skip an event or need a background
  sequencer.
- **Schema changes** beyond proto's rules use registered upcasters; stored
  events stay as written.
- **Metadata**: every event records its command name, run id, causing
  event key (`caused_by`), correlation id, and actor.
- **Deleting a stream**: a stream's events, snapshots, unique claims, and
  steps can be deleted once every reactor registered in the deleting
  App has passed its last event on that shard. Its ID is never reused.
  The storage transaction checks those checkpoints and marks the stream
  deleted together. A subscriber registered only in another App cannot
  block deletion. Its outstanding grants may already contain copies.
  A deleted position still counts toward progress and cumulative activity.
  Replay and new grants skip its contents. Under
  PostgreSQL `SERIALIZABLE`, `Delete` and `Append` on the same stream
  serialize automatically. Another process that keeps the stream's events
  in memory answers `StateAt` at a version from them until it runs a
  command on the stream or drops them.
- **Personal data** is the application's to design (field encryption,
  optional fields). urdr treats no data specially.

## 5. Read Models, Uniqueness, and Queries

- **Application-owned read models**: a dedicated reactor may deliver
  ordered batches for one stream type within a shard. A successful handler
  acknowledges the entire batch. A failed attempt may repeat writes.
  Receipts and effects belong in the same destination transaction.
- **First-class cross-stream uniqueness (`Unique`)**: declarative claims
  and releases bound to stream events (`Claim`, `Release`, `ReleaseAll`),
  committed with the command's events and outcome. A Cell limits each
  namespace and value to 512 UTF-8 bytes, each command to 256 changes
  and each stream to 256 values across namespaces. This bounds the work
  of releasing every value in one transaction. Collisions return `AlreadyExists`, and `Lookup` resolves a
  claimed value to its stream id in O(1).
- **Reading a stream**: history (with version cursor and newest-first
  support) and state at any version are read directly from the stream.
- **Queries** read stream state or call application handlers. Generated
  queries with `after` can wait on the reactor that feeds the index.

## 6. Reacting to events

- **Reactors** run in the background across the log's shards (replacing
  virtual stream-hash partitioning: each shard worker reads 100% relevant
  events and skips 0% of the log). Delivery is at least once with retries;
  progress per shard is recorded after reactions succeed. PostgreSQL can
  commit concurrent checkpoints for the same reactor together. Each
  checkpoint compares its own previous position. The writer limit per
  reactor follows the Go CPU budget by default and can be fixed per store.
  Individual retries share that limit. Reactions that also
  write steps, timers or skips retain their own transaction. Idempotency keys are
  derived from `(run_id, stream_type, stream_id, version, effect)` so they
  stay stable across restores.
- **Steps**: named side effects inside a reaction (`urdr.Step`) record
  their protobuf result under `(reactor, event_key, step_name)` so retries
  do not repeat completed steps; steps are deleted when the shard cursor
  passes the event or the stream is deleted. A reaction knows the steps
  recorded when its round read its events, and none for an event of its
  own process that it reacts to for the first time, with no read: while
  two processes react to one event, as when a lease changes hands, each
  can run a step the other is recording, and both get the result recorded
  first.
- **Pausing a reactor**: recorded in `urdr_paused` under the reactor's
  name, taking effect across all processes and shards: at once in the
  process that pauses, and in the others when the store's notice reaches
  them, at the latest by their next poll. Until then such a process reacts
  to the events it appends itself. Pausing forgets recorded failures and
  refuses skips while paused; resuming continues from each shard's
  recorded sequence.
- **Awaiting a reactor**: `Reactor.Await(ctx, token)` returns once the
  reactor has passed every event of the token on this database, whether its
  reaction succeeded or the event was skipped. It is a wait, not a
  guarantee of success: a failing or paused reaction keeps it waiting until
  the context ends.
- **A new reactor** starts at `seq = 0` on every shard unless registered
  `WithNewEventsOnly`, in which case `Migrate` (or first `Run`) seeds each
  shard's cursor to the current `urdr_shards.seq`.
- **Process managers & timers**: reactions issue deduplicated commands and
  manage named timers (`ChangeTimer`) ordered by the event: by its sequence
  among the events of a shard, and by the database's clock at the append
  among those of different shards, so retries never undo a later timer
  change and an event appended after another was stored changes the timer
  after it, whatever the clocks of the appending processes.
- **Subscriptions**: other services follow events over `EventService.Subscribe`
  using an opaque shard-vector `cursor`, optionally filtering by stream
  types, event cases, or specific `shards` for parallel downstream
  consumption.
- **Relays**: publish events to Kafka (`publish/kafka`) or Redis Streams
  (`publish/redis`) per shard via `publish.Publisher`, at least once and
  in per-stream order.

## 7. Snapshots

Opt-in per stream type, stored co-located by `shard` with a `state_version`
tag; old snapshots are ignored when the state version changes.

## 8. Telemetry and Operations

- OpenTelemetry spans and metrics via the `otel` extension (trace context
  propagates from commands into reactions, timers, and
  subscriptions).
- Processes register their stream types, event unions,
  reactors, and commands in `urdr_registry` so the admin service, CLI
  (`urdr`), and web console work both embedded and standalone against
  PostgreSQL alone in embedded mode. The standalone console reads a Cell.
- Exact lag (`EventsBehind`) and oldest-event age are computed directly
  from the 64-row `urdr_shards` / `urdr_followers` join without scanning
  `urdr_events`.
- Operator requests (retry, resume, skip, pause, cancel schedule)
  go through `urdr_requests` in the database; no process calls another
  process directly.

## 9. Multi-Node Scale-Out and Coordination

Multi-node operation is built in:

- Application processes are stateless; any process can execute any command
  and serve any query.
- reactors, and relays divide the `N`
  shards into leaseable shard groups. Multiple processes claim and balance
  shard leases via `urdr_leases` (row-based TTL leases in PostgreSQL) or
  optionally `coord/redis` (`postgres.WithLeases`). Expiring per-follower
  membership assigns groups deterministically, rebalancing on joins and leaves.
  Membership failure falls back to lease arbitration.
- Concurrent query waiters
  share queued progress reads; snapshots are never cached across later calls.
- Log pagination preserves per-shard sequence order even when event wall times
  run backwards. Cross-shard order is best-effort chronological, not a global
  sequence.
- **Wakeups (Notices)**:
  - Within the committing process: instant in-process broadcast.
  - Across processes without Redis: bounded polling of `urdr_shards` and control
    tables discovers committed changes.
  - Across processes with Redis: optional `postgres.WithSignal` pushes
    notices over Redis pub/sub.
- **Correctness**: `coord.Signal` and `coord.Leases` only reduce latency
  or duplicate work; every shard cursor update is guarded by a
  `SERIALIZABLE` compare-and-set in PostgreSQL.

## 10. Failures and Backups

Back up the event database and each application destination. Reconcile
them using replay and receipts. See [OPERATIONS.md](OPERATIONS.md).

## Not in scope

An automatic deployment/control plane (process discovery and partition migration),
exactly-once publishing to an external broker (two-phase commit with the
broker), durable multi-event workflow coroutines (use events, reactors,
steps, and timers), and tag-based dynamic consistency boundaries (DCB).


## Connected storage

The application owns the typed decision and projection.
[`cluster.Handler`](API.md#independent-storage-service) exposes one
`urdr.Cell` to trusted Apps over HTTP. The server initializes storage.
Both PostgreSQL and FoundationDB bind the stream types and shard count
when opening a cell. A command ID identifies a decision on one logical
stream, including its type and ID. For an ordered pair the first stream
owns the command ID. The outcome includes the second stream and both
versions. A command checks a stream even if it emits no events for it.
PostgreSQL stores each subscriber's
grant and checkpoint in the event database. Pull locks only a candidate
lane, and a successful Ack advances it only for a current unexpired grant.
An expired grant allows redelivery. Each backend can serve a cell through
`urdr server`. Closing a cell releases the resources it owns.
Clients fetch the stream types, source identity, position format and shard
count at connection time. They can compare positions within a shard and
identify the shard of an event without contacting the server.
The App can reuse an immutable prefix of the stream. A current read always
contacts the owner to discover the head and fetch missing events.
The owner can include the first history page in a command lookup miss.
Saved outcomes take precedence over current history.
The owner checks the stream version when recording every decision.
A retried command returns its original result at the recorded version.
Delivery is at least once per original source and shard. A connected App
can run concurrent Pull loops per subscriber. Only one unexpired grant
can advance a given subscriber on a given source and shard. A successful wait
confirms the named subscriber acknowledged through that position. There
is no total order across sources and no transaction spanning the read
model and the acknowledgement.

On a Cell, a subscriber starts once at the beginning or at the current ends
of all shards. A pause applies to every shard. It prevents new grants and
preserves the right to acknowledge an outstanding grant until it expires.
Each grant is acknowledged in full. When a handler fails, delivery
starts again at the first event of the grant. Durable skip markers suppress
individual events. A step result or timer change commits before Ack under
a deterministic key. An operator retry retains a skipped event's steps
until it succeeds. The standalone console discovers stream, command and
reactor descriptions through the Cell registry on shard zero.
The operator can inspect a log even when a FoundationDB audit has stopped
delivery. A watch reads a bounded initial selection and continues after
the same shard cuts. External subscribers go through the replay audit
gate. Stream listings use storage order, which can group IDs by shard.

The experimental [stamped layout](FDB_DELIVERY.md) assumes the writer
preserves all committed events. Its wait checks the target and subscriber
checkpoint. Damage to an earlier event can go undetected until audit.
This layout is opt-in and does not change PostgreSQL delivery.

## Independent cells

PostgreSQL remains authoritative within each independently writable cell. Events
are the source of truth; events and uniqueness share the local transaction.
Remote commands run from durable reactors, with named effects, a command id the
destination binds to the request's payload, destination deduplication, and request
and response checkpoints for reactions that do not finish. Delivery is at least
once. Business rejections require explicit transitions/compensation; transport
failures remain pending and retry. There is no atomic cross-cell commit.

Applications route requests between independent shops. Tokens and
subscription cursors identify their source database and reject a different source.
Application storage is independent of urdr's PostgreSQL store. An application
can consume committed events without accepting a database transaction.
`Observe` delivers typed events at least once on a reactor. The application
owns its writes and deduplicates by source-scoped position. `Stream.Replay`
can reconstruct an index without rewinding live consumers.

### Explicit RPC error contracts

A typed forwarding helper lets an application explicitly adopt a trusted
remote service's Connect code, message and details. This does not automatically
expose every downstream error or supply retries. Reactor effects continue to
use durable remote commands.
