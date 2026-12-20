# urdr — Failures and recovery

What a process stopping, a database or service outage, or a restore from a
backup leaves behind, what urdr does about it, and what the application
and its operators do. [SPEC.md](SPEC.md) says what urdr guarantees and
[API.md](API.md) how an application uses it; this document follows those
guarantees through failures on PostgreSQL.

For the optional FoundationDB client, follow the
[ownership, audit and recovery guide](FOUNDATIONDB.md).
Reopen with the same domain, source, stream type set and shard count.
An incompatible layout fails to open. There is no online repartitioning.

An App opened with [package backend](API.md#choosing-a-database-at-startup)
owns its storage: defer `App.Close` right after a successful open.
`Close` stops the App's `Run` and `Serve` calls and waits for them
before it closes the PostgreSQL pool, so workers return their
connections first. On FoundationDB it releases nothing: the binding keeps
one handle per cluster file for the process. Canceling the startup
context cannot interrupt a synchronous FoundationDB bind or undo it. A
failed open returns no App and leaves nothing open.
Set `WithOutcomeRetention` in the store options of either database
(`postgres` or `foundationdb`). Keep outcomes beyond the longest possible
redelivery.
A failed audit blocks delivery even when command writes continue.

For [speculative calls](API.md#speculative-execution), retry a lost reply
with the same ID and payload. The decision can run again before the saved
outcome is discovered. Never perform external writes from that decision.

## 1. A process stopping

A process can stop at any point: killed, out of memory, or the machine
losing power. Everything urdr stores commits in one PostgreSQL
`SERIALIZABLE` transaction with what depends on it, so a transaction
either happened in full or did not happen. What matters is which side of a
commit the process stopped on.

| Where the process stopped | What PostgreSQL holds | What happens next |
| --- | --- | --- |
| A command before commit | No events, unique claims or outcome | Retry with the same command ID |
| A command after commit | Events, unique claims and outcome | Retry with the same ID to get the saved outcome |
| An observer after writing but before acknowledgement | Progress may lag the destination | Deduplicate each redelivered position |
| A reaction, after its side effects and before its shard progress is stored | The commands it sent (each in its own transaction) and completed `urdr.Step` rows, not its timer changes or `urdr_followers.seq` | After the shard lease expires (or on restart), the reactor repeats those events: recorded steps return their saved results, commands replay their outcomes, and timer changes apply once |
| A step of a reaction, after its side effect and before `RecordStep` commits | Nothing of the step | The reaction runs again and repeats the step (`3) |
| A reaction's progress transaction | Nothing of that transaction: timer changes, step cleanup, and shard `seq` commit together | As above |
| A scheduled or timer command, after its transaction commits and before `Done` clears it | The command's events and outcome; the `urdr_schedule` row still claimed | The claim expires after a minute; the command runs again under its id, replays its outcome, and is cleared |
| `Migrate` creating urdr's tables in a new database | The tables, the number of shards, the schema's version, the database's identity and the shards' rows are one transaction: all or none | Next `Migrate` creates them |
| `Migrate` or `Run` seeding new reactors (`WithNewEventsOnly`) | The shard cursors of all the reactors seeded are recorded by one statement: all or none | Next `Migrate` or `Run` records them |
| A process holding a shard lease (`urdr_leases` or `coord/redis`) killed before release | The lease row/key stays until `expires_at` (default 15 s) | Another process acquires the lease once expired; even if two processes overlap due to clock skew or GC pause, the compare-and-set of `urdr_followers`, in a `SERIALIZABLE` transaction or in the one statement that passes events, commits only one |
| A lease is stored in `urdr_leases` but its answer does not reach the process (the connection breaks after the statement was sent) | A lease row nobody holds, until `expires_at` | The process remembers the owner it asked with and deletes that row before its next attempt for the lease, so it does not wait for its own row to expire; other processes wait for `expires_at` as for a killed process. A caller that stops does not cut the statement short: it is sent to its end, for two seconds at the most, and the lease it took is given back at once, so a process that stops while its reactors take their leases leaves none behind |
| After a commit, before a notice is sent | The committed data and incremented `urdr_shards.seq` | Other processes discover the change via `coord/redis` or the shard and control-table poll (default 100 ms) |
| A subscriber, after handling an event and before saving its `cursor` | The subscriber's own store decides | It resubscribes from its saved `cursor` and handles the event again |

A timer's command that is running when its timer is moved or canceled
finishes; what it did is not undone. When it ends, `Done` and `PutOff`
match the exact `(key, claim)` so a replacement or rescheduled command is
never affected.

Tests: `tests/crash_test.go` kills a child process (`SIGKILL`) at fixed
points of a command, a reaction, and a timer's command on PostgreSQL;
`mise run crash` kills it repeatedly at random moments under load and
verifies consistency.

### The client's side

A client that sends a command with an id (`WithCommandID`) and receives no
response or a transient error retries with the same id until it receives a
decision. Command ids are shared across clients (use UUIDs). Commands
without an id are not deduplicated.

The store reserves a command id with a primary-key upsert inside the same
transaction as its events and final outcome. Other transactions cannot see an
incomplete reservation; a failure rolls it back. Expired outcomes can be replaced
under the configured retention. This avoids a negative predicate read before
inserting a new command id, which can cause serialization conflicts between
otherwise unrelated commands.


### How durable a commit is

With `fsync=on` and `synchronous_commit=on`, commits wait for local WAL flush.
Survival of a primary host loss depends on the deployment's replication and
failover policy. Asynchronous replicas can lose acknowledged recent commits;
configure synchronous replication when that tradeoff is unacceptable. urdr does
not implement database failover or weaken PostgreSQL durability settings.

### Cart example during worker downtime

`GetTotals` reads current cart state. `GetSkuTotals` may lag. With an
`after` token it waits for the observer to catch up or the request to end.
The example restores its private index from history before serving.

## 2. Outages and decisions

urdr distinguishes a domain decision from a failure to decide. A decision
is recorded under the command's id and returned on every retry; a failure
is not recorded.

| What happened | The client gets | Recorded under the id |
| --- | --- | --- |
| Handler or `Load` returned a `*connect.Error` with a decision code (`InvalidArgument`, `FailedPrecondition`, `PermissionDenied`, `NotFound`, `AlreadyExists`, …) | That error | Yes |
| `urdr.Unique` claim collision | `AlreadyExists` | Yes |
| A stream of the command was deleted | `FailedPrecondition` | Yes |
| Handler returned a non-Connect error, or `Unavailable`, `Internal`, `Unknown`, `Aborted`, `Canceled`, `DeadlineExceeded` | `Internal` or that code | No |
| `Load` returned a non-Connect error | `Unavailable` | No |
| PostgreSQL serialization conflict (`40001`) | Transparently retried by `store/postgres`; `Aborted` if retries exhaust | No |
| PostgreSQL unreachable, connection cut, or timeout | `Internal` (or `Canceled` / `DeadlineExceeded`) | No |
| Command lost optimistic version race too many times | `Aborted` | No |
| Stream is not at `WithExpectedVersion` | `Aborted` (for reaction/timer commands: `FailedPrecondition`, recorded) | No (Yes for reaction/timer) |
| Authorization check (`WithAuthorization`) denied or failed | Its error | No (denial recorded for reaction/timer) |

### A paused reactor

Pausing a reactor or relay (`Reactor.Pause`, `urdr pause`, or the console)
writes a row to `urdr_paused` under the reactor's name, forgets recorded
failures across all of its shards, and announces `coord.NoticeResumed`.
Every process running any shard of that reactor stops starting new
reactions; in-progress reactions finish and commit. The process
that pauses a reactor tells its own reactors before `Pause` returns. Another
process that the notice has yet to reach, at the latest by its next poll,
reacts to the events it appends itself until it does: it reads nothing for
them, and so not that the reactor is paused. The progress of such a
reaction is recorded and tells the process of the pause. It is the same
with an event another process skipped, or a reactor it reset: the process
may react once more to an event of its own, and its progress finds the
position moved and records nothing. While paused, events
accumulate in `urdr_events` and lag metrics (`urdr.lag`, `urdr.paused`)
reflect the pause without failing `/readyz`. Scheduled commands already in
`urdr_schedule` still run when due, and streams with un-reacted events
cannot be deleted until resumed and passed.

### A Signal or Leases outside PostgreSQL

`postgres.WithSignal` and `postgres.WithLeases` accept `coord/redis` (or
any `coord` implementation). When Redis fails, stalls, or grants a lease
to two processes:
- Lost notices are recovered automatically by `urdr_shards` polling.
- Failing `Leases` fall back to PostgreSQL's `urdr_leases` table.
- Overlapping leases cannot corrupt data because every `urdr_followers`
  update checks the expected `seq`: inside a `SERIALIZABLE` transaction, or,
  for the statement that passes events no handler takes, in the one
  statement that moves it.

## 3. Side effects outside the database

Reactors and relays deliver events **at least once**. Use:
- **`e.IdempotencyKey(effect)`** (derived from `(run_id, stream_type,
  stream_id, version, effect)`, never from `(shard, seq)`) to make
  external API calls idempotent across retries and backup restores.
- **`urdr.Step`** to checkpoint each external side effect's result under
  `(reactor, event_key, step_name)` so a partial failure does not repeat
  earlier steps.

## 4. Backing up and restoring

### What a backup holds

Back up urdr's entire PostgreSQL database as one consistent snapshot.
Back up each application index with its receipts or rebuild it from
retained history. Restoring only a destination can leave the live checkpoint
ahead of its data.

| Table | What it keeps |
| --- | --- |
| `urdr_workers` | Expiring follower placement hints; no event or checkpoint authority |
| `urdr_meta` | Database configuration (`source_id`, `shard_count`, schema version) |
| `urdr_shards` | Per-shard latest `seq` (`0..N-1`) |
| `urdr_streams` | Per-stream latest version and update time |
| `urdr_events` | All events, indexed by `(shard, stream_type, stream_id, version)` and `(shard, seq)` |
| `urdr_commands` | Command deduplication outcomes and immutable request hashes |
| `urdr_routes` | Domain and key assignments, previous owners and handoff phases |
| `urdr_domains`, `urdr_cells` | Movable domains, cell identities, endpoints and pending expansions |
| `urdr_route_queue` | Outstanding route and address updates per recipient in the directory |
| `urdr_route_replica`, `urdr_peer_replica` | Local key owners and service addresses |
| `urdr_transfers`, `urdr_transfer_events`, `urdr_transfer_commands` | Temporary copies for self-registering cells in the directory |
| `urdr_partitions` | Per-stream write permissions and peer cell |
| `urdr_imports` | Imported stream history with original source IDs |
| `urdr_unique` | Cross-stream unique claims (`urdr.Unique`) |
| `urdr_followers` | Per-shard `seq` for every reactor, and relay |
| `urdr_paused`, `urdr_failures`, `urdr_skipped` | Reactor pause state, active failures, and skipped events |
| `urdr_steps` | Recorded step results for in-flight or skipped reactions |
| `urdr_schedule`, `urdr_timers` | Scheduled commands (a row with an empty command marks a cancelled timer until the next poll deletes it) and per-timer last change `(shard, seq)` |
| `urdr_deleted`, `urdr_snapshots` | Deleted stream tombstones and stream snapshots |
| `urdr_leases`, `urdr_requests`, `urdr_registry` | Ephemeral shard leases, operator requests, and application metadata |

### PostgreSQL backups

Back up the entire database with `pg_dump`, or use PostgreSQL physical backups
and WAL archiving for point-in-time recovery. Include schema, data, and sequence
state; a table-by-table export taken at different times is not sufficient.
Stop application processes before restoring and restart them afterwards to clear
in-memory caches. Follow the PostgreSQL backup tool's restore instructions.

### Restoring an earlier state

If you restore to a point in time before recent commits:

1. **Rotate the source identity** (standalone single-store databases only) while every application process is stopped:
   ```sql
   UPDATE urdr_meta SET value = gen_random_uuid()::text WHERE key = 'source_id';
   ```
   This invalidates previously issued tokens/cursors without creating gaps in the
   contiguous log. Do not advance shard sequences artificially. **Do not rotate
   `source_id` on an enrolled cluster or cell member**: cluster membership checks
   compare each member's `source_id` against `urdr_cells` (`identity-mismatch`),
   and `urdr_grants`, `urdr_archive`, and `urdr_imports` reference the enrolled
   source identity. Restore the directory and cluster members together instead.
2. **Restart all application processes** to clear cached source IDs and state.
3. **Subscribers** must deliberately reset to an appropriate checkpoint in the
   new source namespace and tolerate replay. Old-source positions are rejected.
4. **External effects remain done.** Preserve recorded event `run_id`s and remote
   effect identities. Reconcile effects from commits lost in the restore before
   resuming business processing; rotating source identity does not undo a charge.
5. **Routing directories** cannot be restored independently without reconciling
   every cell's ownership. A lost assignment can otherwise route existing data to
   another cell. Keep writers stopped until authoritative mappings agree.

### Checking a restored database

1. Start the application; `Migrate` verifies `shard_count` and schema.
2. Check reactor lag in the console or with `urdr status`.
3. Verify invariants return zero rows:
   ```sql
   -- Any follower ahead of its shard's latest seq.
   SELECT f.name, f.shard FROM urdr_followers f
   JOIN urdr_shards s ON s.shard = f.shard
   WHERE f.seq > s.seq;

   -- Any timer command missing its timer water-mark row.
   SELECT key FROM urdr_schedule s
   WHERE timer <> ''
     AND NOT EXISTS (SELECT 1 FROM urdr_timers t WHERE t.timer = s.timer);
   ```
4. Resend a command id known to be in the backup and verify it replays its
   recorded outcome without appending a new event.

## PostgreSQL transaction performance

Single-stream appends without a command ID, unique claims, snapshots or
a transaction callback can use a single statement. All shards share the
database CPU, storage and WAL.

Every transaction of the store sets `enable_seqscan` to `off` for itself, in
the round trip of its first statements. PostgreSQL scans a table of few rows from
end to end even to change one row by key, and under SERIALIZABLE such a scan
locks all of the table, so that transactions changing different rows fail
each other with SQLSTATE 40001: urdr's own small tables (the cleanup of
`urdr_steps`) and tables accessed through `ExecuteWith`. With the setting
PostgreSQL uses an index where one serves; a statement that no index serves
still scans, and still locks the table. A scan of an index locks the page of
the index it reads, not the row: transactions that change different rows of
a small table still fail each other when one of them adds an entry to that
page, which an update does when it changes an indexed column or finds no
room for the new version of the row on the row's page. A lower `fillfactor`
on such a table leaves room for more versions and so delays this; the
transactions that still fail are run again. The setting does not reach
statements outside the store's transactions, such as queries on the pool.

A process keeps the stream type and the case of the last 128 events it
appended to each shard. When every event a shard has after the head a
reactor caught up at is among them and none of the reactor's handlers takes
any, the reactor sends one statement in place of a round: it moves the
position from that head to the shard's, through the primary key, when the
position is there and the reactor is not paused, and removes the failures
recorded up to it. It reads no event. Such an event costs the reactor that
one round trip; it has no span and is not counted among the reactions
applied, as an event a round passes for a handler of another case is. When
the statement moves nothing, because the reactor is paused or its position
is elsewhere, a round follows. An event of another process, one the store's poll told the
process of before its own append returned, one that follows an event the
reactor has yet to react to, and the first event of a shard the reactor has
no position on, are passed by a round as before: with a read and a progress
transaction, and no handler.

The statement is a transaction of its own, at the pool's isolation level
(read committed unless the pool sets another) and not SERIALIZABLE: it changes one row, which it finds by its key and the position
it expects, so of a round's progress and such a statement on the same
position, or of two such statements, one moves it and the other finds it
moved. A pause that commits while the statement runs can find the position
moved after it, past events no handler takes.

A reactor that a round, or a statement that passes events, left nothing on
a shard knows where it is there. While it does, it reacts to the events its
own process appends after that with no read: the process keeps the last 16
events it appended to each shard whole, those of no more than 8 KiB of data,
as a read would give them, with the time the store gave them. No reaction
was begun for them that could have recorded a step, and the progress
transaction tells of a position another process moved and of a pause, so
such a reaction is its handler and one round trip. The reactor knows its
position no more once a reaction fails or leaves events, its positions are
read again (after a pause, a resume, a skipped event, a forgotten failure,
or while the process is not listening), or its lease is lost: a round
follows. A round also follows for the events of another process, for more
than the process keeps, and for one the store's poll told of before the
process's own append returned.

A round reads whether the reactor is paused, its position, the
events after it and the steps recorded for them, all as one batch outside a
transaction, so that a reaction's steps read nothing: a step that runs is
one statement and one that is replayed is none. Recording a step requires
PostgreSQL 19 or later. `ON CONFLICT DO SELECT` returns the winning result
even when another process committed it after the statement started.

For the events a reaction finished, the progress transaction is one round
trip, a batch without BEGIN
or COMMIT: the new position, what the reaction writes (timer changes, step
cleanup, a skipped event), the failure cleanup and the pause check travel
together, and for a reaction that writes nothing they are the position's
one statement. The reaction gives those statements before they are sent and reads
nothing through them (`store.Writer`). The position statement moves the
position row through its primary key only from the position the round read,
without reading it, so that the rounds of other shards do not conflict on a
small `urdr_followers` table. At another position it fails, so that
PostgreSQL skips the statements behind it and rolls the batch back: a round whose
position another process moved, or a reset took away, commits nothing, and
the server log has an `invalid input syntax for type integer: "urdr: another
process recorded the progress of the reactor (false)"` error for it. The round's position is the
one it read, not one told from its events: the sequences of a deleted
stream are missing from a shard, and a reactor that reaches them passes
them.

A reactor runs a round on a shard when the shard's head is past the head it
had when the reactor last caught up there. The process keeps the heads it
knows: those of the events it appended, and those the store had seen when
it told of events appended by another process. The store's poll of the
database (100 ms by default) reads every shard's head, and a notice a
Signal brings is told after one such read. Heads the store sees while the
process waits for an append of its own are kept from the reactors until that
append is back, and no longer than 20 ms: they are mostly that append's
events, which the process then has and its reactors need not read, and an
event of another process among them waits that long at the most. The reactor reads its own
positions only when it takes its shards, when the store has seen no heads, after a
failure was forgotten or a reactor paused or resumed, and while the process
is not listening for notices. That read tells it where it is on the shards
it has nothing left on, and whether it is paused: unless it is, it reacts
to the events its process appends there next with no read, the first of
them too. It does not read which reactors are paused before a round: the
round reads that with its events.

A reaction's timer change is one statement that reads nothing: an upsert of
the timer's row in `urdr_timers`, which a change older than the row's does
not pass, and with it an upsert of the timer's one row in `urdr_schedule`
(schema version 6 adds the unique index `urdr_schedule_one_per_timer` and
the columns `scheduled` and `was_scheduled` of `urdr_timers`; `Migrate`
upgrades version 5 in place). The rounds of other shards that change other
timers therefore do not conflict on small tables. A cancellation does not
delete the row, which would be a read: it overwrites a scheduled timer's row
with one that has an empty command and is due at once, and the next poll for
due commands deletes it. Such rows are not listed as scheduled commands and
not counted as overdue. A cancellation of a timer that has no schedule
writes no row. When a reaction that runs again schedules a timer under the
key an earlier run gave another timer, the transaction fails on the
schedule's primary key and runs once more, deleting the other timer's row
first.

### Worker membership and local scale-out

Schema version 2 adds `urdr_workers`; `Migrate` upgrades version 1 without
rewriting events. Every follower process refreshes its membership each second,
with a 5-second database-clock expiry. A refresh is one database round trip,
a batch without BEGIN or COMMIT, as is a look for scheduled commands that are
due and the clearing or putting off of one that ran. Graceful shutdown withdraws the member;
a killed process expires. Reassignment cancels local work and releases leases.
Actual recovery also depends on the lease expiry (normally 15 seconds), in-flight
transactions, and database availability. Expired records in an active scope are
removed on subsequent heartbeats. An abandoned scope may retain expired hints;
these can be deleted without affecting events or follower progress.

Heartbeat failure falls back to lease arbitration. Overlap can cause
redelivery. More workers than groups cannot increase parallelism.
A hot shard advances at the speed of its handler. Batch writes can reduce
destination calls, but a slow destination can also delay other shards
assigned to the same worker.

Each PostgreSQL store groups queued checkpoint-only updates by reactor,
up to 32 requests per transaction. By default each reactor gets one writer
per four units of `GOMAXPROCS`, rounded up. For example, 8 allows two
writers and 16 allows four. New submissions pick up changes to the Go CPU
budget. Writers above a reduced limit finish their current work and retire.
Use `postgres.WithCheckpointWriters(n)` with a positive number for a fixed
limit. Both modes cap concurrency at the pool's maximum connections.
Reactors share the pool with commands and queries.

This CPU-based starting point does not measure database capacity. Compare
throughput, pool wait time and reactor lag under sustained load before
raising the limit. More writers can reduce the number of updates per batch.

There is no batching delay on an idle writer. A slow commit can hold up
the other shards in its group. If the transaction fails, callers retry
their checkpoints separately, with the same expected positions. A lost
comparison does not advance that shard again. A crash or an uncertain
commit can still lead to redelivery.

The load server accepts `CHECKPOINT_WRITERS` and `REPORT_WRITERS`
independently. Each defaults to automatic sizing against its own pool.
The application's report writers use a separate queue and commit
receipts with SKU changes before acknowledging delivery. Losing the reports
database stalls this index. Other cells keep their own queues. Adding a
process adds writers and database load. It does not move data or split a
hot shard. Monitor lag and commit latency on both databases.

## Independent cells and external read models

Each cell has its own database, event log, local admin API/console, and recovery
boundary. There is no combined cross-cell admin console in this release. Reactor
failures, pauses, retries, and step results expose remote work through existing
operational APIs and telemetry. Inspect the destination as well as the source.
There is no separate remote-delivery queue dashboard yet.

Remote delivery is at least once. Keep destination command outcomes for the entire
supported outage/replay period (the destination store's `WithOutcomeRetention` must reflect this).
The request and response steps are written when the reaction fails or gives up on
its event; a reaction that finishes writes neither. A reaction that runs again with
nothing recorded (its process stopped) sends its request again under the same
command id, so destination deduplication remains necessary during replay, and an
urdr destination fails a request that differs from the one it took under the id
(`the command id was used for another command`, which the source reports as a
failed reaction whose request changed, not as a rejection). A source
restart after destination commit retries the same identity. HTTP authorization and
service credentials belong to the configured typed client.

A stalled destination stalls its dependent reactor shard; unrelated cells have
independent workers. Per-destination queues and circuit breakers
are not implemented. Do not assume complete failure isolation inside one reactor.
External read-model updates must be idempotent and commit their consumed position
with their data where supported. They cannot use the event DB's transaction for
atomic cross-DB updates. Monitor replication lag before serving freshness-sensitive
queries. A reactor wait covers acknowledgement, including skips.

### Migrating from managed views and SQL projections

Replace single-stream reads with `StateAt` where the folded state suffices.
For an index or aggregate, register `Observe` or `ObserveBatch` on a **new**
reactor name. Old checkpoints can still exist in `urdr_followers`. Reusing
a name can skip history needed by the new destination.

1. Back up the event database and the old read models. Check that retained
   events cover the required history. Replay cannot recover deleted events.
2. Drain pending projection operations with the old workers before retiring
   them. Update clients and the console together. The projection rebuild
   and resume RPCs are gone.
3. Build a separate destination from history with the new reactor. Check
   lag, skipped events and totals before switching readers. Keep the old
   data for rollback. Migration does not drop legacy tables or copy rows.

### Rebuilding an application-owned read model

For an offline rebuild, stop all writers to that read model and the
corresponding reactor on every process. Keep the source event log and
reactor checkpoints. Prepare an empty destination, including empty deduplication
state, and run `stream.Replay(ctx, apply)` for the registered stream type.
On a connected App (`urdr.Connect` / `urdr.ConnectClient`), `Replay` and
`ReplayBatch` capture cuts across all live cells and archived retired members;
if any non-detached cell is unreachable at capture time or during reads, replay
fails with `Unavailable` rather than silently skipping that cell.
The application owns the destination schema and credentials. A crash can
leave a partial result. Restart replay with the same idempotent handler.
Keep reads off the partial result. Switch to the rebuilt destination,
resume the reactor and verify catch-up before serving fresh reads.

On the PostgreSQL cluster server, optional `outcome_retention` bounds how long
explicit command IDs remain in `urdr_commands`. Unkeyed commands marked
`ephemeral_outcome` are pruned in bounded batches after one hour by a dedicated
background goroutine using the `urdr_commands_ephemeral_recorded_at` partial
index without blocking membership sync.

Live processing may repeat events in the replay range. Keep receipts with
the data they describe. Restoring the destination to an earlier point than
the reactor checkpoint requires replay even when the reactor shows no lag.
A new reactor name starts from history by default and can also build a
separate destination while the old one serves reads. Never replay unrelated
side effects such as charging a customer.

### Batch query and forwarding boundaries

Limit key counts in proto and enforce authorization in the application.
For a shared index, apply receipts and changes in one transaction.


`Forward` makes a remote error's code, message and details public by explicit
application choice. It preserves local causes for diagnostics but forwards no
HTTP metadata and performs no automatic retry. A failed forwarded command can
have an unknown outcome; retry only with its original command ID. Durable
background delivery still requires `RemoteCommand.Send`.

### Storage clusters

For independent servers follow the [server runbook](CLUSTER_SERVER.md#runbook).
Increase `WithWorkers` on a connected App when independent shards wait
on I/O. Watch durable acknowledgements, lag per shard, empty requests,
and destination lock waits. Adding Apps multiplies the polling budget.
A single busy shard still has one current grant. If an App fails, another
can retry after grant expiry using the same subscriber name and receipts.
Changing the worker count requires no data migration.
When measuring command traffic, a lookup miss can also supply the first
history page. Count both lookup and history calls when comparing servers.
Use `urdr cluster status` on a server host to check placement, member
identity, archive progress and subscriber lag. A missing member credential
in the operator shell leaves its live head and lag unknown.
Only server replicas and local operators need storage credentials. The
following steps apply to Apps using direct database connections.

1. Back up the directory and event databases together. Use a fresh storage
   domain and a dedicated database per member. Never mix URL-based cells
   and direct storage members in one domain. Quiesce writers and workers
   before adopting an existing single database. Enroll it alone first.
   Initial map entries are processed in name order. An error can leave
   earlier enrollments committed. Retry with the same names and databases.
2. Give every App the same trusted configuration, including all database
   credentials, stream definition, shard count, bucket count, observer names
   and outcome retention (note that standalone server mode `urdr server`
   currently retains command outcomes indefinitely with no automatic purge). Credentials stay in the process. Each App uses a
   pool per event database, one shared directory pool and a separate LISTEN
   session per member. Budget connections and workers across all replicas.
   Use PostgreSQL coordination or separate external coordination namespaces
   for each database. The directory temporarily holds sensitive event data.
3. Add an empty database with a new identity. Roll out its pool to every
   App. The first `Add` or updated startup map requests a rebalance.
   For continuous coverage, drain instances with the old configuration
   from traffic before enabling expansion. There is no simultaneous
   configuration switch. A stale route may hit a fence until the local
   background refresh catches up. Retry transient failures with the same
   IDs and payload. A timeout can mean the write committed.
4. Monitor `urdr_cells.rebalance` and `urdr_routes.phase` as below.
   `WaitRebalanced` covers the members attached at the start of the call
   and refreshes this handle. It does not wait for every App's in-memory
   map. The export, import and activation procedure below applies unchanged.
   Drain lag and resolve skipped events at the original source. A stopped
   worker or a failed member can delay expansion. A hot stream stays on
   one writer. Splitting independent work requires independent stream IDs.
5. A running App can continue serving healthy owners and their observers
   during a database outage. No failover writer is elected. Restore the
   same database with its ownership history. An unavailable original log
   can block a token wait even after its stream moved. `Check` and `/readyz`
   report whether a background probe saw at least one reachable member.
   Inspect each database independently for full health. Startup requires
   all configured event stores to be reachable. An enrolled set can reopen
   offline with the directory pool disconnected (use `postgres.New` with
   a lazy pool). Enrollment and transfers require directory recovery.
6. Keep former owners for delivery, replay and token waits. Removing a
   database, replacing a source with a clone or independently restoring
   ownership metadata is unsafe. Restore a consistent backup of the entire
   set with traffic stopped. An external index needs its own backup and
   receipt recovery or a replay into a new destination.

### Self-registering cells

Follow [the setup example](API.md#starting-a-self-registering-cell). Back up
the directory and cells together. Stop traffic and workers before enrolling
an existing database. Use identical stream definitions, reactor registrations,
shard counts, bucket counts and command retention. Start with a fresh domain.
Only the founding cell may adopt an existing unenrolled database. Use empty
databases for subsequent cells. Keep the service
endpoint ready for local requests when advertising a new cell. Check
readiness at the service load balancer. Each replica needs the directory
and its own database credentials. Restrict directory writes to trusted
services and authenticate requests to the advertised endpoints. Use TLS.
The directory holds sensitive event history and outcomes during moves.
Include it in the same access, backup and retention controls as event logs.

Each process uses one extra directory connection for `LISTEN`. The workers
check durable state periodically even if notifications are missed. A worker
renews membership after checking the local database and syncing routes.
After ten seconds without renewal, cutovers stop waiting for its receipts.
An unavailable owner blocks all its buckets, including new keys. Restore
service at the same address or rejoin with the same name and database and
a new endpoint. Never start a fresh database under an existing identity.

The inbound worker plans up to 100 bucket transfers per round.
The next batch in that domain waits for current transfers to finish, so
a stalled move delays later expansions. Other active buckets can still serve requests.
During `export` the source fences the bucket, enumerates its streams and
checks reactor progress. Lag rolls back the fence for retry. A directory
transaction stores every member's history, tombstone and command outcomes
and marks `import`. The destination commits its staged copy. The directory
then switches owners, deletes the temporary rows and records `activate`.
Before enabling the new guard, the destination waits for the current
members to persist the new route. A member that stops renewing eventually
drops out of this wait and catches up from its queue on return. The source
stays fenced throughout. The destination clears the phase after enabling
its guard. A crash can leave
a bucket unavailable. Restart the affected services with the same configuration.
Workers retry these durable steps. Check `urdr_routes.phase` and
`urdr_cells.rebalance` using the queries below. Resolve any skipped events
or reactor lag. Never edit assignments to force a transfer.

The old logs and checkpoints remain on their original owners for delivery,
replay and waits. Keep former owners and separately manage application read
models. Deletion on a new owner cannot erase the old copies. The same hot
key limits and consistent backup requirements apply to both modes.

#### Directory outages

Each self-registering cell stores the domain's routing map on disk. The local
guard grants service to an owner. A replicated route only supplies a client
address. Notifications wake the sync worker. Polling and a durable queue
also cover missed notifications and restarts. Monitor pending replication
in the directory with the following query.

```sql
SELECT domain, recipient, count(*) AS outstanding
FROM urdr_route_queue
GROUP BY domain, recipient;
```

- During a directory outage, serve new and existing keys in settled buckets
  with reachable owners. Keep the database, bucket count and service address
  intact on restart. Workers resume after verifying the original directory.
- Enrollment, endpoint updates and moves need the directory. A bucket fenced
  midway through a transfer can stay unavailable.
  Other active keys remain usable. If a cell is down, its own keys and work
  depending on them can fail or stall. Never promote a stale copy.
- Address changes allow up to 500 ms for replication before
  returning. A lagging or partitioned router may still miss a recent change.
  Keep old service addresses available during endpoint changes. Check the
  queue before planned maintenance. A retired owner rejects live stream
  reads and writes even when a disconnected router still targets it.
- Previous per-stream discovery domains and explicit maps cannot be opened
  as bucket domains. Schema migration alone cannot safely reassign their data.
  Keep the previous deployment until an offline repartition into a fresh
  domain is possible. There is no automated conversion. Avoid mixed versions.
  Let initial synchronization finish before serving. Back up all databases
  consistently. Independent rollback or two writable copies of one database
  can invalidate the fences. Database failover is an operator responsibility.

### Moving streams between cells

The following procedure uses the explicit `OpenPartitions` store map.

1. Back up the directory and cells together. Stop traffic and workers for
   initial enrollment. Check that keys equal stream IDs, command IDs are
   unique across the domain, and all cells have identical stream definitions,
   shard counts, reactor registrations and outcome retention. Use distinct
   databases and permanent names. Upgrade all processes and migrate every
   database. A restored clone has the same source ID and cannot be a new cell.
2. Call [`OpenPartitions`](API.md#moving-existing-streams) with the full set
   of cells. It registers existing streams, tombstones and command outcomes,
   takes table locks and installs persistent ownership triggers. Enrollment
   commits per cell. On error keep traffic stopped, correct the cause and
   reopen with the same identities. Never edit routes or disable the triggers.
   Dedicated cells exclude unique claims, scheduled work, two-stream commands
   and application writes through the event transaction.
3. Deploy routers using `Partitions` for all reads and writes. Start workers
   on each cell. Use shared application read models or arrange their transfer
   separately. Keep operator access to all stores inside trusted infrastructure.
4. To expand, prepare the new cell and its workers. Open the full map with
   the new cell and switch traffic to updated routers. An older router may
   fail requests for keys owned by the new cell. During a staged rollout,
   use `postgres.WithAutoRebalance(false)` on all processes and keep traffic
   on the old set until the expanded routers are ready. The flag only
   suppresses moves. A router can still place new keys on any configured cell.
   Reopen with the default settings to start pending work.
5. The first enrollment and schema upgrades leave existing placements intact.
   Each added cell gets a durable request. A directory lease coordinates
   routers. A worker plans up to 100 keys per target per round, moves them
   serially and repeats until no candidates remain. It logs errors and retries
   with backoff. Keep a process with the complete map running. Restarting
   with the same configuration resumes unfinished work. For manual moves
   use `Plan`, `Rebalance` or `Move` with a deadline.
6. A move locks one directory row,
   drains writers on the source and checks reactor progress. For
   `store.ErrBehind`, catch up lagging reactors and resolve skipped events
   before retrying. Keep reactor registrations stable throughout. A long
   stream increases the write pause, storage cost and first fold latency.
   Snapshots rebuild from history. Other keys remain writable subject to
   shared connection pools, database capacity and shard contention.

Inspect pending expansions and unfinished moves on the directory database.

```sql
SELECT domain, cell FROM urdr_cells WHERE rebalance;

SELECT domain, partition_key, previous_cell, target, phase
FROM urdr_routes WHERE phase <> '';
```

For manual recovery, retry `Move` with the same key, previous cell and target after a timeout,
crash or lost reply. In `copying` the source may already be fenced. The
destination stages history and outcomes only after the source fence commits.
In `copied` the destination is staged. In `activating` the directory points
to it and the final step enables writes. Recovery proceeds forward. Never
promote a partial copy during an outage. A failed dependency can leave the
key unavailable until recovery. Retry requests through the router with the
original command ID. Verify the new owner, stream version and worker progress.

Retain every former owner, including its log, checkpoints and ownership rows.
An old token still requires `Await` on its original database. A new owner
delivers only new events. Rebuild application data from every original log,
preserving per-stream version order across moves and deduplicating by scoped
position. External effects and independent subscriptions have their own
progress. Deleting a stream on the current cell does not erase former copies.
Restore a consistent set of directory and cell backups with traffic stopped.

## FoundationDB audit and recovery

The FoundationDB adapter stores cell data under the tuple prefix
`(domain, ...)` and audit metadata under `("audit", domain, source)` and
`("audit_cut", domain, source, shard)`.

### Periodic full audits

Delivery paths run incremental audits from each shard's `audit_cut` watermark.
To verify historical records below the current watermark (for example, on a
scheduled maintenance job or after a restore), call
`foundationdb.Audit(ctx, client)` on an open client. It scans every shard from
offset 0 in parallel and verifies every log digest, directory link, stream
version, and subscriber lane.

### Recovering from an isolated subscriber lane halt

If an audit finds an inconsistent subscriber `lane` row, it marks only that
subscriber's lane `Halted: true` so cell writes and unrelated subscribers keep
running, while `Pull`, `RenewGrant`, `Ack`, and `Passed` for that subscriber
return `DataLoss`. To recover:

1. Preserve the corrupted lane record and compare the subscriber's external
   receipts against the cell log.
2. Either start a new subscriber name to rebuild from the log (or via
   `Replay` / `ReplayBatch`), or—after reconciling receipts—clear the halted
   lane key `(domain, "lane", subscriber, shard)` while that subscriber's
   workers are stopped.

### Recovering from a cell-wide audit halt

If an audit finds shard log or directory corruption, it writes `"halt"` to
`("audit", domain, source)`. `Check()` (`/readyz`), `CommitDecision`, and all
delivery RPCs fail with `DataLoss`. Never clear `"halt"` to bypass
verification. To recover:

1. Stop all writers and consumers for the halted cell.
2. Preserve a backup/snapshot of the halted database for investigation.
3. Restore the complete database from a verified consistent backup (or rebuild
   into a fresh source), and reconcile any external effects committed after
   the backup point.
4. If restoring an earlier snapshot into the same database or intentionally
   wiping a test/staging domain, clear both the domain prefix `(domain, ...)`
   and its external audit keys `("audit", domain, source)` and
   `("audit_cut", domain, source, *)` while traffic is stopped so stale
   `audit_cut` watermarks do not mismatch the restored log.
5. Run `foundationdb.Audit(ctx, client)` against the restored database and
   confirm it returns `nil` before re-enabling traffic.
