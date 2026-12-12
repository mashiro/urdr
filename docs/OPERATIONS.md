# urdr — Failures and recovery

What a process stopping, a database or service outage, or a restore from a
backup leaves behind, what urdr does about it, and what the application
and its operators do. [SPEC.md](SPEC.md) says what urdr guarantees and
[API.md](API.md) how an application uses it; this document follows those
guarantees through failures on PostgreSQL.

## 1. A process stopping

A process can stop at any point: killed, out of memory, or the machine
losing power. Everything urdr stores commits in one PostgreSQL
`SERIALIZABLE` transaction with what depends on it, so a transaction
either happened in full or did not happen. What matters is which side of a
commit the process stopped on.

| Where the process stopped | What PostgreSQL holds | What happens next |
| --- | --- | --- |
| A command, before its transaction commits (deciding, or inside the transaction including `StreamView`, inline `View`, `Unique` claims, and inline `SQLProjection`) | Nothing of it: no events, no shard sequence increment, no outcome under its id, no view or unique rows | The client gets no response and retries with the same command id; it runs once |
| A command, after its transaction commits and before the client got the response | Its events, shard sequence increment, command outcome, unique claims, and inline views together | Retried with the same command id, it returns the recorded outcome (versions, token, or rejection) and does not run again |
| A background view or SQL projection applying a bounded shard-group batch | Its view/table writes and the affected shards' `urdr_followers.seq` values change in one transaction: both or neither | Another process claims the shard lease (after lease expiry) and applies the batch from the last recorded `seq` |
| A background `View` blue-green rebuild (`WithVersion(n)`) | The new table `urdr_view_<name>_v<n>` partially backfilled; `urdr_views.active_version` still points to the old version | Queries keep reading the old version; when a process resumes, backfill continues from each shard's recorded `seq` until all shards catch up and `active_version` flips atomically |
| A reaction, after its side effects and before its shard progress is stored | The commands it sent (each in its own transaction) and completed `urdr.Step` rows, not its timer changes or `urdr_followers.seq` | After the shard lease expires (or on restart), the reactor repeats those events: recorded steps return their saved results, commands replay their outcomes, and timer changes apply once |
| A step of a reaction, after its side effect and before `RecordStep` commits | Nothing of the step | The reaction runs again and repeats the step (§3) |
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

### Cart example during projection downtime

`GetTotals` reads the inline `cart_summaries` row, so it stays current
while background workers are stopped. `GetSkuTotals` without a token can
return an older count or zero before the first event is applied. With
`after`, it waits for the named positions and can fail if the projection
stops or the request times out.

On an existing example database, the new `sku_totals` follower starts
from the beginning of the retained cart events. It uses its own table
and checkpoints. The old per-cart `cart_totals` table is left untouched.

## 2. Outages and decisions

urdr distinguishes a domain decision from a failure to decide. A decision
is recorded under the command's id and returned on every retry; a failure
is not recorded.

| What happened | The client gets | Recorded under the id |
| --- | --- | --- |
| Handler or `Load` returned a `*connect.Error` with a decision code (`InvalidArgument`, `FailedPrecondition`, `PermissionDenied`, `NotFound`, `AlreadyExists`, …) | That error | Yes |
| `urdr.Unique` claim collision or inline SQL `UNIQUE` violation | `AlreadyExists` | Yes |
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

Back up the entire PostgreSQL database as one consistent snapshot so all
`urdr_*`, `urdr_view_*`, and application SQL tables agree as of one MVCC
timestamp. Never restore individual tables in isolation.

| Table | What it keeps |
| --- | --- |
| `urdr_workers` | Expiring follower placement hints; no event or checkpoint authority |
| `urdr_meta` | Database configuration (`source_id`, `shard_count`, schema version) |
| `urdr_shards` | Per-shard latest `seq` (`0..N-1`) |
| `urdr_streams` | Per-stream latest version and update time |
| `urdr_events` | All events, indexed by `(shard, stream_type, stream_id, version)` and `(shard, seq)` |
| `urdr_commands` | Command deduplication outcomes and immutable request hashes |
| `urdr_routes` | Authoritative immutable domain/partition-to-cell assignments |
| `urdr_unique` | Cross-stream unique claims (`urdr.Unique`) |
| `urdr_view_<name>_v<N>` & `urdr_views` | Materialized `StreamView`/`View` rows and active blue-green version pointers. A table name longer than 63 bytes is cut and ends in a digest of the whole name |
| `urdr_followers` | Per-shard `seq` for every background view, SQL projection, reactor, and relay |
| `urdr_paused`, `urdr_failures`, `urdr_skipped` | Reactor pause state, active failures, and skipped events |
| `urdr_steps` | Recorded step results for in-flight or skipped reactions |
| `urdr_schedule`, `urdr_timers` | Scheduled commands (a row with an empty command marks a cancelled timer until the next poll deletes it) and per-timer last change `(shard, seq)` |
| `urdr_deleted`, `urdr_snapshots` | Deleted stream tombstones and stream snapshots |
| `urdr_leases`, `urdr_requests`, `urdr_registry` | Ephemeral shard leases, operator requests, and application metadata |
| Application SQL tables | Custom `SQLProjection` read models |

### PostgreSQL backups

Back up the entire database with `pg_dump`, or use PostgreSQL physical backups
and WAL archiving for point-in-time recovery. Include schema, data, and sequence
state; a table-by-table export taken at different times is not sufficient.
Stop application processes before restoring and restart them afterwards to clear
in-memory caches. Follow the PostgreSQL backup tool's restore instructions.

### Restoring an earlier state

If you restore to a point in time before recent commits:

1. **Rotate the source identity** while every application process is stopped:
   ```sql
   UPDATE urdr_meta SET value = gen_random_uuid()::text WHERE key = 'source_id';
   ```
   This invalidates previously issued tokens/cursors without creating gaps in the
   contiguous log. Do not advance shard sequences artificially.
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
2. Check `urdr status` (or the console): every background view,
   projection, and reactor catches up across all shards.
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

Single-stream appends without a command outcome, unique claims, or an inline
callback combine event writes and independent single-row view upserts or deletes
in one SQL statement. That statement travels in one pgx batch that names
SERIALIZABLE and has neither BEGIN nor COMMIT: PostgreSQL runs the statements
of such a batch as one transaction, commits it after the last, and rolls it
back itself when one fails. View mutations are conditional on a successful
append, and no success or notification is returned before the commit result
has been read. A failed batch is drained before its connection returns to the
pool, and needs no ROLLBACK; neither does a successful one.
Two transactions that move one shard's sequence at once cannot both commit
under SERIALIZABLE: PostgreSQL refuses the second (`could not serialize
access due to concurrent update`) and it is sent again. The appends of a
process that write events to one shard therefore take turns in the
process. Appends of different processes to one shard are still refused
that way and sent again, which is what the server log shows of them. An
append that writes no event takes no turn, and neither does one whose
inline callback reads or fails and so runs in the append's transaction: the
callback may send appends of its own.
Repeated mutations of one view table and multi-row upserts use the ordered
transaction path. A new prepared statement can require additional protocol
synchronization; one batch is not a promise of one network round trip for an
entire command, which may also load state or check an outcome.
Every other append (a command id, unique claims, an inline callback, or two
streams) sends its command-id claim, stream validation, shard sequences, stream
rows, events, unique claims, precomputed view writes and outcome as one pgx
batch, which is its own transaction like the one above: the append is one
round trip, and a refused one (a stale version, a command id that is taken)
costs no ROLLBACK. A command has an inline callback
when an inline SQL projection or inline `View` handles events of its stream
type (or it runs with `ExecuteWith`), not merely because the application
registers one for another stream type. The callback runs before the append
is sent, and what it executes through `tx.Exec` travels in the same batch,
after a statement that fails in a refused append: still one round trip,
however many statements the callback executes, and nothing of a refused
append's callback is executed. The callback is given the events as they
will be stored, with the time they are recorded at, which is why that time
is the appending process's clock and not PostgreSQL's; processes whose
clocks differ can record a stream's later event with an earlier time. Beside
it PostgreSQL keeps its own clock at the append (`urdr_events.stored_at`),
which orders what must not depend on the processes' clocks: a timer's changes
by events of different shards. The events have no keys yet. A handler that asks for one (`Envelope.Key`) is
called again in the append's transaction, once the events are stored, and
its stream type's commands call their handlers only there from then on:
BEGIN SERIALIZABLE travels with the append, and what the callback executes
with COMMIT, two round trips. A read through `tx`, or `postgres.Tx(tx)`,
sends the append at that moment, with BEGIN SERIALIZABLE, and the callback
goes on in its transaction, each read a round trip of its own, COMMIT
another; the callback of an append that turns out refused there runs on in
a transaction that rolls back. A command sent again whose batch carries a
callback's statements is refused by a statement that fails, which
PostgreSQL's log records (`urdr: a refused command rolls back`); it is not
a fault. A callback may therefore run more than once
for a command, and for a command that is refused: it must act only through
`tx`. A statement that fails is reported when it is sent, after the
callback returned, and fails the command, with
`AlreadyExists` for a unique violation. The callback's `postgres.Tx(tx)` is
a `pgx.Tx` over that open transaction; once a callback has taken it, each
statement is a round trip, also those it executes through `tx` afterwards.
The statements of `ExecuteWith`'s function are sent as it executes them, so
that a failure of one is the function's and is returned as it is. A command on two streams
is such a batch too: the statements of its second stream do nothing unless
the first stream was accepted, its stream rows are written in the order of
the streams' types and ids, and its sequences are assigned in the order of
the shards. The statements
are sent before the first answer arrives: a refused command id, a deleted
stream or a stale version is reported from its own statement's result. The
statement that claims a command's id also answers the outcome recorded
under a taken one. A batch commits when
its last statement is done, so the statement that checks the command's last
stream fails for a refused command; PostgreSQL skips the statements after
it and rolls the batch back, and the server log then has one `invalid input syntax for type
integer: "urdr: a refused command rolls back (false)"` error, `(true)` for
a deleted stream, for each
stale or deleted-stream command on that path, beside the
serialization failures it already logs. A command whose id was taken wrote
nothing, so its batch commits and nothing is logged for it; a command that took a stream another
process wrote for a new one is such a stale command. The claim and the validation statement
record their verdict in transaction-local settings (`urdr.claim`,
`urdr.append`), and the statements that assign the sequence, write the events,
change unique claims and write views do nothing unless the command may write.
A refused command
therefore does not queue behind the writers of its shard counter, its view
rows or the unique values it names before it is refused; without the gate,
commands racing on one stream waited for locks they would only roll back.
The validation statement of a command with events is the write of the
stream's row: an upsert through the primary key that moves the row from the
expected version to the new one, and so locks the row. It reads no row of
`urdr_streams`. PostgreSQL scans a table of few streams from end to end once
it has statistics, and under SERIALIZABLE such a read locks the whole table,
so that appends to different streams failed each other with SQLSTATE 40001;
with few streams and many writers a command could use up its twenty attempts.
The verdict travels in a setting for the same reason. The event statement's
text does not depend on the number of events, so it is prepared once per
connection. A command that decides no event still records its outcome in that
batch.
A reaction's step and a rejected command's outcome are each recorded by
one statement in its own implicit transaction; the primary key decides
between two writers.
Every path writes the stream rows of a command with events that way, before
it assigns sequences; a command on two streams writes them in stream type/id
order. Zero-event commands read the version and do not create stream rows,
and refused commands roll back their stream rows with the rest of the
transaction. A command without an id, uniques or an inline callback is one
statement, a batch of its own; when it expects events of a stream
that has no row, the statement fails so that nothing commits, and the server
log has an `invalid input syntax for type integer: "urdr: the expected stream
has no events (true)"` error. The engine does not send such a command: it
expects the version it loaded, or no events of a stream it takes for new.


Background projections claim their checkpoints and read the event range in
one statement, with a predicate on both shard and sequence. The claim uses
the primary key to avoid a table-wide SERIALIZABLE predicate lock when a
small checkpoint table favors a sequential scan. Missing checkpoints start
at zero. PostgreSQL 19's `ON CONFLICT DO SELECT FOR UPDATE` locks existing
rows until commit without rewriting them. Groups claim rows in shard order.
Only shards that advance need an update. An empty batch or a failed apply
rolls back the claims.
Multi-shard batches use one range-read statement and one checkpoint/failure-cleanup
statement, independent of the number of included shards. They commit checkpoints
and failure cleanup together with view changes. Both
paths retain SERIALIZABLE isolation and retry complete transactions on SQLSTATE
40001 or 40P01. Shard counters use primary-key upserts: a counter increment must
not acquire a table-wide predicate lock if PostgreSQL favors a sequential scan after
`ANALYZE`. Logical shards still share the primary's CPU, storage, and WAL;
additional application processes are not additional database write capacity.

Every transaction of the store sets `enable_seqscan` to `off` for itself, in
the round trip of its first statements. PostgreSQL scans a table of few rows from
end to end even to change one row by key, and under SERIALIZABLE such a scan
locks all of the table, so that transactions changing different rows fail
each other with SQLSTATE 40001: urdr's own small tables (the cleanup of
`urdr_steps`), and those an application writes in an inline callback or a
projection (`UPDATE carts ... WHERE cart_id = $1`). With the setting
PostgreSQL uses an index where one serves; a statement that no index serves
still scans, and still locks the table. A scan of an index locks the page of
the index it reads, not the row: transactions that change different rows of
a small table still fail each other when one of them adds an entry to that
page, which an update does when it changes an indexed column or finds no
room for the new version of the row on the row's page. A lower `fillfactor`
on such a table leaves room for more versions and so delays this; the
transactions that still fail are run again. The setting does not reach
statements outside the store's transactions, such as queries on the pool.

A background projection's round sends BEGIN SERIALIZABLE with its read (the
projection's version when it has one, and the event range) as one batch; what
the projection gives `Exec`, the checkpoint statement and COMMIT follow as
another. A statement of the projection that PostgreSQL refuses fails that
batch; the round is then run once more with each statement sent as it is
executed, which names the event the statement belongs to, so the server
log has the failed statement twice. A read through the round's `tx` sends
the statements before it first. A round that finds nothing is the first batch and a ROLLBACK.

A rebuild is one transaction that reads the events of a shard 200 at a
time, and only the shards that hold events. What the handlers execute for
those events is sent in the batch of the next read, or with COMMIT for
the last of them, and what the handler of a retried event executes in one
batch before COMMIT. The transaction's BEGIN is sent with the read of the
projection's version. A statement PostgreSQL refuses rolls the transaction
back, and the rebuild or retry is run once more from its start with each
statement sent as it is executed: the error names the event, and the
handlers before it ran twice. A round, rebuild or retry is run once more
for a statement PostgreSQL refused or the driver could not send, as one
with an argument that is not of its column's type; not when its context
ended, and not for a serialization failure, which is retried as before. What a reset or a schema executes without
arguments is sent as one query, and its other statements as a batch.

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

A background projection or view finds the shards it is behind on the same
way. It reads its positions when it takes its shards, when the store has
seen no heads, after a reset or rebuild, a forgotten failure or a skipped
event, and while the process is not listening; otherwise a batch that took
every event of its shards leaves them caught up at the heads known before
it.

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

Stopped projection groups withdraw from local eligibility so healthy processes
can take over. Membership or heartbeat failure falls back to lease arbitration,
not unavailable application requests. Inconsistent membership snapshots may
cause overlapping attempts, so leases and serializable checkpoint transactions
remain mandatory. More apps than configured groups do not increase background
parallelism. Membership is scoped to each follower and group count.

Queued projection groups owned by one process share bounded transactions. This
reduces local serialization conflicts without reducing the distributed group
budget. Work arriving during a transaction joins the next batch; an idle group
starts immediately. Cancellation of any participating lease cancels the shared transaction;
uncommitted work rolls back. Failed batches fall back to per-shard isolation, preserving the
original failing event and rolling back every participating checkpoint. Reactors
retain independent execution because their handlers may perform external I/O.

Round spans end after commit or rollback, including transaction completion time.
Projection round attributes `urdr.tx.attempt` (one-based) and
`urdr.tx.elapsed_ms` include the transaction's earlier attempts and retry waits.
A short successful span with a large cumulative duration indicates retry cost;
inspect failed attempts before increasing worker counts.
A command span has `urdr.turn.wait_ms` when the command waited for another
command of the same process on its stream; a large value means the stream
receives more commands than it can take one after another, which more
processes or connections do not change.
Client batch spans are not server-side SQL operator timings. Use traces and PostgreSQL query plans to distinguish waiting, transaction cost,
and contention. Existing admin,
resume/retry/rebuild and typed-view APIs continue to use the same checkpoints.

A raw SQL background projection that observes a newer recorded schema, or a
different digest at the same version, retires its local follower and withdraws
membership. This prevents an obsolete deployment from reserving groups it can
no longer process. Other followers and request serving in that app keep running.
Deploy a compatible version to resume that follower in the process.


## Independent cells and external read models

Each cell has its own database, event log, local admin API/console, and recovery
boundary. There is no combined cross-cell admin console in this release. Reactor
failures, pauses, retries, and step results expose remote work through existing
operational APIs and telemetry. Inspect the destination as well as the source.
There is no separate remote-delivery queue dashboard yet.

Remote delivery is at least once. Keep destination command outcomes for the entire
supported outage/replay period (`WithCommandIDRetention` must reflect this).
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
independent workers. Per-destination queues, circuit breakers, and migration fencing
are not implemented. Do not assume complete failure isolation inside one reactor.
External read-model updates must be idempotent and commit their consumed position
with their data where supported. They cannot use the event DB's transaction for
atomic cross-DB updates. Monitor replication lag before serving freshness-sensitive
queries; a local view's `Await` does not wait for an external projection.

### Rebuilding an application-owned read model

For an offline rebuild, stop all writers to that read model and the
corresponding reactor on every process. Keep the source event log and
reactor checkpoints. Prepare an empty destination, including empty deduplication
state, and run `stream.Replay(ctx, apply)` for the registered stream type.
The application owns the destination schema and credentials. A crash can
leave a partial result. Restart replay with the same idempotent handler.
Keep reads off the partial result. Switch to the rebuilt destination,
resume the reactor and verify catch-up before serving fresh reads.

Live processing may repeat events in the replay range. Keep receipts with
the data they describe. Restoring the destination to an earlier point than
the reactor checkpoint requires replay even when the reactor shows no lag.
A new reactor name starts from history by default and can also build a
separate destination while the old one serves reads. Never replay unrelated
side effects such as charging a customer.

### Batch query and forwarding boundaries

`GetMany` performs one row-fetch query rather than one per key. Active-version
resolution adds a fixed query. Large responses still consume memory in the
application: bound externally supplied key lists in proto. `After` retains its
usual validation, cancellation and timeout behavior, including for an empty
key list. A batch can finish against the previously active version during a
blue-green flip, but does not mix rows from different versions.

`Forward` makes a remote error's code, message and details public by explicit
application choice. It preserves local causes for diagnostics but forwards no
HTTP metadata and performs no automatic retry. A failed forwarded command can
have an unknown outcome; retry only with its original command ID. Durable
background delivery still requires `RemoteCommand.Send`.
