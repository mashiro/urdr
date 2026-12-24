# urdr — Failures and recovery

What a process stopping, a database or service outage, or a restore from a
backup leaves behind, what urdr does about it, and what the application
and its operators do. [SPEC.md](SPEC.md) says what urdr guarantees and
[API.md](API.md) how an application uses it; this document follows those
guarantees through failures on a Cell.

For FoundationDB-specific audit and recovery procedures, follow the
[ownership, audit and recovery guide](FOUNDATIONDB.md).
Reopen with the same domain, source and shard count.
An incompatible layout fails to open. There is no online repartitioning.

With [urdr.Run](API.md#10-the-application--testing), send SIGTERM or
interrupt to stop serving. It closes the App and Cell before
flushing optional telemetry with a ten-second timeout. Startup and cleanup
errors go to stderr and produce exit status 1. A failed check or restore
does not undo a migration or a domain binding.

When [opening storage directly](API.md#opening-storage-directly), close
the App before the Cell. `App.Close` stops the App's `Run` and `Serve`
calls and waits for them to return. Closing a PostgreSQL Cell waits for
connections to return to its pool. Closing a FoundationDB Cell cancels
queue watches. The binding keeps one handle per cluster file for the
process. Canceling startup cannot interrupt a synchronous bind or undo it.
Set `WithOutcomeRetention` in the store options of either database
(`postgres` or `foundationdb`). Keep outcomes beyond the longest possible
redelivery.
A failed audit blocks delivery even when command writes continue.

For [speculative calls](API.md#speculative-execution), retry a lost reply
with the same ID and payload. The decision can run again before the saved
outcome is discovered. Never perform external writes from that decision.

## 1. A process stopping

A process can stop at any point: killed, out of memory, or the machine
losing power. A command's events, outcome, snapshot and unique changes
commit together in a Cell. Handling an event, saving a step, changing a
timer and acknowledging the grant can each finish at different times.

For a two-stream command on a Cell, retry with the same ordered stream
IDs, command ID and payload. The first stream owns the outcome. Reversing
the streams can run a new command. Wait for the entire returned token
before answering a query that depends on both deliveries.

A Cell rejects more than 256 unique changes in one command with
`ResourceExhausted`. A stream can hold any number of values. Split
independent changes across commands. A bulk release counts once.
A collision with another stream returns `AlreadyExists`. In either case
neither stream advances and the command ID remains available.

| Where the process stopped | What the Cell holds | What happens next |
| --- | --- | --- |
| A command before commit | No events, unique claims or outcome | Retry with the same command ID |
| A command after commit | Events, unique claims and outcome | Retry with the same ID to get the saved outcome |
| An observer after writing but before acknowledgement | Progress may lag the destination | Deduplicate each redelivered position |
| A reaction before Ack | Sent commands, saved steps and any timer changes already committed | The grant can be redelivered after expiry. Saved outcomes and step results can be reused |
| A step after its external effect but before saving its result | No step result | Run again with a stable effect key and a destination receipt |
| After Ack and before cleanup | A committed checkpoint and possibly obsolete steps | The worker proceeds from the checkpoint and checks for leftover steps on restart |
| A timer command after commit and before clearing the claim | A saved outcome and a claimed timer | After a minute the timer can run again under its original command ID |
| Storage setup or registration | The last committed configuration and subscriber positions | Repeat migration and registration before serving |
| After Pull or renewal, before the response reaches a worker | A grant that may have no worker | Another worker can take it after expiry |
| After an append and before any Pull | The log and updated shard count | Subscribers find the events on their next Pull |
| A subscriber, after handling an event and before saving its `cursor` | The subscriber's own store decides | It resubscribes from its saved `cursor` and handles the event again |

A timer already running when its timer is moved or cancelled may finish.
Its completion checks the claimed version, protecting a replacement timer.

`tests/crash_test.go` keeps the Cell in the parent and kills a child App
connected over HTTP with SIGKILL during commands, reactions and timers.
`mise run crash` repeats the experiment at random points under load on
PostgreSQL and verifies the resulting history.

### The client's side

A client that sends a command with an id (`WithCommandID`) and receives no
response or a transient error retries with the same id until it receives a
decision. Command ids are shared across clients (use UUIDs). Commands
without an id are not deduplicated.

PostgreSQL reserves a command ID with a primary-key upsert inside the same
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
`after` token it waits until the observer handled the command or the request
ends. The example restores its private index from history before serving.

## 2. Outages and decisions

urdr distinguishes a domain decision from a failure to decide. A decision
is recorded under the command's id and returned on every retry; a failure
is not recorded.

| What happened | The client gets | Recorded under the id |
| --- | --- | --- |
| Handler returned a decision code such as `InvalidArgument` | Its structured rejection | Yes |
| The stream is not as the command requires (`WithExistingStream`, `WithNewStream`) | `NotFound` or `AlreadyExists` | Yes |
| A loader failed before deciding | Its error | No |
| `urdr.Unique` claim collision | `AlreadyExists` | No |
| A stream of the command was deleted | `FailedPrecondition` | No |
| Handler returned a non-Connect error, or `Unavailable`, `Internal`, `Unknown`, `Aborted`, `Canceled`, `DeadlineExceeded` | `Internal` or that code | No |
| `Load` returned a non-Connect error | `Unavailable` | No |
| PostgreSQL serialization conflict (`40001`) | Transparently retried by `store/postgres`; `Aborted` if retries exhaust | No |
| PostgreSQL unreachable, connection cut, or timeout | `Unavailable` (or `Canceled` / `DeadlineExceeded`) | No |
| Command lost optimistic version race too many times | `Aborted` | No |
| Stream is not at `WithExpectedVersion` | `Aborted` (for reaction/timer commands: `FailedPrecondition`, recorded) | No (Yes for reaction/timer) |
| Authorization check (`WithAuthorization`) denied or failed | Its error | No (denial recorded for reaction/timer) |

### Cell reactions and recovery

Upgrade all HTTP Cell servers before deploying new workers. A client
that cannot confirm support for parked streams refuses to connect with
`FailedPrecondition`. If an older server receives the Ack of a prefix or a
failure after a rolling change, it cannot advance the checkpoint. Expect
redelivery after the grant expires.

A pause before first startup survives migration. Existing checkpoints
from earlier versions are preserved, including zero. A zero checkpoint
alone cannot distinguish a pause before first startup from a subscriber
that started at the beginning and has yet to acknowledge an event.

A worker that approaches the renewal deadline acknowledges the completed
prefix. Await can then finish for those events while the next event is still
pending. A crash before Ack leaves the whole grant eligible for redelivery after
expiry. Deduplicate external effects by position. A completed step can
be reused on redelivery, but a crash between the effect and saving the
step can repeat it. A crash after Ack can leave unused step records.
When a reactor with individual handlers starts, it scans its steps in
the background, one shard at a time. It removes a step only after
confirming that the checkpoint passed the event. A retired reactor or an interrupted scan can leave records
until the reactor runs again or the stream is deleted.

Timers and their due indexes share a shard chosen by the timer name.
Every new name costs a persistent record. Canceling or firing removes
the payload and due index and keeps the last position and timestamp so
an older delivery cannot recreate the timer. The log orders changes on
one shard. Across shards the recorded time decides, subject to clock skew.
The scheduler checks each shard. FoundationDB workers watch idle queues
and use a three-second lease to limit concurrent scans of a busy shard.
A failed Cell prevents progress on all shards. Adding storage does not
split one busy timer across machines.

`urdr.scheduled.overdue` counts ready entries on the last page each
scheduler read per shard, up to 100 per shard. It can include a timer
being dispatched. A retry waiting for its next attempt is excluded.
Use `App.Status` for a storage count across all shards including retries
past their original due time.

A PostgreSQL Cell refuses a database containing legacy steps, timers,
scheduled commands, failures, skips or operator requests. Keep such a
database with its original application. There is no automatic conversion.

A grant and the worker state used for its first delivery share a commit.
An operator change committed first is visible in that grant. A worker
that already holds a grant can finish its current attempt. Retries read
the current state again.

### An event that keeps failing

A failed event parks its stream. Later events of that stream wait in order,
and the reactor goes on with the others. `Parked` in the status counts the
parked streams, and `Behind` and `Lag` include their unread events. The gauge
`urdr.parked` reports the same count per reactor. `urdr parked <name>` and
the page of the reactor in the console list each stream with the failed
event, its error and the next retry.

- If an outage or a bug is the cause, repair it. The retries then succeed and
  the streams catch up. The longest wait is `WithMaxBackoff`. To retry at
  once, pause and resume the reactor. Raising its handler version does too.
  A stream that shows no next retry has used up `WithMaxRetries` and needs
  one of these.
- If the event can never succeed, skip it with
  `urdr skip <name> --event <position>`. The stream goes on after it, and the
  reactor never handles the event again. `urdr requests <name>` lists the
  skip with who did it and the last error, as it does for
  `WithGiveUpAfter`.
- An event that a handler gives up on with `urdr.Skip` does not fail, so
  it is not listed. The log has its position and error. The counter
  `urdr.events.skipped` includes it. Alert on that counter if no event may be
  left out.
- If a skipped event was needed after all, make up for it with something new.
  Run a command that does what the reaction would have done. To repair a read
  model, [replay the stream type](API.md#application-owned-read-models)
  into it, or start a reactor with a new name from the beginning.
- A parked stream has unread events, so deleting it needs
  [`WithIgnoredSubscribers`](#deleting-a-stream-through-a-cell) with the name
  of the reactor. The deletion also removes the failure.

When as many streams of a shard are parked as `WithMaxParked` allows (16 by
default), the shard waits at the next failing event of another stream. The
other shards go on. An outage of something every event needs soon reaches
that bound, and keeps the handler from being called for every stream. A lower
bound stops earlier. A higher one lets more streams fail at a time. Every
grant on the shard reads its parked streams, so a high bound with many
parked streams makes delivery on that shard slower.

### A paused reactor

A Cell stores the pause flag with each shard grant. A pause or resume
also records the actor and advances one generation marker on shard zero.
This makes every existing failure due without rewriting any failure payload.
The give-up interval starts again at the first failure after resume. The pause and the
decision to grant work serialize on the same row or key. Workers may
finish an outstanding batch and acknowledge it. After a crash, an
unacknowledged batch can be redelivered once its lease expires and
delivery resumes. Deduplicate by event position. Starting the subscriber
again leaves its checkpoint and pause flag intact.

During a FoundationDB audit halt, operators can inspect events, stream
heads and activity. External event delivery still requires a successful
audit. Restrict the storage service to trusted callers with permission
to inspect the entire log.

### Operating fixed groups

Upgrade every HTTP Cell server and process with direct database access
before registering Views or Actions. Older workers may ignore contract
checks. Use a fresh FoundationDB domain and source for layout 24. On
PostgreSQL, start with a new database. Existing reactor names cannot be
reused for fixed groups.

Run `App.Migrate` to check the deployment. Each group registers atomically.
If one fails, earlier registrations remain. A different contract or a
processing ID owned by another group returns `FailedPrecondition`.
The first start wins even if two different deployments race.

The error names the first differences between the registered contract and
that of the process: the group kind, revision, order, batch mode, and by
handler the stream type, event union, cases and processing ID. It contains
names from the application's code and no event data. Restore the matching
registration or use a new name.

`App.Run` logs the error, leaves that group out and runs the others. It does
the same for a Reactor that uses the name of a View or Action, for a registration the
Cell finds invalid or damaged, and for a Reactor that has not started and
copies its position from a group that was left out. The group's `Err`
returns the reason and `urdr.stopped` is 1 in that process. Restart the
process after the repair. Failures that can pass, such as an unreachable
Cell or a source that has not started, are retried and hold back the workers
of that `Run`. While it waits for a source, it still gives its other
reactors and groups their place in the log, so that processes which copy
from each other all start, in any order. It raises no handler version until
every position it copies is there. It starts only what `Only` and `Except`
select.

If the error says that the Cell server does not support Views and Actions or
does not know the contract, upgrade the server.

Changing a handler version through the admin service and skipping a
failure are disabled for fixed groups. Repair the cause and resume the
group. A pause does not cancel external writes already in flight. If a
destination committed before a timeout, reconcile the original key.
Starting over with a new processing ID creates new effects. Keep the
destination's deduplication records for as long as retries are possible.

#### Adding an event case

The first process of the new release adds the case to the
[emission contract](API.md#emission-contract). Processes of the old release go
on storing the other cases. If a View or Action of the new release requires
processing for the case, it can be stored only after
[an operation](#changing-the-emission-contract).

A View registered with `Observe` or `ObserveBatch` takes every case of its
event union. A release with one more case therefore needs a new View name:

1. In the release that adds the case, register the View under a new name
   with a new destination, for example `totals-2`. Keep the default start,
   so that it reads the whole log. Keep the old destination for the
   processes of the old release.
2. Deploy it. Old processes go on with the old View. They pass an event of
   the new case to its handler with no case set.
3. Wait until `App.Status` shows the new View caught up, then switch reads
   to its destination.
4. Stop the old release before you delete the old destination. The old name
   keeps its progress and holds back
   [deletions](#deleting-a-stream-through-a-cell) like any retired
   subscriber.

Views registered with `ObserveTo` and Actions name one case each and are not
affected. To react to the new case with an effect, add an Action with its
own name and processing ID. Choose `WithStart(urdr.FromNow())` unless it
should also act on stored events.

### Changing the emission contract

A release needs an operation when it changes the version of an upcaster or a
claim rule, or the required processing, of a stream type that has events.
`App.CheckEmission` returns what is missing. The operation closes events, so
plan it for a time when commands of these types may fail for a while.

1. Deploy the new release next to the old one, or run it as a job. Its
   commands on the affected stream types fail with `Unavailable`, and its
   reactors leave those events to the old release. Send traffic to the old
   release until the change is active.
2. Call `BeginEmissionChange` with a new ID and then `Complete`. The affected
   events are closed for both releases. Clients get `Unavailable` and can
   repeat the command with its ID.
3. Leave the workers of the old release running. If the upcaster changes or
   an obligation ends, `Complete` waits until each View and Action with
   required processing there has handled the events before the change. A
   paused one, a failing event or a parked stream holds it back, so repair
   that or abort. This includes a stream that was parked for an event after
   the change began, if its shard has events from before: the Cell only sees
   that the stream is parked. `urdr parked <name>` lists them. The change goes
   on when a retry has handled their events. `Complete` logs a warning with the
   failure it finds, at once and every 30 seconds.
4. When `Complete` returns, move the traffic to the new release and stop the
   old one. Commands of the old release fail with `Unavailable` and its
   reactors take no more events of a changed upcaster.

**Required processing that stores closed events.** An Action can send a
command that stores an event of the stream type that the change closes. While
it has an event to handle from before the change, the two wait for each
other: the command fails with `Unavailable`, and the change waits for the
Action. `Complete` never ends then. Its warning names the Action and the
closed events, with the error of the Action. To get out:

1. Abort the operation. Nothing is lost: the events open again under the old
   contract, and the Action repeats its command with the same ID.
2. Let the workers of the old release catch up. Hold back the traffic that
   causes this work, so that the Action has nothing left when the next
   operation begins. `App.Status` shows how far behind it is.
3. Begin another operation with a new ID.

If the traffic cannot be held back, first release an Action with the same
handlers that does not store events of this stream type while it handles
them, for example one that schedules the command for later. Then change the
upcaster in the release after it.

The time that events are closed grows with the backlog of the required
processing. If claim rules changed, it also grows with the number of stored
events of the stream types with those claims, because each is read once.
Lookups in the namespace fail for that time. Other stream types go on.

| What happens | What to do |
| --- | --- |
| The process stops, or its context ends | The events stay closed. Run the same code with the same ID. It goes on where it stopped |
| The change must not go on | `App.AbortEmissionChange` with the ID, from either release. The old contract is active again |
| `Complete` does not end, or ends with `DeadlineExceeded` or `Canceled` and names a View or an Action | That one has not handled the events before the change, or it has a parked stream, which can also be for a later event. The error has its failure, if there is one. If the failure is that events are closed, abort as described above. Otherwise repair it |
| `Complete` ends with `DeadlineExceeded` or `Canceled` and says that the Cell did not answer the last call | The context ended, or the server ended the call for a deadline of its own. The error adds the last answer and its age. What it names may be over by now. Run the same code with the same ID |
| `BeginEmissionChange` or `Complete` returns `DataLoss` naming a View or an Action | The error ends with the names of its damaged records. [Repair those](#repairing-the-records-of-a-subscriber) and no others, also a lane without events, or abort the change |
| `Complete` returns `AlreadyExists` | Two streams claim one value under the new rule. The operation is aborted. Change the data or the rule and use a new ID |
| `Complete` returns `FailedPrecondition` naming a stored event | This release does not know the event and cannot tell what it claims. The operation is aborted. Use a release that knows the case, and a new ID |
| Commands or `Migrate` return `DataLoss` naming an emission record, or another version of the contract | A record of the contract is lost or damaged. Nothing wrong is stored meanwhile. Stop the writers and restore all records and control records of one backup together with the log |
| `BeginEmissionChange` returns `FailedPrecondition` naming another operation | The Cell runs one at a time. Complete or abort that one |
| `BeginEmissionChange` returns `FailedPrecondition` for the change itself | An event union cannot change, a stored case cannot change its number or name, and required processing cannot move to another owner. A release that changes a claim rule has to register every stream type that claims in the namespace, with all of its cases. Nothing was closed |

An ID belongs to its change for good. The rebuilt claims
replace the old ones, which the Cell removes after the activation. If the
process stops before that, some unused keys remain. They have no effect.

**Going back.** After activation, going back to the old rules is another
operation with a new ID. The old release can start it only if it knows every
event case of the stream types whose upcaster or claim rules change. If the new
release has added a case to one of them, `BeginEmissionChange` of the old
release returns `FailedPrecondition` and closes nothing, also when no such event
is stored: the old release cannot tell what these events hold or how to
convert them. The new contract stays active, and the old release cannot store
events of that stream type. To go back then, build a release that has the old
rules and the new cases, and start the operation from it. When you plan a change
that you may have to take back, add event cases in a release of their own,
before or after it.

A new stream type cannot be added while an operation runs. A process that
registers one gets `Unavailable` for it until the operation ends.

### Changing the handlers of a reactor

Processes that run one reactor name must handle the same events. An older
process passes an event it has no handler for, and `Await`
shows nothing unusual. `Run` logs `another release of this reactor has
different handlers` when it finds such a process at the same handler
version. When a release changes the handlers under the same name, raise
`urdr.WithHandlerVersion`:

1. Let every process run a version of urdr that knows handler versions, in
   an earlier release. Upgrade HTTP Cell servers first. An older process
   that opens the database directly does not check the version.
2. Deploy the release with the higher number as usual. `Migrate` raises the
   version of every reactor the App registers, whatever `Only` selects.
   `urdr.Run` migrates before it serves, so events the new release writes
   reach the new handlers.
3. If the API and the reactors run as
   [separate deployments](API.md#running-reactors-in-their-own-processes),
   register the reactor with the same version in both, or deploy the
   reactors first.
   When the API raises the version first, events wait for the new workers.

During the rollout only new processes deliver. Older ones log a warning
and stay idle, so plan for the lower capacity. If the new release fails to
start after `Migrate`, the reactor's events wait and `Behind` grows.

To roll back, replace every process of the new release, then run
`urdr handler-version <reactor> <old version>`. Use 0 for a release without
the option. A process of the new release that starts afterwards raises the
version again. Events wait until the command runs. The new handlers may
already have acknowledged some events, and those are not delivered again.

A new version does not deliver events acknowledged earlier. A handler that
needs them belongs in a reactor with a new name, or can be backfilled with
`Stream.Replay`.

The warning compares how many handlers each event has, by stream type and
case. It cannot see a change inside a handler. Each process records its
handlers when it starts and every ten minutes, and compares them with
releases recorded in the last eleven minutes, so a release that stopped
just before also causes a warning. It never blocks a process or an event,
and events passed before it was logged stay passed.

### Moving a handler to its own reactor

A handler that needs its own retries or pace can leave a reactor without
missing events:

```go
notifier := urdr.NewReactor(app, "notifier", urdr.WithHandlerVersion(2)) // was 1
receipts := urdr.NewReactor(app, "receipts", urdr.WithStart(urdr.FromReactor("notifier")))
```

`Migrate` copies the position of `notifier`, then raises its version. The
handler can repeat events that `notifier` was handling at that moment, or
acknowledged between the two. Without a new version, the old release
repeats events until it stops. `r.IdempotencyKey` is the same in both
reactors. Steps, commands sent and `Delivery.EffectKey` are not, so make a
handler that relies on them idempotent before moving it.

An event that `notifier` has passed is not handled again, and neither is one
that an operator or `WithGiveUpAfter` skipped, even if `notifier` has not
passed it yet.

`Migrate` fails with `FailedPrecondition` if the named reactor has never
started and the log has events. The other reactors of the App have their
place then, and running it again goes on from there. `Migrate` and `Run`
order the copy and the version only within the reactors they start. If
`notifier` runs in another process than `receipts`, run `Migrate` with both
registered before you start the release, or `notifier` can move on first
and `receipts` misses those events. The order of events between the two
reactors is no longer kept. Merging two reactors has no such step, because
their positions differ.

`Run` raises no version until every copy is made. If another reactor it
starts waits for a source that has not started, the old release of
`notifier` keeps handling events that `receipts`, already placed, gets too.
The overlap grows with the wait. To keep it short, start the sources first
and run `App.Migrate` with both reactors registered just before the release.
Once it raises the version, `notifier` handles nothing until the new release
runs.

Upgrade HTTP Cell servers before using `FromReactor`. An older server
ignores it and starts at the beginning.

### Deleting a stream through a Cell

Run `App.Migrate` to start each App's reactors before allowing deletions.
`Stream.Delete` checks all subscribers with progress on the stream's shard,
including paused subscribers and names left by older releases. It also
checks reactors registered in the calling App even if they have never
started. Pausing or resuming another App's reactor before its first start
leaves its starting position undecided, so it does not block deletion.
An external reader with only a subscription cursor has no stored progress
to check.
During an upgrade, update all direct writers that delete streams and all
Cell servers before relying on this check. An old implementation can
still delete events after checking only the calling App's reactors.

`FailedPrecondition` lists up to five unread subscribers in name order
after exclusions and counts any others. Resume paused subscribers and
let them catch up. For a reactor, use `Await` with the token of the last
command on the stream before retrying. Even a reactor that handles other
event types must advance through its events. An outstanding delivery needs
an acknowledgement.

For a retired subscriber or an urgent erasure, decide which subscribers
may permanently miss the unread events. Pass only those names, for example
`carts.Delete(ctx, id, urdr.WithIgnoredSubscribers("old_index"))`.
Each remaining subscriber still protects its unread events. The exception
applies to that call alone. It neither advances progress nor removes the
subscriber, so repeat the choice for each affected stream.

The check compares one position per subscriber on the affected shard. A
subscriber on which the stream is parked also has unread events of it.
PostgreSQL and memory may scan entries for other shards. A busy shard
can cause deletion retries as workers advance. Normal appends and
deliveries do no extra work for this check.

The entries of skipped events stay in `urdr requests`. Command outcomes
retain their normal expiration policy.

FoundationDB hides the stream and releases claims before cleaning up
the log. If a timeout interrupts a deletion, repeat it with the same
ID to finish cleanup. A subsequent deletion on that shard also resumes
the sweep. A large backlog of uncollected steps or a long history can
extend cleanup. Deletion cannot retract events already delivered to an
application or erase copies in its read models, caches or backups.

### Cleaning up unique claims

A bulk release or stream deletion invalidates the old claims when it
commits. Lookups and new claims do not wait for cleanup. Run at least one
App with a registered `Unique` namespace to reclaim space. Multiple Apps
can do this concurrently. Each sweep removes up to 64 obsolete claims.
After a restart, the first remaining entry in the owner index is the
starting point. With no such App running, obsolete entries can remain
until a worker starts or the same values are claimed again.

On PostgreSQL, local releases wake the next worker poll. A worker on a
different process can wait up to 30 seconds between idle database checks.
On FoundationDB, an idle worker watches for a queue change. Generation
markers persist after cleanup. When upgrading, stop older processes
before enabling generation-based releases. Older readers do not check
the generation. Run `Migrate` before serving requests.

## 3. Side effects outside the database

Reactors and relays deliver events **at least once**. Use:
- **`e.IdempotencyKey(effect)`** (derived from `(run_id, stream_type,
  stream_id, version, effect)`, never from `(shard, seq)`) to make
  external API calls idempotent across retries and backup restores.
- **`urdr.Step`** to checkpoint each external side effect's result under
  `(reactor, position, step_name)` so a partial failure does not repeat
  earlier steps.

When inspecting or skipping an event, copy the complete position
from `urdr status`, `urdr parked` or `urdr requests`. A position from another source is rejected.

## 4. Backing up and restoring

An App uses one event database. Losing it stops the App. A hot stream
still serializes writes at its head. PostgreSQL shards share one host's
CPU, storage and WAL. FoundationDB can redistribute ranges to new
storage processes, but commit proxies, resolvers and logs remain shared.
Moving between stores requires an offline export and import outside urdr.

Opening a PostgreSQL Cell initializes the schema and grant tables. On an
up-to-date database, opening the Cell requires no grant table changes.
`App.Migrate` verifies the schema, shard count and source identity and
starts new subscribers.

PostgreSQL `Migrate` rejects former cluster members marked with
`partition_cell` or `partition_endpoint`. Their history can include
imported events that a standalone database cannot serve. Keep the original
databases and backups together. Do not clear those markers. Existing
standalone databases can still be opened. Migration leaves old tables intact.

### PostgreSQL stream order

Schema 16 uses the `C` collation for `urdr_streams.stream_id` so that
`ListStreams` compares prefixes and page cursors in UTF-8 byte order.
Restart any listing in progress when upgrading a database that sorted IDs
differently.

On first open, allow space for a second primary-key index while PostgreSQL
builds it concurrently. Writes can continue during the scans, with extra
I/O and temporary index maintenance. The final swap needs an exclusive
table lock. Each attempt waits up to 10 ms for the lock, then backs off
and retries. This limits the wait to acquire the lock, not how long the
swap takes. Long transactions can delay startup. Use a direct connection
or session pooling for the upgrade because a session advisory lock
serializes the builds. If interrupted, reopen the database to resume.
The swap leaves one primary key and no additional index.

### What a backup holds

Back up urdr's entire PostgreSQL database as one consistent snapshot.
Back up each application index with its receipts or rebuild it from
retained history. Restoring only a destination can leave the live checkpoint
ahead of its data.

| Table | What it keeps |
| --- | --- |
| `urdr_meta` | Database configuration including source ID, epoch, the key that signs command tokens, shard count and schema version |
| `urdr_shards` | Per-shard latest `seq` (`0..N-1`) |
| `urdr_streams` | Per-stream latest version and update time |
| `urdr_events` | All events, indexed by `(shard, stream_type, stream_id, version)` and `(shard, seq)` |
| `urdr_commands` | Command deduplication outcomes and immutable request hashes |
| `urdr_grants` | Subscriber checkpoints, control generations, failure flags, counts of parked streams, retry times and active grants |
| `urdr_cell_state` | Versioned steps, timers and due indexes, failures, parked streams, requests and registry |
| `urdr_unique` | Cross-stream claims and the generation of each claim |
| `urdr_unique_generation` | Current generations, stream-wide invalidations and pending cleanup |
| `urdr_emission` | Per-shard epoch and version of the [emission contract](API.md#emission-contract) |
| `urdr_emission_records` | The versions of the contract and its operations |
| `urdr_deleted`, `urdr_snapshots` | Deleted stream tombstones and snapshots |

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
   contiguous log. Do not advance shard sequences artificially.
   Rotate the epoch as well, also when you keep the source identity:
   ```sql
   UPDATE urdr_meta SET value = gen_random_uuid()::text WHERE key = 'epoch';
   ```
   The next process that opens the database moves the control records of the
   emission contract to the new epoch. The Cell then refuses decisions and
   every step of a contract change from a process that opened the database
   under the former one, and command tokens issued before.
2. **Restart all application processes** and Cell servers to clear cached
   source IDs and state. An App that reaches the database through an HTTP
   Cell server notices the new epoch with its next write or pull and drops
   the state it kept. Until then do not trust its reads. They can return the
   state before the restore, and also a state that no epoch ever had: the
   events that it kept from before, followed by the later ones of the restored
   log. A caller has to read again whatever it read before the restore,
   also a version, before it sends another command because of it.

   Every command that is under way in such an App fails with `Aborted`, and so
   does the first one after the restore if the App has not noticed it. It
   stores nothing in the restored database. If an attempt before the restore
   lost its answer, the command may have succeeded there and be missing in the
   backup. The App does not repeat it, because only its caller can tell whether
   it is still right.
   When the caller repeats it with the same command ID, it gets the saved
   outcome if the backup has one. Otherwise the command is carried out.

   A process that still has a **direct connection** from before the restore
   must not run. It goes on as before until another process has opened the
   restored database. After that its commands, pulls and changes of the
   emission contract fail with `Unavailable` until you restart it. PostgreSQL
   checks nothing else, so the process can still write timers and steps,
   acknowledge events, delete streams, and start or pause subscribers. Neither
   database checks its reads, which can mix both histories.

   What a handler or a schedule of the former epoch does through an App that
   knows the new one also fails with `Aborted`, if the App can tell where it
   comes from: commands, timers, steps, `ScheduleAt` and `Unschedule`. The App
   knows it through the context of the handler, and for `Send`, `SendAccepted`,
   `SendDelivery`, `Schedule` and `Step` also through the event that is passed
   to them.

   A handler can also pass its context or event to another App of the process
   that is connected to the same Cell:

   | The other App was opened | What it does with the work of a former event |
   | --- | --- |
   | Before the restore, through an HTTP Cell server | Refuses it, also if the restore changed the source identity |
   | After a restore that kept the source identity | Refuses it |
   | After a restore that changed the source identity | **Carries it out.** The work names a source that this App does not know, like work from another database |

   No App can know it in these cases:
   - A handler calls `Execute` or `ScheduleAt` with a context that does not
     come from its own.
   - A handler hands its input to another process, or to a goroutine with
     another context.
   - A caller read the input before the restore, also through `Replay`.

   An App that was opened after the restore, or has noticed it, carries out
   such work in the restored database. Pass the context on, and stop all
   processes before the restore. Then no handler of the former epoch is left,
   and only callers outside can still have input from before.
3. **Subscribers** must deliberately reset to an appropriate checkpoint in the
   new source namespace and tolerate replay. Old-source positions are rejected.
4. **External effects remain done.** Preserve recorded event `run_id`s and remote
   effect identities. Reconcile effects from commits lost in the restore before
   resuming business processing; rotating source identity does not undo a charge.

### Checking a restored database

1. Start the application; `Migrate` verifies `shard_count` and schema.
2. Check reactor lag in the console or with `urdr status`.
3. Verify that no checkpoint exceeds its shard's latest sequence.
   ```sql
   -- A checkpoint must not exceed its shard's latest sequence.
   SELECT g.name, g.shard FROM urdr_grants g
   JOIN urdr_shards s ON s.shard = g.shard
   WHERE g.checkpoint > s.seq;
   ```
4. Resend a command id known to be in the backup and verify it replays its
   recorded outcome without appending a new event.

## PostgreSQL transaction performance

Each append uses an outcome key, including a short-lived key when the
caller supplies none. All shards share database CPU, storage and WAL.

The append transaction sets `enable_seqscan` to `off` for itself, in
the round trip of its first statements. PostgreSQL scans a table of few rows from
end to end even to change one row by key, and under SERIALIZABLE such a scan
locks all of the table, so that transactions changing different rows fail
each other with SQLSTATE 40001. With the setting
PostgreSQL uses an index where one serves; a statement that no index serves
still scans, and still locks the table. A scan of an index locks the page of
the index it reads, not the row: transactions that change different rows of
a small table still fail each other when one of them adds an entry to that
page, which an update does when it changes an indexed column or finds no
room for the new version of the row on the row's page. A lower `fillfactor`
on such a table leaves room for more versions and so delays this; the
transactions that still fail are run again. The setting does not reach
statements outside the store's transactions, such as queries on the pool.

### Worker grants and local scale-out

A Pull selects an available shard for a subscriber, locking a candidate
grant row with `FOR UPDATE SKIP LOCKED`. Other workers can take other
shards. The grant and its previous checkpoint stay in `urdr_grants`.
Ack checks the grant ID and expiry and moves the checkpoint to the end
of the delivered page. Each grant advances independently. A failed Ack
can cause the whole page to be delivered again.

Each App runs one loop per subscriber by default. Increase `WithWorkers`
only when handlers can run concurrently. Measure backlog by subscriber,
connection pool wait, database CPU, WAL and acknowledgement latency.
A busy shard is limited by its handler and commit rate. More loops cannot
divide that shard between simultaneous grants.

State writes compare versions in `urdr_cell_state`. A timer change and
its due index commit together on the shard selected by timer ID. A step
saves the first result for its position and name. These writes happen
before acknowledgement. The scheduler and registry also use this pool.

The load server accepts `REPORT_WRITERS` to configure its application pool.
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

A stalled destination parks the streams that need it, and stalls a shard of the
reactor once `WithMaxParked` of its streams are parked. Unrelated cells have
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
   lag, `urdr.events.skipped` and totals before switching readers. Keep the old
   data for rollback. Migration does not drop legacy tables or copy rows.

### Serving a cell

[Mount `cluster.Handler(cell)`](API.md#independent-storage-service) after
`cell.Migrate(ctx)`. Keep the shard count and durable identity fixed.
To add a stream type, deploy the App with another `urdr.NewStream`
registration. The storage service can stay running. Serve only
trusted clients. Bind to loopback or use an authenticating TLS proxy on a
shared network. Stop the server before closing storage.

PostgreSQL uses one event database. Back up `urdr_grants` together with
the log, command outcomes, and metadata. The database clock controls
leases. An unacknowledged page becomes eligible for delivery after ten
seconds without renewal. A grant can be renewed for up to five minutes.
A replacement worker uses the same subscriber name to resume.

Stop any legacy writers before binding a database. PostgreSQL rejects
former cluster members, legacy durable command outcomes and incompatible
reactor state. Old command IDs were database-wide. Reinterpreting them
as per-stream IDs could replay a command as a new write. No conversion
tool is provided. A compatible standalone log retains its events and
subscriber checkpoints.

### Rebuilding an application-owned read model

For an offline rebuild, stop all writers to that read model and the
corresponding reactor on every process. Keep the source event log and
reactor checkpoints. Prepare an empty destination, including empty deduplication
state, and run `stream.Replay(ctx, apply)` for the registered stream type.
Migrate a cell before exposing it with `cluster.Handler`. HTTP clients
read its configuration on connection. An HTTP `Migrate` verifies the same
configuration and probes readiness. It cannot create or alter a schema.
Reconnect after changing the endpoint to a different cell.

On every App, `Replay` and
`ReplayBatch` capture the initial shard heads from the storage endpoint.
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

Limit key counts in proto and enforce authorization in the application.
For a shared index, apply receipts and changes in one transaction.


`Forward` makes a remote error's code, message and details public by explicit
application choice. It preserves local causes for diagnostics but forwards no
HTTP metadata and performs no automatic retry. A failed forwarded command can
have an unknown outcome; retry only with its original command ID. Durable
background delivery still requires `RemoteCommand.Send`.

## FoundationDB audit and recovery

To exercise recovery locally, run `mise run test:cells foundationdb`.
It creates two disposable clusters and a PostgreSQL instance in Docker.
It leaves existing databases alone.

The FoundationDB adapter stores cell data under the tuple prefix
`(domain, ...)` and audit metadata under `("audit", domain, source)` and
`("audit_cut", domain, source, shard)`.

### Inspecting a live domain

On a local Cell, [`foundationdb.Inspector`](FOUNDATIONDB.md#local-diagnostics)
reports event and acknowledgement counts and samples key placement. Use
`Progress` to check whether a subscriber has caught up before sampling.
Counts and placement can change between calls.

### Periodic full audits

Delivery paths run incremental audits from each shard's `audit_cut` watermark.
To verify historical records below the current watermark (for example, on a
scheduled maintenance job or after a restore), call
`foundationdb.Audit(ctx, client)` on an open client. It scans every shard from
offset 0 in parallel and verifies every log digest, directory link, stream
version, and subscriber lane.

### Repairing the records of a subscriber

A change of the emission contract depends on the lanes of a View or an
Action and on the records of its registration. It checks them like a
registration does, and returns `DataLoss` if one is damaged. The error ends
with the names of all damaged records that it has found. Clearing a healthy
lane loses its position, so repair only what the error names.

| The error names | What to do |
| --- | --- |
| `the contract of subscriber …`, damaged or missing | Restore the state entry `contract/<subscriber>` of shard zero from a backup. Never clear it |
| `the contract of subscriber …`, not the one its lanes belong to | The contract and the lanes come from different registrations. Restore the entry from a backup of this subscriber. Leave the lanes alone |
| `the state entry "generation/<subscriber>"` (FoundationDB) | Restore this entry of shard zero from a backup. It has the pause and the handler version |
| `the start record of subscriber …` (FoundationDB) | Follow [its procedure](#recovering-a-damaged-subscriber-start-record) |
| `the contract and the start record …` (FoundationDB) | They name different registrations, and no healthy lane tells which one is right. Restore both from one backup |
| `the lane of subscriber … on shard …` is damaged (FoundationDB) | Follow [the next section](#recovering-from-an-isolated-subscriber-lane-halt), for the named shards only |
| `the lane … does not fit the event counter of the shard` (FoundationDB) | Repair nothing yet. The audit in step 2 finds out which of the two is damaged, and halts the lane or the Cell |

1. Stop the workers of that subscriber. Keep a copy of its lanes on every
   shard and of the records above.
2. On FoundationDB, run `foundationdb.Audit(ctx, client)`. Repeat
   `BeginEmissionChange` or `Complete` with the same ID and read the end of
   the error again.
3. Repair in the order of the table: first the state entries, then the start
   record, then the lanes. A cleared lane relies on the others when it starts
   again.
4. Register the subscriber again with `App.Migrate`. It compares the records
   with the registration, and fails while they do not fit.
5. Repeat the call of step 2. It can name a record that it could not compare
   before. When it names none, start the workers.

Without a backup of the contract, abort the change and register the View or
the Action under a new name.

These answers are not `DataLoss`, and there is nothing to repair:

- `… has not started` or `… has not handled` means that a subscriber is not
  registered or has to go on. Run its release.
- `… is a Reactor` means that the name belongs to a Reactor, which cannot be
  required processing. Use another name.
- `… a newer urdr version` means that a newer release registered the
  subscriber. Use that release.

The check cannot find a record that was replaced by an older copy of the same
registration, or a lane that was rewritten with a matching checksum.

### Recovering from an isolated subscriber lane halt

If an audit finds an inconsistent subscriber `lane` row, it marks only that
subscriber's lane `Halted: true` so cell writes and unrelated subscribers
keep running, while `Pull`, `RenewGrant`, `Ack`, and `Passed` for that
subscriber and shard return `DataLoss`. The subscriber goes on with its
other shards. A worker that looks at every shard gets their events first, and
`DataLoss` only when it finds none. A busy subscriber can therefore run
without an error in the log. `Migrate` and `Run` succeed. `App.Status` shows
the subscriber as stopped and `urdr.stopped` is 1 in every process that
registers it and runs, so alert on those. Both return to normal once the
lane is repaired. `urdr.lag` leaves the halted shard out.

If the contract does not have the
[required processing](API.md#emission-contract) of that subscriber yet, it
cannot get it while the lane is damaged. `Migrate` succeeds and logs what is
missing, and all other commands go on. Events of a stream type that is new
with this processing fail with `Unavailable`. `BeginEmissionChange` and
`Complete` return `DataLoss` naming the subscriber. `Complete` also returns it
for a subscriber whose processing the change waits for. An operation that has
already begun keeps its events closed, so abort it or repair the lane. Repair
is needed also when the halted shard has no events: the lane has lost where it
started, and an event can arrive there at any time. Clear the lane and start
the subscriber as described below. Without events there is nothing to deliver
again.

Every lane has a checksum and says where it started, also when that is the
first event. A lane with a missing or changed field returns `DataLoss`
before the audit finds it, so a wait never succeeds on the strength of a
wrong start or a missing count of parked streams. This finds accidents and
not forgeries. It cannot detect a whole lane replaced by an older copy of
itself, a row rewritten with a matching checksum, or lost `inherited/` and
`failing/` entries, which have their own keys. Never restore a lane from an
older copy.

The halted lane counts as unread, so event deletion waits for it. It keeps
the contract and handler version as far as the row was readable, and up to
4 KiB of the damaged row in `Damaged`, base64-encoded. The contract of a
View or Action also has its own record on shard zero. A damaged lane
therefore never lets another contract, a skip or a handler version change
through. To recover:

1. Preserve the halted lane record and compare the subscriber's external
   receipts against the cell log.
2. Either start a new subscriber name to rebuild from the log (or via
   `Replay` / `ReplayBatch`), or—after reconciling receipts—clear the halted
   lane key `(domain bytes, shard, "lane", subscriber)` while that
   subscriber's workers are stopped. Then start the processes again. Leave
   the start record `(domain bytes, 0, "started", subscriber)` in place.

A cleared lane has lost its position, and the next start chooses a new one
for that shard alone. With `FromBeginning`, the default, the shard is
delivered again from its first stored event, so the destination must still
hold its receipts. With `FromNow`, the shard goes on after its newest event
and the ones in between are never delivered. Check `WithStart` before you
clear the lane. With `FromReactor`, the shard goes on where that reactor is
at the time, with the streams it has parked. The pause and handler version
stay.

The new start also decides what a [command token](API.md#command-tokens)
means for the shard. Until then `Await` waits. Afterwards it succeeds only
for events that the subscriber got since. The start discards the failures,
parked streams and skips of the former lane, so an event skipped before can
be delivered again. A skip between the two steps fails with
`FailedPrecondition`.

The new start determines which recorded steps the reactor keeps. An Ack
normally leads to step cleanup, but a crash between Ack and cleanup can
leave a step behind. If the new start delivers the event again, the reactor
reuses any surviving steps and skips their side effects. This applies to
`FromBeginning` and to events still due under `FromReactor`, including those
on inherited parked streams. Startup cleanup removes steps for events the
new start leaves out, such as earlier events with `FromNow`.

Until that start, no worker receives a cleared shard, not even one that was
left running, and a grant from before the clearing cannot be acknowledged.
The start record tells a cleared lane from a new subscriber, also when all
lanes are gone. The other shards go on. A worker that finds no work on them
asks again after the usual retry backoff of at most 120 ms, so a new event
on a healthy shard can wait that long. Meanwhile it logs, at most every ten
seconds, that the subscriber has no position or that the group is no longer
registered. `App.Status` shows the subscriber as stopped and `urdr.stopped`
is 1. An App that does not register the subscriber can delete events that
the cleared shard has not read, so do not delete streams between the two
steps.

Never clear the contract record `contract/<subscriber>` in the state of shard
zero. If it is damaged, missing or not the one that the lanes and the start
record name, every start of the subscriber and every copy from it fail with
`DataLoss`. Skips and handler version changes stay refused. `Run` leaves out
only that group. Processes that already run go on until they restart,
because a pull does not read the record. It never changes, so restore it from
any backup, or use a new subscriber name.

### Recovering a damaged subscriber start record

If registration, a pause or a change of the emission contract returns
`DataLoss` naming the start record, check
`(domain bytes, 0, "started", subscriber)`. It is unreadable, or it names
another registration than the contract and the healthy lanes. A lane audit
and `App.Status` can both look healthy meanwhile. Workers with intact lanes
may still deliver events.

Stop all workers for that subscriber. Preserve the damaged record, check
the subscriber's contract and inspect the lanes on every shard.

- If only the start record is damaged and every original lane is healthy,
  clear just the start record. Run `App.Migrate` with the same registration.
  It recreates the record without moving the existing checkpoints. Verify
  registration succeeds before restarting the workers.
- If any lane is also missing or damaged, do not clear the start record.
  Restore it from a verified backup of the same subscriber in this domain
  before following the lane recovery procedure above. Losing both the
  start record and all lanes can make a previously started Reactor look
  new and replay old events.

### Recovering from a cell-wide audit halt

If an audit finds shard log or directory corruption, it writes `"halt"` to
`("audit", domain, source)`. The same transaction sets the stop mark in the
control record `(domain bytes, shard, "emission")` of every shard. `Check()`
(`/readyz`), `CommitDecision`, and all delivery RPCs fail with `DataLoss`,
and so do changes of steps and timers. A write that has read its control
record before the halt does not commit after it. An audit that succeeds, a
change of the emission contract and a new release never clear the mark.
Clearing the audit key alone does not open the Cell. Never clear `"halt"` or
a stop mark to bypass verification. To recover:

1. Stop all writers and consumers for the halted cell.
2. Preserve a backup/snapshot of the halted database for investigation.
3. Restore the complete database from a verified consistent backup (or rebuild
   into a fresh source), and reconcile any external effects committed after
   the backup point.
4. The control records are part of the domain and come back with it. If the
   audit found one of them damaged, the halt replaced it by a stopped record
   without its version. Take every control record from the same backup,
   never a single one. If restoring an earlier snapshot into the same
   database or intentionally wiping a test/staging domain, clear both the
   domain prefix `(domain, ...)` and its external audit keys `("audit",
   domain, source)` and `("audit_cut", domain, source, *)` while traffic is
   stopped so stale `audit_cut` watermarks do not mismatch the restored log.
5. Run `foundationdb.Audit(ctx, client)` against the restored database and
   confirm it returns `nil` before re-enabling traffic.
