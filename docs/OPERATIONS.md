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
redelivery. Each outcome keeps the time that applied when it was recorded, so a
shorter retention does not forget earlier ones sooner. See
[Changing the outcome retention](#changing-the-outcome-retention).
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

A client that sends a command with an id and receives no response or a
transient error sends the same [prepared
request](API.md#sending-a-command-again) again until it receives a decision, or
looks the decision up. It saves the request before the first send if it must
survive its own restart. Command ids are shared across clients (use UUIDs).
Commands without an id are not deduplicated.

`urdr.DecisionOf` tells whether an error is the recorded rejection. For any
other error, `urdr.ReasonOf` says what to do:

| Reason | Cause | Action |
| --- | --- | --- |
| `TARGET_OVERLOADED` | More than `WithMaxQueued` commands wait for one stream in one process | Back off and send it again. If it lasts, the stream is hot: find what sends to it, or spread the work over more streams. More processes do not help |
| `TARGET_RULES_CHANGED` | A deployment changed how requests choose their streams | Route the request to a server with the old rules. Keep one until these requests are settled |
| `OUTCOME_UNKNOWN` | The request is from before a restore, which kept no outcome of it | Compare the business data with the caller's. Issue a new request only if the effect is missing |
| `OUTCOME_OF_OTHER_EPOCH` | The outcome was committed in another epoch than the request names | The same |
| `RESEND_UNDECIDED` | The time to decide the request ended less than a minute ago, or an earlier attempt may still decide it | Send the same request again later. If it lasts longer than a minute, look for a transaction on `urdr_commands` that does not end, and compare the clocks |
| `RETENTION_TOO_SHORT` | The request may be sent for longer than the server keeps outcomes. Another server may have decided it | See [Changing the outcome retention](#changing-the-outcome-retention) |
| `RESEND_EXPIRED` | The server forgets outcomes, and no server decides the request any more | The same as for `OUTCOME_UNKNOWN` |
| `REQUEST_CHANGED` | An interceptor or the RPC's handler changed the prepared request. Nothing was decided | Fix the server as in [API.md](API.md#sending-a-command-again), then send the same request again |
| `SOURCE_MISMATCH` | The request is for another application, or the server's Cell now holds another application's log | Check the endpoint of the client, then see [A Cell of another application](#a-cell-of-another-application) |
| `COMMAND_ID_REUSED` | The id belongs to another request on the stream | Fix the caller. It does not prove that the refused request never ran, because an earlier outcome can have been forgotten and the id taken by another request since |
| `STREAM_DELETED` | A stream of the command was deleted | `Lookup` returns an earlier decision |

During a rolling deployment that changes the target rules, both versions
refuse the prepared requests of the other. A new request is prepared by the
server that answers the question, and another one may get the request. The
client's retries reach the right one as long as it runs. Keep some servers of
the old version until the clients have no errors with `TARGET_RULES_CHANGED`,
or deploy such a change as a new RPC.

Clients that prepare requests need servers that name their RPCs in
`urdr.ServeCommands`. Deploy the servers first. A server without the service,
also one that you roll back to, answers `Unimplemented` and decides nothing.
The client does not fall back to the command's own RPC. While both versions
run, some attempts get `Unimplemented`. Send the same request again. If
you roll back all servers, prepared requests wait until the new version is back.
A server whose Cell is reached over HTTP needs a Cell server of the
new version too. An old Cell server refuses the commit of a prepared request
because its command id is empty. A lookup of a prepared request that finds no
outcome there is `Unavailable`, because the old server does not say whether it
has forgotten one. Deploy the Cell servers before the
application servers. Commands that were not prepared work with both.

A client from before the service sends its prepared requests to the command's
own RPC. A new server refuses them with `InvalidArgument` and decides nothing.
Deploy such clients again, and settle what they had sent by comparing the
business data. Their requests cannot be looked up by an old server.

Before relying on a final expiry answer, upgrade every process that can
decide a request, including Cell servers and direct writers. Drain older
writers first. A writer that checks only the stream head can miss a
concurrent expiry check on the outcome key.

Keep these requirements in mind for every server that serves the service:

- The clocks of all processes that use one Cell, of the Cell's servers and of a
  PostgreSQL database are within one minute of each other. Outside of it, a request can be reported as
  expired and still be decided by a process with a slow clock, or be decided
  twice when an outcome is removed too early. Alert on clock offsets
  well below one minute.
- Checks by the path in HTTP middleware or a proxy see
  `/urdr.v1.CommandService/…` for every command. Do not treat them as a check of
  the command.

### Changing the outcome retention

Changing `WithOutcomeRetention` affects prepared requests that are not settled:

| Change | What happens to a request that was prepared before |
| --- | --- |
| Shorter | It gets `RETENTION_TOO_SHORT` until its time is at most the new retention and one minute away. Then it is decided until its time is over |
| From never forgetting to a retention | It has no time, so it gets `RETENTION_TOO_SHORT` as long as the server has a retention. An outcome that was recorded is still returned |
| Longer, or never forgetting again | It is decided until its time is over, as before |

A server never keeps an outcome for longer than its retention, one minute more
at most, because a request asks for it. Settle the requests without a time
before you set a retention for the first time: let the clients send them
until they have an outcome, then change the servers. If some are left
afterwards, remove the retention again, let the clients finish, and set it
again. Outcomes that were recorded in between without a retention stay forever.

A client with a [fixed contract](API.md#sending-a-command-again) gives each new
request the retention that the contract names. After the change to a shorter one,
or from never forgetting to a retention, the server refuses all of its new
requests, and waiting does not help. So with `WithContract` and with
`WithRemoteContract`:

1. Settle the requests that were sent with the old contract. They keep it.
2. Change the retention.
3. Ask for a new contract, and configure it. A reaction also needs
   `WithRemoteRetention` once its destination forgets outcomes.

A longer retention needs no new contract, but the client only uses it with one.

While servers with different retentions run together, one of them can answer
`RETENTION_TOO_SHORT` and another decide the same request. That is safe. A clock
that jumps back by more than a minute, or a client that prepares with a
fixed contract and has a clock that is more than one minute ahead, leads to
`RETENTION_TOO_SHORT` too.

### A Cell of another application

An App keeps to the source that it read first. When the Cell behind its
connection later has another one, for example because an address now points to
another shop's database, every command fails with `SOURCE_MISMATCH`, and
`App.Check` and `/readyz` fail too. The App never moves to the other log by
itself, because its events, tokens and checkpoints are of the first one.

1. Compare the address and the database with the shop that the process is for.
2. If the connection is wrong, correct it. A process whose connection leads to
   its first source again goes on without a restart.
3. If the change is meant, such as a restore that rotated the source identity,
   stop all processes of the application, follow
   [Restoring an earlier state](#restoring-an-earlier-state), and start them.
4. Requests that were prepared for the old source stay refused. Compare their
   effect with the business data before you issue new ones.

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
is not recorded. The code does not tell them apart. A recorded rejection
carries a `urdr.v1.Decision`.

| What happened | The client gets | Recorded under the id |
| --- | --- | --- |
| Handler returned a decision code such as `InvalidArgument` | Its structured rejection | Yes |
| The stream is not as the command requires (`WithExistingStream`, `WithNewStream`) | `NotFound` or `AlreadyExists` | Yes |
| A loader failed before deciding, with any code | Its error | No |
| Too many commands wait for the stream (`WithMaxQueued`). `Load` does not run | `ResourceExhausted`, `TARGET_OVERLOADED` | No |
| The server would choose other streams for the prepared request | `FailedPrecondition`, `TARGET_RULES_CHANGED` | No |
| The prepared request is from before a restore and has no outcome | `FailedPrecondition`, `OUTCOME_UNKNOWN` | No |
| The time to decide the prepared request is over by less than a minute, or an earlier attempt may still decide it, and it has no outcome | `FailedPrecondition`, `RESEND_UNDECIDED` | No |
| The prepared request may be sent for longer than the server keeps outcomes, and it has no outcome | `FailedPrecondition`, `RETENTION_TOO_SHORT` | No |
| The time to decide the prepared request is over for every server and it has no outcome | `FailedPrecondition`, `RESEND_EXPIRED` | No |
| An interceptor or the handler changed the prepared request | `InvalidArgument`, `REQUEST_CHANGED` | No |
| The server does not name the command's RPC in `ServeCommands` | `Unimplemented` | No |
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

A scheduled command that is not decided stays scheduled and is tried again
with a growing delay, whatever the code of its error is. `urdr scheduled`
shows it. When its error can never go away, such as a value that another
stream keeps for good, remove it with `urdr unschedule`. A schedule also
keeps the target rules of the command. After a deployment that changes them,
only a process with the old rules runs it. Keep one until these schedules are
done, or remove them and schedule the commands again. First check whether the
command was already decided.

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
checks. Use a fresh FoundationDB domain and source for layout 23. On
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
| `urdr_commands` | Command deduplication outcomes, immutable request hashes and when each outcome may be forgotten |
| `urdr_grants` | Subscriber checkpoints, control generations, failure flags, counts of parked streams, retry times and active grants |
| `urdr_cell_state` | Versioned steps, timers and due indexes, failures, parked streams, requests and registry |
| `urdr_unique` | Cross-stream claims and the generation of each claim |
| `urdr_unique_generation` | Current generations, stream-wide invalidations and pending cleanup |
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
   Start a new epoch of the database in the same way, with the key `epoch`.
   It tells commands from before the restore apart:
   ```sql
   UPDATE urdr_meta SET value = gen_random_uuid()::text WHERE key = 'epoch';
   ```
   Requests that were [prepared](API.md#sending-a-command-again) before are then
   not decided again. With a new source they fail with `SOURCE_MISMATCH`. With
   the same source and a new epoch they get the outcome that the backup kept, or
   `OUTCOME_UNKNOWN`.
2. **Restart all application processes** to clear cached source IDs, epochs and
   state. A process that kept running has the old epoch and must not write.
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
5. Give clients and reactors with a
   [fixed contract](API.md#sending-a-command-again) the contract of the restored
   database, after their earlier requests are settled. Until then the
   server refuses their requests.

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
A source refuses a destination that forgets them until `WithRemoteRetention`
allows it. The destination then decides a request only for that long after its
event was recorded. An event that waited longer fails with `RESEND_UNDECIDED`
for one minute and with `RESEND_EXPIRED` after it, unless its outcome is still
there.
The request and response steps are written when the reaction fails or gives up on
its event; a reaction that finishes writes neither. A reaction that runs again with
nothing recorded (its process stopped) sends its request again under the same
command id, so destination deduplication remains necessary during replay, and an
urdr destination fails a request that differs from the one it took under the id
(`the command id was used for another command`, which the source reports as a
failed reaction whose request changed, not as a rejection). A recorded request
also names the destination's epoch and target rules. After a restore of the
destination or a change of its rules, the reaction keeps failing with
`OUTCOME_UNKNOWN` or `TARGET_RULES_CHANGED`. Compare both sides, repair the
effect, and then skip the event. An event that was not sent before the change
is prepared for the new state and does not fail.

A record of an unresolved `SendDelivery` lives only in its process. Drain or
pause the reactors that send to a destination before you restore it or change
its target rules. Otherwise a source process that stops in between prepares a
request again that the destination may have run. `WithRemoteContract` removes
this case: every attempt then names the same contract, and the destination
refuses all of them after such a change. Before you configure the new contract,
handle or skip the events that failed.

When a process logs that the
outcomes of 1000 earlier sends are unknown, it sends nothing new to that
destination until the outage ends or the events are handled or skipped. With
each new event it checks up to 64 of them for whether their event is done, also
in another process, and goes on as soon as there is room. It never drops a send
that a destination may still decide to make room. A send that ended with
`RESEND_EXPIRED` takes no room: any later attempt for the same event has the same
time, which is over for every server. Other refusals, such as `OUTCOME_UNKNOWN`,
`RESEND_UNDECIDED` and `COMMAND_ID_REUSED`, keep their record. A source
restart after destination commit retries the same identity. HTTP authorization and
service credentials belong to the configured typed client.

### Events older than the remote retention

With `WithRemoteRetention`, an event is not sent once it is older than that.
This happens after a long stop, and also when a new reactor starts at the
beginning of the log and finds old events. The source has no durable record of
what it sent, so it cannot tell an event that was never sent from one whose
outcome the destination has forgotten. It stops with `RESEND_EXPIRED` instead of
sending the command a second time.

How much stops with it:

- The stream of the event is parked. Its later events wait, also those that
  could be sent.
- Other streams go on, on every shard, until `WithMaxParked` streams of one shard
  are parked (16 by default). Then that shard of the reactor waits at the next
  failing event of another stream, with all newer events behind it. The other
  shards go on.
- Other reactors and other destinations are not affected, unless the
  same reactor sends to them.

So a reactor that starts on a long history with many streams stops nearly
completely. Raising `WithMaxParked` only moves that point. Do this instead:

1. Start a new reactor from the current end of the log
   (`urdr.FromNow`) when old events need no effect.
2. For a reactor that is stopped, read the request that the failed
   event recorded, and compare the destination's business data with it.
3. If the effect is there, skip the event. If it is missing, run the command at
   the destination under a new command id, then skip the event.
4. To send a long history on purpose, have the destination keep outcomes
   forever, and send without `WithRemoteRetention` before the first event is
   sent.

Sending such events without an operator needs a durable record in the source,
written before the first send, that says which contract the send has. urdr does
not have one today.

### A stalled destination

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
have an unknown outcome; send the same prepared request again. A forwarded
rejection keeps its `Decision` only if it is of the request that was
forwarded. Durable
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

If registration or a pause returns `DataLoss` naming the start record,
check `(domain bytes, 0, "started", subscriber)`. A lane audit and
`App.Status` can both look healthy while this record is unreadable. Workers
with intact lanes may still deliver events.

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
