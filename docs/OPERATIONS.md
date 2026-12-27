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
(`postgres` or `foundationdb`). Keep outcomes for longer than callers repeat a
command. An outcome of `Send` stays until its Action is done with the event,
also when that takes longer. Each outcome keeps the time that applied when it was recorded, so a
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
| A View after writing but before acknowledgement | Progress may lag the destination | Deduplicate each redelivered position |
| An Action before Ack | Sent commands, saved steps and any timer changes already committed | The grant can be redelivered after expiry. Saved outcomes and step results can be reused |
| A step after its external effect but before saving its result | No step result | Run again with a stable effect key and a destination receipt |
| After Ack and before cleanup | A committed checkpoint and possibly obsolete steps | The worker proceeds from the checkpoint and checks for leftover steps on restart |
| A timer's command after commit and before its firing ends | A saved outcome and a committed firing | After a minute another process tries it under the same command ID and finds the outcome |
| Storage setup or registration | The last committed configuration and subscriber positions | Repeat migration and registration before serving |
| After Pull or renewal, before the response reaches a worker | A grant that may have no worker | Another worker can take it after expiry |
| After an append and before any Pull | The log and updated shard count | Subscribers find the events on their next Pull |
| A subscriber, after handling an event and before saving its `cursor` | The subscriber's own store decides | It resubscribes from its saved `cursor` and handles the event again |

A timer that is moved or canceled after its firing was committed still runs
its command. The firing is a record of its own, so its end leaves the timer
that replaced it alone.

`tests/crash_test.go` keeps the Cell in the parent and kills a child App
connected over HTTP with SIGKILL during commands, Actions and timers.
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
| `RESEND_EXPIRED` | The server forgets outcomes, and no server decides the request any more | The same as for `OUTCOME_UNKNOWN` |
| `REQUEST_CHANGED` | An interceptor or the RPC's handler changed the prepared request. Nothing was decided | Fix the server as in [API.md](API.md#sending-a-command-again), then send the same request again |
| `SOURCE_MISMATCH` | The request is for another application, or the server's Cell now holds another application's log | Check the endpoint of the client, then see [A Cell of another application](#a-cell-of-another-application) |
| `COMMAND_ID_REUSED` | The id belongs to another request on the stream | Fix the caller. It does not prove that the refused request never ran, because an earlier outcome can have been forgotten and the id taken by another request since |
| `STREAM_DELETED` | A stream of the command was deleted | `Lookup` returns an earlier decision |
| `EVENT_UNKNOWN` | A later release has stored an event that this process does not know. This process cannot decide it | Finish the deployment, or see [Adding an event case](#adding-an-event-case) |
| `EVENT_KNOWN_NOWHERE` | The same, and no running process knows the event | Deploy a release that has the event, and send the same request again |

During a rolling deployment that changes the target rules, both versions
refuse the prepared requests of the other. A new request is prepared by the
server that answers the question, and another one may get the request. The
client's retries reach the right one as long as it runs. Keep some servers of
the old version until the clients have no errors with `TARGET_RULES_CHANGED`,
or deploy such a change as a new RPC.

Clients that prepare requests need servers that name their RPCs in
`urdr.ServeCommands`. Deploy the servers first, wait until every one of them runs
the new version, and then deploy the clients. A server without the service,
also one that you roll back to, answers `Unimplemented` and decides nothing.
The client does not fall back to the command's own RPC. While both versions
run, it repeats the call for up to three seconds until it reaches a server with
the service. That needs a load balancer that chooses a server for each request. One
that chooses it for each connection can send every attempt to the same server. If
the client still returns `Unimplemented`, send the same request again. If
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

Change `WithOutcomeRetention` with a rolling update, in either direction. It
needs no other step, and going back needs none either. Servers with different
retentions decide the same requests:

- An outcome keeps the time that was stored with it.
- A prepared request brings the time until which it may be sent. The server that
  decides it keeps the outcome at least until then, even if its own retention is
  shorter.
- A request that was prepared while the server forgot nothing has no such time.
  Its outcome stays forever. So does every outcome that was recorded without a
  retention.

A client with a [fixed contract](API.md#sending-a-command-again) goes on giving
its requests the retention that the contract names. To make their outcomes expire
with the new retention, ask for a new contract and configure it.

A command that is sent without preparing it has only the retention of the server
that decided it. Before you make the retention shorter, check that it is still
longer than callers repeat such commands. This includes a handler that calls
`Execute` with a command ID of its own. A `Send`, also of a `RemoteCommand`, needs
it only if you
[clear a halted lane](#recovering-from-an-isolated-subscriber-lane-halt) and have
it start at the beginning.

### Outcomes of Actions that wait

The Cell removes an expired outcome of a `Send` only after the Action has passed
the event. While a stream is parked or an Action is paused, its outcomes stay and
the Cell looks again every hour. Once it finds an event done, it keeps the outcome
for the retention once more, and for an hour at least, because a worker that has
lost its grant can still have an attempt. So the storage for outcomes grows with
the events that wait, and not only with the retention.

This also holds for a handler that a release has removed, because you can go back
to the former release and the handler gets its waiting events again. When only the
handler is gone, its Action passes these events at their next retry, and the
outcomes go after that. When no release runs the Action any more, the outcomes of
the events that it has not passed stay. To have them removed, run a release that
still has the Action, without the handler if it should send nothing, until
`ops.ReadStatus` shows that the Action has caught up and has no parked streams.

The Cell treats the note that a send to another application has begun for an
effect in the same way. That note keeps a release that sends a command of the App
instead from sending twice.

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
| Stream is not at `WithExpectedVersion` | `Aborted` (for commands of an Action or a timer: `FailedPrecondition`, recorded) | No (Yes for an Action or a timer) |
| Authorization check (`WithAuthorization`) denied or failed | Its error | No (denial recorded for an Action or a timer) |

### Background work and recovery

Upgrade all HTTP Cell servers before deploying new workers. A client
that cannot confirm support for parked streams refuses to connect with
`FailedPrecondition`. If an older server receives the Ack of a prefix or a
failure after a rolling change, it cannot advance the checkpoint. Expect
redelivery after the grant expires.

A pause before first startup survives migration. A zero checkpoint
alone cannot distinguish a pause before first startup from a subscriber
that started at the beginning and has yet to acknowledge an event.

A worker that approaches the renewal deadline acknowledges the completed
prefix. Await can then finish for those events while the next event is still
pending. A crash before Ack leaves the whole grant eligible for redelivery after
expiry. Deduplicate external effects by position. A completed step can
be reused on redelivery, but a crash between the effect and saving the
step can repeat it. A crash after Ack can leave unused step records.
An Action reads a step through the Cell before computing it and makes a
second call to record a new result. After Ack it checks passage and the
owner's contract before removing the result. At startup an App with active
Actions also scans Action steps once per shard to retry cleanup after a
lost Ack. Results for parked events remain. If a restore lost a result for
an inherited event, stop and reconcile the choice against independent
evidence. A missing record does not prove the callback never ran.

A retired Action or an interrupted scan can leave records until an owner of the
processing ID runs again or the stream is deleted. See
[Steps after a deletion](#steps-after-a-deletion) for workers that are still
running then.

Timers and their due indexes share a shard chosen by the timer name.
Every new name and every reservation costs a persistent record. Canceling or
firing removes the command and the due index, and keeps the stream, the version
and a digest of the last change so that an older delivery cannot recreate the
timer. The scheduler checks each shard. FoundationDB workers watch idle queues
and use a three-second lease to limit concurrent scans of a busy shard.
A failed Cell prevents progress on all shards. If one shard fails, the scheduler
goes on with the others. If one timer fails to be read or changed, the next poll
goes on behind it. The scheduler logs `urdr: processing cell timers` with the
number of failed shards and the first error. A call that hangs delays the others
until it times out. Adding storage does not split one busy timer across machines.

`urdr.scheduled.overdue` counts the ready entries that each scheduler read in
its last poll of each shard. A poll reads pages of 100 entries, at most 10,
until it found 100 commands that the process can run or read all that was due.
Commands that it cannot run count too. It can include a timer being dispatched.
A retry waiting for its next attempt is excluded.
Use `ops.ReadStatus` for a storage count across all shards including retries
past their original due time.

A scheduled command that is not decided stays scheduled and is tried again
with a growing delay, whatever the code of its error is. `urdr scheduled`
shows it as `firing`. When its error can never go away, such as a value that
another stream keeps for good, end the attempts with `urdr unschedule
--give-up`. An earlier attempt may have run the command, so check that first.
`urdr unschedule` without the flag cancels only a command whose firing is not
committed. A process that stops during an attempt gives the command back at once.
While a Cell server restarts, the process repeats the result of the attempt. If the
answer to its request for the attempt was lost, it gives the attempt back.
After a crash, another process tries it when the lease of a minute is over.

A deployment can change which streams a command is for. Either release then runs
what the other one scheduled, on the streams that it chooses itself, and the
command takes effect once. Nothing has to wait for the end of the deployment or be
scheduled again, also when the new release is taken back. While more than one
release runs, an attempt that outlives its lease of a minute can move a command
that another release moves at the same time. After eight moves the attempt ends
with `Unavailable`, is logged as failed and is tried again later like any other.

After a deployment that removes a command, only a process of the old release runs
what is scheduled of it. A process without the command does not take it. The
command keeps its attempts, stays cancelable unless it is already `firing`, and
counts as overdue. Nothing is logged about it, so look in `urdr scheduled` for one
past its time. Keep the command registered until none is left.

Such commands never stop other shards. On their own shard a scheduler has to read
past the ones that were due earlier. It goes on where the last poll ended, up to
1,000 entries in each poll, so thousands of them delay the commands behind them by
several polls. A poll follows 250 ms after the end of the one before. If new
ones with an earlier due time keep arriving faster than that, the commands
behind them on the shard wait until this ends.

During a rollout, what only the new release has waits until it starts.

A PostgreSQL Cell refuses a database containing legacy steps, timers,
scheduled commands, failures, skips or operator requests. Keep such a
database with its original application. There is no automatic conversion.

A grant and the worker state used for its first delivery share a commit.
An operator change committed first is visible in that grant. A worker
that already holds a grant can finish its current attempt. Retries read
the current state again.

### An event that keeps failing

A failed event parks its stream. Later events of that stream wait in order,
and the group goes on with the others. `Parked` in the status counts the
parked streams, and `Behind` and `Lag` include their unread events. The gauge
`urdr.parked` reports the same count per group. `urdr parked <name>` and
the page of the group in the console list each stream with the failed
event, its error and the next retry.

- If an outage or a bug is the cause, repair it. The retries then succeed and
  the streams catch up. The longest wait is `WithMaxBackoff`. To retry at
  once, pause and resume the group.
  A stream that shows no next retry has used up `WithMaxRetries` and needs
  one of these.
- If the error says that the release does not know an event, nothing failed. The
  event waits for a process of the release that stores it, and that one takes it at the
  next retry. If you went back to the older release, it waits until the later one runs
  again.
- If the error says that a step was recorded with another type of result, the
  release is wrong and not the event. Go back, or deploy one that
  [keeps the type](API.md#changing-a-step). The event waits for it, also with
  `WithGiveUpAfter` and `WithMaxRetries`.
- If the event can never succeed and every handler of its case is
  [optional](API.md#6-reacting-to-events), skip it with
  `urdr skip <name> --event <position>`. The stream goes on after it, and the
  group never handles the event again. `urdr requests <name>` lists the
  skip with who did it and the last error, as it does for
  `WithGiveUpAfter`. See [What operators did](#what-operators-did).
- An event that a handler gives up on with `urdr.Skip` does not fail, so
  it is not listed. The log has its position and error. The counter
  `urdr.events.skipped` includes it. Alert on that counter if no event may be
  left out.
- If a skipped event was needed after all, make up for it with something new.
  Run a command that does what the handler would have done. To repair a read
  model, [replay the stream type](API.md#application-owned-read-models)
  into it, or start a View with a new name from the beginning.
- A parked stream has unread events, so deleting it needs
  [`WithIgnoredSubscribers`](#deleting-a-stream-through-a-cell) with the name
  of the group. The deletion also removes the failure.

When as many streams of a shard are parked as `WithMaxParked` allows (16 by
default), the shard waits at the next failing event of another stream. The
other shards go on. A stream that waits for a process of a later release does
not count. An outage of something every event needs soon reaches
that bound, and keeps the handler from being called for every stream. A lower
bound stops earlier. A higher one lets more streams fail at a time. What a delivery
reads does not grow with the number of parked streams, so a high bound does not slow
it down.

### What is unresolved

A position that a group has passed does not tell that everything before it is
done. `urdr status`, `ops.ReadStatus` and `AdminService.GetStatus` also show what is
still open:

| Shown | Metric | Meaning |
| --- | --- | --- |
| `OLDEST`, `OLDEST_AT` | `urdr.lag` (s) | The oldest event that the group has not passed or that waits in a parked stream |
| `PARKED` | `urdr.parked` | Parked streams |
| `FULL_SHARDS`, `FULL_SINCE` | `urdr.parked.full`, `urdr.parked.full.duration` (s) | Shards with as many parked streams as `WithMaxParked` allows, without those that wait for a later release. The next failure stops the shard. The time stays while one stream after the other is retried |
| `WAITING`, `WAITING_SINCE` | `urdr.waiting`, `urdr.waiting.duration` (s) | Events that wait for a View. They have not failed |
| `UNKNOWN_SENDS`, `UNKNOWN_SINCE` | `urdr.sends.unknown`, `urdr.sends.unknown.duration` (s) | Tracked sends without a recorded decision. `urdr pending-sends` lists them |
| `OPERATOR_SKIPS` | `urdr.operator.skips` | Events that an operator skipped and an acknowledgement has passed |
| `audit` | `urdr.audit`, `urdr.audit.age` (s) | The FoundationDB log audit, see below |
| `frozen` | `urdr.frozen` | A handover has stopped the group. It gets no events until the operation ends |
| Operations | `urdr.operations`, `urdr.operations.duration` (s) | Changes of the emission contract, handovers, switches of a View, omissions and erasures that began and have not ended |
| Ledgers | `urdr.ledger` | The ledgers outside of the backups that the Cell requires, and whether this process reaches them, see below |

The metrics have the name of the group, the source, and the state, kind or
stage as labels. IDs, positions and error texts are only in the status.

How to read them:

- A status reads up to 1,000 parked streams of a group, or 16 for each shard if that is
  more. It counts every other one as one event that is behind, and leaves it out of
  `OLDEST`. It reads the ones with a time of their next retry first, and then those that
  wait for a later release or an operator, from the one that has waited longest.
- A tracked send that is on its way also counts as unknown. Alert on the duration and
  not on the count. `UNKNOWN_SINCE` is when the first send for the event began,
  so it can be older than the attempt that is open.
- `OPERATOR_SKIPS` counts an event once, when an acknowledgement has committed
  that passes it. `urdr requests` has the skip from the moment of the request.
  What `WithGiveUpAfter` skipped, an update that turned out to be applied and an
  event that was deleted meanwhile do not count. The count is not evidence for a
  reconciliation. Use the history of the requests for that. A restore takes both
  back.
- The limit for a full shard is the one of the worker that got the last events
  of the shard. After a change of `WithMaxParked`, an idle shard keeps the old
  one until it has new events.
- `audit: stale` means that delivery waits for another audit, and the next pull
  starts one. An App without a running worker becomes stale after 90 seconds,
  which is no failure. `audit: damaged` means that the Cell has stopped. Only a
  [restore](#restoring-a-foundationdb-domain) ends it. One damaged lane shows as
  a stopped group instead, and the audit stays fresh. PostgreSQL and the memory
  Cell need no audit and show none.
- An operation stays listed when the process that ran it stops. Look at its
  stage, then complete or abort it with the same ID. A `reserved` omission can
  have taken effect in the application's database already. Run it again with its
  ID. It finds out.
- An erasure is `preparing`, `aborting` or `decided`, as in
  [`urdr erasures`](#erasing-a-stream-from-tracked-views), which also tells the
  Views that it erases from. A restore can bring back one that is `preparing`
  without a ledger. It can only be aborted then.
- A handover is `freezing` while the workers finish what they have, `frozen`
  while parked streams, waits and skips are copied to the groups that split
  off, and `moved` when all of it is copied. One that stays at `cut` waits for
  the former release to finish. Look at `WAITING`, `PARKED` and `UNKNOWN_SENDS`
  of its groups. `freezing` lasts one lease at most after a worker crashed.
  If the last acknowledgements left something open, it goes back to `cut`.
- A group that splits off starts its `OPERATOR_SKIPS` at zero. A skip that no
  acknowledgement had passed before the split counts once in each group that
  takes it over, since each of them leaves out its own work for the event.
- A ledger that is `ready` answers this process and is the one that the Cell
  requires. When it is `unavailable`, the work that needs it fails until it is
  back. `other` means that this process has another ledger, for example an empty
  directory in its place. Bring back the one with the shown ID and never go on
  with the other. `partial` means that `App.Migrate` has not reached every
  shard. `required` is all that a process can tell that does not use the ledger,
  such as a standalone admin server. For Action skips and View omissions,
  the status shows the ID that each registered contract requires. Ask a
  process of the application to check the directory against that ID.
- The status asks a ledger who it is and does not read its entries. Use the
  [review after a restore](#restoring-an-earlier-state) for what a ledger has evidence of.
- On FoundationDB, a group whose next events are all deleted can have events
  behind and no oldest one. The next pull passes them.

The times come from the clocks of the processes and the database that wrote them.
Nothing responds to these numbers by itself.

<a id="what-operators-did"></a>

### What operators did

`urdr requests` pages through the pauses, resumes, skips, changes of the handler
version, decisions about scheduled commands and the stages of the operations
below, the newest first. Name a group, a View or the key of a scheduled command
to see its own. `--operation <id>` selects one operation, Action skip or
scheduled command, and `--since` and `--until` a period.
The last row has the `--before` of the next page. A page reads little more than
it shows, however long the history is. Each entry commits with what it
describes, and nothing removes it.

The times are from the clocks of the processes that made the requests. A
request of a process whose clock is behind can appear on a page that was read
before.

A change of the emission contract, a handover, a switch of a View and an erasure
have an entry for each stage that they reached, up to `activated`, `erased` or
`aborted`. A handover that went back to `cut` has it twice.

| Operation | Listed under | Entries for a stage |
| --- | --- | --- |
| Change of the emission contract | No name | One |
| Handover | Each group that it stops or starts | One for each group |
| Switch of a View | The View | One |
| Erasure | The stream, as in `account-42`. In the type only, write `%` as `%25` and `-` as `%2D` | One |

The entry has the actor of the context that ran the stage. Set it with
`urdr.WithActor` for `ops.BeginEmissionChange`, `ops.BeginSwitch`, `ops.BeginRebuild`,
`ops.BeginErasure` and the calls that complete or abort them. The extension of the contract that `App.Migrate` makes by
itself and the retirement of a View have no entry.

A restore takes the history back too. `recovery.Storage.Reconcile` then adds that
it erased a stream, or that it opened one after an abort, once and without an
actor. It adds neither a decision, which others made before, nor an abort of
which the backup knew no beginning. The ledger has these.

### A paused group

A Cell stores the pause flag with each shard grant. A pause or resume
also records the actor and advances one generation marker on shard zero.
This makes every existing failure due without rewriting any failure payload.
The give-up interval starts again at the first failure after resume. The pause and the
decision to grant work serialize on the same row or key. Workers may
finish an outstanding batch and acknowledge it. A process that stops
acknowledges the events that it has handled and gives the others back, so
that another process has them at once. While a Cell server restarts, a process repeats
the acknowledgement until the lease expires, or for three seconds once it stops.
In the same way it gives back events that the Cell may have granted without an
answer. After a crash, or if the Cell does not answer in that time, an
unacknowledged batch can be redelivered once its lease expires and delivery resumes. The same is so when a handler goes on for
longer than the lease after the stop. Deduplicate by event position. Starting the subscriber
again leaves its checkpoint and pause flag intact.

During a FoundationDB audit halt, operators can inspect events, stream
heads and activity. External event delivery still requires a successful
audit. Restrict the storage service to trusted callers with permission
to inspect the entire log.

### Operating fixed groups

Upgrade every HTTP Cell server and process with direct database access
before registering Views or Actions. Older workers may ignore contract
checks. Use a fresh FoundationDB domain and source for layout 57. On
PostgreSQL, start with a new database. A name that a relay
uses cannot be reused for a View or an Action.

Run `App.Migrate` to check the deployment. Each group registers atomically.
If one fails, earlier registrations remain. A different contract or a
processing ID owned by another group returns `FailedPrecondition`.
The first start wins even if two different deployments race.

The error names the first differences between the registered contract and
that of the process: the group kind, revision, order, batch mode, place in the
application's database, and by handler the stream type, event union, cases,
conversion and processing ID. It contains
names from the application's code and no event data. Restore the matching
registration, use a new name, or [hand the group
over](#handing-a-view-or-an-action-over).

`App.Run` logs the error, leaves that group out and runs the others. The
group's `Err` returns the reason and `urdr.stopped` is 1 in that process. The
process asks the Cell again every second, and starts the group once an
operation gives it to this release. `Run` also leaves out a relay that uses
the name of a View or Action, a registration the Cell finds invalid or
damaged, and a relay that has not started and copies its position from one
that was left out. Restart the process after repairing one of these.
Failures that can pass, such as an unreachable
Cell or a source that has not started, are retried and hold back the workers
of that `Run`. While it waits for a source, it still gives its other
subscribers their place in the log, so that processes which copy
from each other all start, in any order. It raises no handler version until
every position it copies is there. It starts only what `Only` and `Except`
select.

If the error says that the Cell server does not support Views and Actions or
does not know the contract, upgrade the server.

The admin service cannot change a fixed group's handler version. An
optional Action handler can decline its own work on one delivery. Skipping
the event for the whole Action through the admin service or a configured
give-up deadline requires every matching handler to be optional. Resolve
outstanding sends first. The skip and history commit together in the Cell.
Before resuming after a restore, reconcile independent records of skips
and external writes. A backup can predate both the skip and its history.
With `ops.RecordSkips`, keep the shared skip directory outside the
backup and fence writers before recovery. Use the Action API for manual
skips. The admin service has no access to this ledger. If confirmation
fails, repeat the call with the original actor and position against the
original Cell. The operation can confirm an existing decision even after
the worker has passed the event. An intent alone is inconclusive. If the
Cell decision was lost, keep affected owners stopped until you can
establish the outcome. Never replace the ledger with an empty directory.
The contract holds the ledger's identity, so the Cell refuses another
directory while it has the contract. See
[what it cannot detect](#a-ledger-that-the-backup-does-not-name).
Registration scans its records, so allow for growth with the number of
skips. Ordinary delivery uses the in-memory index.

For a tracked View see [operator skips](#operator-skips-for-tracked-views).
For a required handler, repair the cause and resume the
group. A pause does not cancel external writes already in flight. If a
destination committed before a timeout, reconcile the original key.
Starting over with a new processing ID creates new effects. Keep the
destination's deduplication records for as long as retries are possible.

#### Operating tracked Views

A tracked View (`name@generation` in the Cell) depends on two databases.

- **The application's database is away.** The View retries, and `View.Err` and
  the log show why, also while the process starts. The other groups of the
  process go on. `Run` starts them without the View and starts the View once its
  database answers.
  `Migrate` fails, because it registers the generation there. Queries that need
  evidence return `Unavailable`, also with an empty token.
- **The View is paused, stopped or behind.** Queries with a new token wait until
  their deadline. Set one in the client. They hold no connection meanwhile.
- **A process has another contract.** `Migrate` fails, `Run` leaves the View out,
  and queries of that process return `FailedPrecondition`. Restore the
  registration or use a new generation. A process that only answers queries is
  checked too, so deploy the new generation there first or together.
- **The application's database was lost, emptied or replaced.** No generation is
  public any more, so every query returns `FailedPrecondition` with the reason
  `VIEW_NOT_PUBLIC`, also with an empty token. `Applied` tells `AppliedLost` for
  what the View had passed. Workers that already run fail instead of writing. A
  restarted process stores a new ID, which the Cell refuses because its progress
  belongs to the old one, and a refused generation never becomes public. Do not
  copy the old ID into the empty tables. Create the tables again and
  [rebuild the View](#rebuilding-a-lost-view).
- **The application's database was restored to an earlier time.** The
  generation is the same, and the events between the backup and the crash are
  missing. The Cell does not deliver them again. Tokens of these events return
  `DataLoss`, but nothing reports the gap by itself. Stop the workers and the
  queries before the restore. The restored generation is still public, until you
  [rebuild the View](#rebuilding-a-lost-view). If the Cell was restored
  after that backup too, the database has gone back to an older epoch. Repeat
  `SetEpoch` with the current one before anybody writes to it.
- **Only some of the tables were lost or restored.** The rows and the evidence no
  longer belong together. A query without a token can still answer from what is
  left. Stop the queries and [rebuild the View](#rebuilding-a-lost-view).
- **The Cell was replaced or its source rotated.** The View refuses the old
  tables, since their evidence is about events of another history. The old
  generation stays public, because another Cell must not take a View away from
  the one that uses it. Rebuild under a new View name, and leave the old View out
  of the release, whose `Migrate` it would fail.
- **The Cell is away.** Queries without a token return `Unavailable`, because
  nobody knows whether it comes back restored. Queries with one wait. Neither
  has the reason of a restore.
- **The Cell was restored.** Queries, `Applied`, `Migrate` and `View.Err` have a
  reason that `urdr.BeforeRestore` recognizes. See below.

##### Switching a tracked View to another generation

[API.md](API.md#switching-the-public-generation) shows the calls. The operation
closes events, so prepare it well and keep it short:

1. Release the new generation beside the public one, with tables of its own. Give
   both to the queries (`WithGeneration`) and to the Actions that wait for the
   View (`WithPublicView(v2, v1)`). Stop all processes that know only one.
2. Wait until `ops.ReadStatus` shows the new generation caught up.
3. Call `ops.BeginSwitch` and `Complete` from one process. The log names the
   subscriber for which it waits. Until the end, commands that store an event for
   an Action with `WithPublicView` get `Unavailable`, both generations stand
   still, and no change of the emission contract can run.
4. If it takes too long, call `ops.AbortSwitch` with the same ID. Everything goes on as
   before. Look for a stopped worker, a parked stream or an Action that cannot
   finish without a closed event.

The process that runs the operation may stop anywhere. Call the same two functions
with the same ID again, from any process of the release. `Complete` returns nil if
the switch is done and an error if it was aborted. Never edit the `urdr_view…`
tables to end an operation.

While the application's database is away, `Complete` and `ops.AbortSwitch` wait or fail
with `Unavailable`, because that database decides. The events stay closed until it
is back. If it is lost for good in the middle of an operation, end the operation
with `ops.AbortSwitch` once empty tables are there, and rebuild the View.

**Going back.** Keep the workers of the former generation running after the
switch. To go back, call `ops.BeginSwitch` on it with a new operation ID. It has to
catch up like any other generation.

**Removing the former generation.** Once nobody wants to go back, take it out of
the release, stop the processes that run it and call `ops.Retire(ctx, view, "v1")` with
another generation. It fails while an Action still has an event for which only
the old generation has evidence. After that drop its tables. The name `v1` stays
used up. An [erasure](#erasing-a-stream-from-tracked-views) does not wait for a
retired generation. `Stream.Delete` does, so name it with
`WithIgnoredSubscribers("ledger@v1")`, with the name of your View.

##### Rebuilding a lost View

This replaces a public generation that nobody can trust or reach any more: its
tables or evidence are lost, the Cell was restored, or its upcaster was replaced.

1. Release a new generation, for example `v2`, with tables of its own. Leave the
   lost one out of the release, and out of `WithGeneration` too. While a release
   registers it, `Migrate` fails, so `urdr.Run` ends and the process does not
   start. Keep the default start, so that the new one reads the whole log.
2. Wait until it has caught up. Queries fail meanwhile. After a restore of the
   Cell resume it first, like any subscriber.
3. Call `ops.BeginRebuild` and `Complete` on it. The function that `Complete` calls has
   nothing to compare with. Check the new tables against what you know from
   elsewhere, for example the totals of the streams.

Actions with `WithPublicView` on the View wait from the loss to the end of the
rebuild. Then they go on with their next event, under the same processing IDs and
effect keys, so a destination that deduplicates gets nothing twice. If they have
events left, the new generation must have the same handlers, cases, revision and
order as the lost one. Otherwise `Complete` aborts the operation and says so.
Rebuild with the same handlers first, and switch to other ones afterwards.

If the Cell does not know the View, because it was restored to a time before it, the
first generation that starts becomes public without an operation. Until it has
caught up, a query without a token reads a list that is not complete, so keep such
queries away.

##### Restoring the Cell under tracked Views

[Restoring the Cell](#restoring-an-earlier-state) leaves the application's
databases as they are. Their tables can hold updates of events that are gone, and
nothing proves which. So every generation from before the restore is closed for
good, public or not:

| Who | What stops it |
| --- | --- |
| A query of an old process, with or without a token | The Cell refuses the old epoch after the read. |
| A query, `Applied` or `Migrate` of a new process with the old generation | The generation has another epoch than the process. |
| An old worker that holds events, or an old process that publishes | The application's database refuses the epoch in the transaction, **once it has the new one**. |
| A copy of the Cell that was restored from the same backup | The application's database refuses an epoch that does not follow its own. |

The two databases cannot change together. After `Isolate` nobody gets new events
in the old epoch, but until the application's database has the new epoch, an old
worker can still commit events that it already holds, also when it cannot reach
the Cell. Only taking away its access to that database prevents this. The first
`Migrate` or `Run` of a new process that registers a tracked View there sets the
new epoch, and `SetEpoch` does it earlier. Both wait for updates that run, so an
old process that hangs in its transaction holds them up until PostgreSQL ends its
session.

1. Stop the old processes. Revoke their access to each application's database as
   well, and end their sessions there. urdr cannot revoke either.
2. After `Isolate` and before `Resume`, close each of these databases with
   `pgreceipts.NewViews(pool).SetEpoch(ctx, report.Source, report.Epoch)`. The
   database of an application whose processes start much later needs it most.
3. Give each tracked View a new generation with new tables in the release. Leave
   the old ones out, because their `Migrate` fails.
4. After `Resume` and the start, resume the new generation by its name and
   [rebuild the View](#rebuilding-a-lost-view). If the backup has a switch that
   was running, end it with `ops.AbortSwitch` first. It can no longer be completed.
5. Compare the old tables with the new ones if you must know which removed events
   they had, and then drop them.

`SetEpoch` trusts the operator. If two copies of the Cell exist, it decides which
one the database belongs to. Never call it for a copy that is given up. A
database that nobody closed and that no new process registers in stays open to
the updates described above.

urdr cannot yet check the old tables against the log, use a part of them again
or list the Views of all databases that a restore affects. Keep that list yourself, and record it under
the question `read-models`. These steps cover tracked Views alone. An ordinary
View, `ApplyOnce` and `ObserveBatch` have no such check in their database.

By default, fix the handler without changing the contract or build a new
generation. Only a generation registered with `ops.AllowOmissions` can use the
[operator procedure](#operator-skips-for-tracked-views).

The trouble of a generation that is not public, such as a halted lane,
does not reach the queries of the public one.
Do not change the `urdr_view…` tables by hand while workers or queries run.

An Action that [waits for a View](API.md#actions-that-wait-for-a-view) has parked
streams that show as `waiting` in `urdr parked` and in the console. Look at the
View then: it is behind, stopped, or its database is away. The stream goes on by
itself. A stream whose error says that the evidence is lost or that the update
was omitted has failed, and only a rebuild of the View brings lost evidence back.

Such an Action stays a dependency of the View, also when no release has it any
more. A switch waits for its open events and names it in the log, and `ops.Retire`
refuses to drop evidence that it needs. Events that match it go on being stored
after it is gone. Before you give up the Action, [hand it
over](#handing-a-view-or-an-action-over) to a release whose handler has no
condition, or that leaves this handler out and names it in
`ops.WithEndedProcessing`. The View no longer waits for it then.
`ops.WithEndedProcessing` without the handover keeps the dependency. urdr cannot
remove an Action from the Cell yet.

The evidence grows by one row per event and generation. To remove a View with all
its generations, stop
every process that registers it, drop its tables and delete its rows from
`urdr_views`, `urdr_view_generations`, `urdr_view_results` and
`urdr_view_erasures` in one transaction.
Leave `urdr_view_sources` alone, which closes the database to old processes. Never reuse the name of a
generation that was removed. Its progress stays in the Cell under
`name@generation` and holds back [deletions](#deleting-a-stream-through-a-cell)
like that of any retired subscriber. A stream that a tracked View applies cannot
be deleted in the Cell alone. [Erase it](#erasing-a-stream-from-tracked-views).

#### Adding an event case

A process that does not know a stored event
[refuses the commands that depend on it](API.md#adding-an-event). So release the case
in two steps:

1. Release the code that knows the case, with `urdr.ReadsOnly` for it. Wait until no
   process of a release before it runs.
2. Remove `ReadsOnly`, and release the commands that store it.

Run `ops.CheckEmission` with the code of each release before you deploy it. It fails
with `FailedPrecondition` if the first step is missing or if a process from before it
still runs. A process that crashed counts for another minute. One that uses neither
`urdr.App.Run`, `Serve` nor `Handler` counts for a minute after each command. A
process that serves requests by itself has to call `App.Close` last when it stops.
Otherwise it counts for another minute, too. An event with `urdr.Ignorable` needs only
one release.

Only these two steps make sure that no command fails. If you store the case in one step
anyway, clients of the generated code look for a process that knows it for at most ten
seconds, and then fail as well. They fail at once if no such process runs, as after a
return to the former release. At the start of the deployment few processes know it. If
one of 100 does and each attempt goes to any of them, about one command in eight that
depends on the event finds none in 200 attempts. Other clients see
`Unavailable` with `EVENT_UNKNOWN` and have to send the command again. Commands that
decide on a list of the stream type can also be `Aborted` or `Unavailable` more often
until the former release has stopped, because the two no longer share the rows. The
same happens when you go back from the second release to one before the first.
`ops.CheckEmission` with the code of the older release says so before you do.

The first process of the new release adds the case to the
[emission contract](API.md#emission-contract). Processes of the old release go
on storing the other cases. If a View or Action of the new release requires
processing for the case, it can be stored only after
[an operation](#changing-the-emission-contract).

A View registered with `Observe` or `ObserveBatch` takes every case of its
event union. A release with one more case therefore [takes the View
over](#handing-a-view-or-an-action-over), or uses a new View name to build the
read model again. [Tracked Views](#adding-an-event-case-to-a-tracked-view) have
another procedure. With a new name:

1. In the release that adds the case, register the View under a new name
   with a new destination, for example `totals-2`. Keep the default start,
   so that it reads the whole log. Keep the old destination for the
   processes of the old release.
2. Deploy it. Old processes go on with the old View. They pass an event of
   the new case to its handler with no case set.
3. Wait until `ops.ReadStatus` shows the new View caught up, then switch reads
   to its destination.
4. Stop the old release before you delete the old destination. The old name
   keeps its progress and holds back
   [deletions](#deleting-a-stream-through-a-cell) like any retired
   subscriber.

Views registered with `ObserveTo` and Actions name one case each and are not
affected. To react to the new case with an effect, add an Action with its
own name and processing ID. Choose `WithStart(urdr.FromNow())` unless it
should also act on stored events.

#### Adding an event case to a tracked View

A process of an old release can meet a case that it does not know:

- **The View selects cases with `WithCase`, and its stream has no upcaster.** The
  event is none of the selected ones. The View passes it, and there is nothing
  to prepare.
- **The View takes every case, or its stream has an upcaster.** The View may need
  the event, for example after the upcaster of the later release has converted
  it. The stream waits for a process of the later release, also when the event is
  declared `urdr.Ignorable`. The other streams of the shard go on, however many wait so.
  `ops.ListParked` shows each of them with `Waiting` and the name of the event.
  `Applied` and queries with
  the event's token return `FailedPrecondition` in that process.

So for the second kind deploy the readers before anybody writes the case:

1. Release a version that knows the case and has `urdr.ReadsOnly` for it. Keep
   the old View in it, and list all of its old cases with `WithCase`. That is the
   same contract as before, so the View keeps its progress and tables. Leave the
   upcaster's results for the old cases as they are. Add a generation of the View
   that takes the new case too, with tables of its own.
2. Deploy it, and stop every process of the old release, also those that only
   answer queries.
3. Wait until `ops.ReadStatus` shows the new generation caught up, then
   [switch to it](#switching-a-tracked-view-to-another-generation).
4. Release the commands that write the case. The old generation passes it, and its
   queries answer `VIEW_NO_TARGETS` for such a command.

### Changing the emission contract

A release needs an operation when it changes the version of an upcaster or a
claim rule, or the required processing, of a stream type that has events.
`ops.CheckEmission` returns what is missing. The operation closes events, so
plan it for a time when commands of these types may fail for a while.

1. Deploy the new release next to the old one, or run it as a job. Its
   commands on the affected stream types fail with `Unavailable`, and its
   groups leave those events to the old release. Send traffic to the old
   release until the change is active.
2. Call `ops.BeginEmissionChange` with a new ID and then `Complete`. The affected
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
   groups take no more events of a changed upcaster.
   [Rebuild](#rebuilding-a-lost-view) each tracked View of that stream type.

#### Changing a list

A new `urdr.List`, or another version of one, closes nothing. The Cell keeps
the rows of both releases side by side, and each release reads its own.

1. Deploy the new release next to the old one. `urdr.Run` makes the rows of the
   stored events before it serves, so a load balancer that waits for `/readyz`
   sends no request too early. The time depends on the number of streams of the
   type. To do it ahead of the deployment, call `App.Migrate` and then
   `ops.PrepareLists` in a job. Several processes can do it at once, and one
   that stops loses nothing.
2. While both releases run, a command stores the rows of its own release. It
   also stores the row of the other version if it can make the same one, and
   otherwise records that this row is outdated. Each process
   that runs its App makes such rows from the events about once a second. A
   reader makes those that are left when it asks, so its page still has every
   command that has returned. This costs it time in proportion to them, but it
   does not fail because there are many or because commands go on.
3. The rows of the old release go by themselves once none of its processes has
   used them for 24 hours. Until then you can go back to it without a wait. Call
   `ops.RetireLists` to remove them at once. It also takes the lists that the new
   release no longer has. If an old process is still there, or you go back
   later, its rows are made once more, and its pages are `Unavailable` until
   then.

**A forgotten version.** urdr cannot see that a function returns something else
for the same events. Processes therefore make some of the stored rows again and
compare them: a page at the start and then one about every 15 seconds, together
through the whole list. To be sure before a deployment, call `ops.CheckLists` in
the job after `ops.PrepareLists`. It compares every row, which takes as long as
making the list, and fails with `FailedPrecondition` when one differs. Before
`ops.PrepareLists` is done it fails with `Unavailable`. `urdr.Run` and `App.Run`
log the error `a list has rows of other code` or `a list cannot be used as it is`
and go on, because a list must not stop the commands. Deploy the release with
another `urdr.WithListVersion`. The same error comes from a row that depends on
more than the state, such as the time.

The Cell keeps at most four versions of a list. A fifth one replaces the
oldest.

#### Changing a list that commands decide on

A command with [`urdr.RowsBy`](API.md#deciding-on-a-list) commits only while no
row of the list is outdated. Commands of a release that does not make these
rows leave them outdated, and under load the others then fail with `Aborted` or
`Unavailable`. So the releases that run side by side have to make the same rows.
Each kind of change has a way to do that without a stop, and a release that
does not take it is refused when it starts, as described below:

- **A new rule.** Release the list or its index first, and the command that
  decides on it next. While a release without the list runs, its commands leave
  the rows outdated.
- **Another row, index or order.** Keep the former functions for one release:

  ```go
  former := urdr.NewList(orders, "open", Order.OpenRowBefore)
  urdr.By(former, "email", (*shopv1.Order).GetEmail)
  list := urdr.NewList(orders, "open", Order.OpenRow,
  	urdr.WithListVersion[*shopv1.Order]("2"), urdr.WithFormerList(former))
  ```

  Its commands store the rows of both versions and decide on the former one
  while the release before runs. Remove `former` in the release after that.
  This needs the same `Apply`. If that changes too, take two releases: first the
  state, with the same rows, and then the rows.
  Commands of the new release look for their value in the former rows. If they
  now look for something else than the former function of `By` returns, such as
  an address in lower case, give the index another name.
- **A new event.** Release the code that knows it first and the command that stores
  it next, as in [Adding an event case](#adding-an-event-case). Until the event is
  stored, the new release makes the rows of the former one as well, and both decide on
  them. Once it is stored, a release that does not know it does not decide on the list
  any more, unless the event is `urdr.Ignorable`. With snapshots, a command on a
  stream that has the new event reads all its events while the former version of the
  list is there. All other streams cost nothing more.
- **Another state**, that is another version for `SnapshotEvery`. If the rows
  stay the same, say so:

  ```go
  orders.SnapshotEvery(100, "2") // It was "1".
  list := urdr.NewList(orders, "open", Order.OpenRow,
  	urdr.WithSameRowsAsState[*shopv1.Order]("1"))
  ```

  Its commands make the rows of both releases and decide on the former ones while
  the release before runs. If the rows change with the state, let the state keep
  what the former rows need, and change the rows in the release after that with
  `urdr.WithFormerList`. Leave `WithSameRowsAsState` until the state changes
  again. Removing it makes the rows of the list again.
  A stream that gets its first snapshots, or has none any more, needs nothing: its
  rows are taken to be the same and compared.
- **An upcaster** needs [an operation](API.md#emission-contract). Only one of the
  releases can store events at a time. If a stream has an upcaster that stays as it
  is and gets a new event, both releases run, but their commands can disturb each
  other as above.

A release does not start if commands of a release of the last 24 hours decide on
the list too, and neither makes the rows of both: `urdr.Run` and
`ops.PrepareLists` fail with `FailedPrecondition`. This is so when you leave
`former` or `WithSameRowsAsState` out, too early or at all, or skip a release.
Once no process of the other release runs, call `ops.RetireLists` with the code of
the new one. It removes all versions that this code does not have.
`ops.CheckEmission` reports it before you deploy. A refused release leaves
nothing that keeps the former one from starting.

**When the rows are not the same.** The new release cannot know whether what
`WithSameRowsAsState` says is right, so it compares. While it makes its rows of
the stored events, it compares each stream with the row that the former release
has stored. Before a later process starts to serve, it does the same for the
streams that the former release has changed since. A difference stops the start
with `FailedPrecondition` and names a stream. That release goes on, and no row
of it has been replaced before the first process serves. To find out which side
is wrong, run `ops.CheckLists` with the code of the former release:

- It reports nothing: the new release makes other rows. Stop it and call
  `ops.RetireLists` with the code of the former release, which removes what the new
  one has left. Then start the corrected one.
- It reports the stream, too: the stored rows were wrong before, because a function
  or `Apply` was changed without another version of the list. Repair them first
  with a release that changes only `urdr.WithListVersion` and keeps the former
  list (`urdr.WithFormerList`). Then change the state.

A difference that no stored event shows cannot be found at the start. When a later
event shows it, a running App of either release logs an error, and `ops.CheckLists`
reports it. Until then the former release may have decided on wrong rows. If the new
release is right, finish the deployment and call `ops.RetireLists` with its code. If
it is wrong, stop it and make the same call, and right after it another one with the
code of the former release. Together they remove all rows that the wrong release has
made. The former release makes its own again, and until that is done its commands
that decide on them are `Unavailable`. Then start the corrected release.

A row that is outdated at the start cannot be compared either. The process logs
how many there were.

**Commands before the start.** A process that sends commands without `urdr.Run`,
such as a job, does not make the rows of the former release before the ones of its
own are there. It leaves them outdated, and the former release makes them again.
Call `ops.PrepareLists` in it first if it sends many.

A process of the former release can start again at any time, and you can go back
to that release as it was. Both decide on the version that both make.

**A changed rule.** Each release obeys its own while both run. After you lower a
limit from five to three, the former release still accepts a fourth. If that
must not happen, stop the former release first. Rows that already break a new
rule stay. Only the next command is refused.

#### Handing a View or an Action over

A release that registers a View or an Action in another way takes it over with
`ops.WithReplace` or `ops.WithSplit` on
[an operation](API.md#handing-a-group-over). The steps above stay the same.

1. Deploy the new release next to the old one. Its groups stand by, and
   `urdr.stopped` is 1 for them. Do not run `Migrate` of the new release yet,
   which fails.
2. Run the operation. `Complete` stops the groups of the old release, waits for
   its workers and activates the new ones. A crashed worker delays it until its
   lease of 10 seconds is over.
3. Run `Migrate` of the new release. Its processes that stand by start the
   groups within a second or two. Stop the old release. Its workers have
   stopped taking events by then.

Between the freeze and the activation nobody works on these groups. If the
process that runs `Complete` stops there, they stand still and `urdr.lag`
grows. Run the same code with the same ID, or abort. Both work from any process
and after a restore, which the operation survives.

To go back, run an operation with `ops.WithReplace` from the old release, with a new
ID. If the new release has required work that the old one does not know, the
new release has to handle what is stored, so keep it running. Afterwards
commands that store such an event fail with `Unavailable` until a release with
the handler takes the group over again, or an operation ends the work with
`ops.WithEndedProcessing`. A split cannot be undone this way, because a processing ID
cannot go back into the group that it came from. To go back to the former code
then, release it with both groups.

Skips of failed events are refused with `FailedPrecondition` while the groups
stand still. Skip before the operation or after it. Handlers that share timers
with `WithTimersOf` cannot be split into two Actions. `ops.BeginEmissionChange` says
which ones and closes nothing. A switch of a View and a handover exclude each
other, so finish or abort one before you begin the other.

| `Complete` waits and says | What to do |
| --- | --- |
| A worker still has a grant | It is in a handler. Wait, or stop that process. Its lease ends 10 seconds later at most |
| A View or an Action has sent a request without a known outcome | The old release has to find out, so leave it running and repair the [destination](#tracked-action-sends) |
| A View or an Action has not handled the events before the change | Work of theirs ends, or its events are converted in another way. Repair or resume the old group |
| An operator omits an event of a View | Repeat [the skip](#operator-skips-for-tracked-views) in the old release with the same ID until it has a result |
| A View or an Action has a parked stream, and its new registration keeps the order of the shard | Repair the failure in the old release |

If `Complete` or `ops.AbortEmissionChange` returns `DataLoss` and names a View or an
Action that changes hands, neither can go on before the record is
[repaired](#repairing-the-records-of-a-subscriber).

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
   operation begins. `ops.ReadStatus` shows how far behind it is.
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
| The change must not go on | `ops.AbortEmissionChange` with the ID, from either release. The old contract is active again |
| `Complete` does not end, or ends with `DeadlineExceeded` or `Canceled` and names a View or an Action | That one has not handled the events before the change, or it has a parked stream, which can also be for a later event. The error has its failure, if there is one. If the failure is that events are closed, abort as described above. Otherwise repair it |
| `Complete` ends with `DeadlineExceeded` or `Canceled` and says that the Cell did not answer the last call | The context ended, or the server ended the call for a deadline of its own. The error adds the last answer and its age. What it names may be over by now. Run the same code with the same ID |
| `ops.BeginEmissionChange` or `Complete` returns `DataLoss` naming a View or an Action | The error ends with the names of its damaged records. [Repair those](#repairing-the-records-of-a-subscriber) and no others, also a lane without events, or abort the change |
| `Complete` returns `AlreadyExists` | Two streams claim one value under the new rule. The operation is aborted. Change the data or the rule and use a new ID |
| `Complete` returns `FailedPrecondition` naming a stored event | This release does not know the event and cannot tell what it claims. The operation is aborted. Use a release that knows the case, and a new ID |
| Commands or `Migrate` return `DataLoss` naming an emission record, or another version of the contract | A record of the contract is lost or damaged. Nothing wrong is stored meanwhile. Stop the writers and restore all records and control records of one backup together with the log |
| `ops.BeginEmissionChange` returns `FailedPrecondition` naming another operation | The Cell runs one at a time. Complete or abort that one |
| `ops.BeginEmissionChange` returns `FailedPrecondition` for the change itself | An event union cannot change, a stored case cannot change its number or name, and required processing moves only with [its group](#handing-a-view-or-an-action-over). A release that changes a claim rule has to register every stream type that claims in the namespace, with all of its cases. Nothing was closed |

An ID belongs to its change for good. The rebuilt claims
replace the old ones, which the Cell removes after the activation. If the
process stops before that, some unused keys remain. They have no effect.

**Going back.** After activation, going back to the old rules is another
operation with a new ID. The old release can start it only if it knows every
event case of the stream types whose upcaster or claim rules change. If the new
release has added a case to one of them, `ops.BeginEmissionChange` of the old
release returns `FailedPrecondition` and closes nothing, also when no such event
is stored: the old release cannot tell what these events hold or how to
convert them. The new contract stays active, and the old release cannot store
events of that stream type. To go back then, build a release that has the old
rules and the new cases, and start the operation from it. When you plan a change
that you may have to take back, add event cases in a release of their own,
before or after it.

A new stream type cannot be added while an operation runs. A process that
registers one gets `Unavailable` for it until the operation ends.

### Changing what a relay publishes

The handlers of a View or an Action are part of its registration, so a release
that changes them has to [hand the group over](#handing-a-view-or-an-action-over)
or use a new name. A relay has no such registration. Processes that run one
relay name must publish the same events. An older process passes an event that
it does not publish, and `Await` shows nothing unusual. `Run` logs `another
release of this relay publishes different events` when it finds such a process at
the same handler version. When a release changes what a relay publishes under the
same name, raise `urdr.WithHandlerVersion`:

1. Deploy the release with the higher number as usual. `Migrate` raises the
   version of every relay the App registers, whatever `Only` selects.
   `urdr.Run` migrates before it serves, so the new workers get the events that
   the new release writes.
2. If the API and the relays run as
   [separate deployments](API.md#running-background-work-in-its-own-processes),
   register the relay with the same version in both, or deploy the
   relays first.
   When the API raises the version first, events wait for the new workers.

During the rollout only new processes deliver. Older ones log a warning
and stay idle, so plan for the lower capacity. If the new release fails to
start after `Migrate`, the relay's events wait and `Behind` grows.

To roll back, replace every process of the new release, then run
`urdr handler-version <relay> <old version>`. Use 0 for a release without
the option. A process of the new release that starts afterwards raises the
version again. Events wait until the command runs. The new release may
already have acknowledged some events, and those are not delivered again.

A new version does not deliver events acknowledged earlier. To publish them,
use a relay with a new name.

The warning compares which events each release publishes, by stream type and
case. It cannot see a change inside a translation. Each process records what it
publishes when it starts and every ten minutes, and compares it with
releases recorded in the last eleven minutes, so a release that stopped
just before also causes a warning. It never blocks a process or an event,
and events passed before it was logged stay passed.

### Moving a stream to its own relay

A stream that needs its own retries or pace can leave a relay without
missing events:

```go
outbox := urdr.NewRelay(app, "outbox", broker, urdr.WithHandlerVersion(2)) // was 1
audit := urdr.NewRelay(app, "audit", broker, urdr.WithStart(urdr.FromRelay("outbox")))
```

`Migrate` copies the position of `outbox`, then raises its version. The new
relay can repeat events that `outbox` was publishing at that moment, or
acknowledged between the two. Without a new version, the old release
repeats events until it stops.

An event that `outbox` has passed is not published again, and neither is one
that an operator or `WithGiveUpAfter` skipped, even if `outbox` has not
passed it yet.

`Migrate` fails with `FailedPrecondition` if the named relay has never
started and the log has events. The other subscribers of the App have their
place then, and running it again goes on from there. `Migrate` and `Run`
order the copy and the version only within the relays they start. If
`outbox` runs in another process than `audit`, run `Migrate` with both
registered before you start the release, or `outbox` can move on first
and `audit` misses those events. The order of events between the two
relays is no longer kept. Merging two relays has no such step, because
their positions differ.

`Run` raises no version until every copy is made. If another relay it
starts waits for a source that has not started, the old release of
`outbox` keeps publishing events that `audit`, already placed, gets too.
The overlap grows with the wait. To keep it short, start the sources first
and run `App.Migrate` with both relays registered just before the release.
Once it raises the version, `outbox` publishes nothing until the new release
runs.

### Deleting a stream through a Cell

Run `App.Migrate` to start each App's groups before allowing deletions.
`Stream.Delete` checks all subscribers with progress on the stream's shard,
including paused subscribers and names left by older releases. It also
checks groups registered in the calling App even if they have never
started. Pausing or resuming another App's group before its first start
leaves its starting position undecided, so it does not block deletion.
An external reader with only a subscription cursor has no stored progress
to check.
During an upgrade, update all direct writers that delete streams and all
Cell servers before relying on this check. An old implementation can
still delete events after checking only the calling App's groups.

`FailedPrecondition` lists up to five unread subscribers in name order
after exclusions and counts any others. Resume paused subscribers and
let them catch up. For a group, use `Await` with the token of the last
command on the stream before retrying. Even a group that handles other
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
PostgreSQL and memory may scan entries for other shards. Normal appends
and deliveries do no extra work for this check. On PostgreSQL, a busy shard
can cause deletion retries as workers advance.

On PostgreSQL, the effect on other work depends on whether the deletion
conflicts with it:

| | First attempt | After a conflict |
| --- | --- | --- |
| Commands with events, on every shard | Go on. Those on the stream itself can wait, and those that also read another stream or decide on a list wait while it commits | Wait until the attempt ends |
| Grants, acknowledgements, skips and pauses, on every shard | Go on. Those that change a parked lane of the stream wait | Wait until the attempt ends |
| Steps, schedules, new subscribers and other Cell state, on every shard | Go on | Wait until the attempt ends |
| Commands without events, such as rejections | Go on until the stream is removed, and wait while the deletion commits | The same |
| Queries and other reads | Go on | Go on |

After a conflict, the deletion locks `urdr_grants`, `urdr_cell_state` and
`urdr_streams`. It first waits for the transactions that already write them,
and other writers wait behind it. It then usually takes some milliseconds.
Uncollected steps on the shard make it longer.

Two limits bound how long an attempt holds up other work. They apply to the
transactions of the deletion only, and a shorter limit that you set for the
database user stays in force:

- `lock_timeout` is at most 300 ms after a conflict. It limits the wait for
  each table, not the deletion or the sum of its waits. `VACUUM`, `ANALYZE`
  and `CREATE INDEX CONCURRENTLY` on these tables also hold the deletion up,
  and so does a transaction of your own that changed them. When the time is
  over, the deletion lets the others pass and tries once without the locks
  before it asks for them again.
- `idle_in_transaction_session_timeout` is at most 2 s in every attempt.
  PostgreSQL ends the transaction if the process that deletes is lost, even
  when nothing closes its connection. Until then, a subscriber on which the
  stream is parked can get nothing from that shard, and if
  the process is lost while it commits, commands that only read something wait
  too. A process that stops for longer than this during a deletion gets `Unavailable`.

Do not run deletions during maintenance on these tables. A deletion that keeps
conflicting with other work can ask for the locks and give up several times, and
the writers of all shards wait each time. If you set a `lock_timeout` for your
application, it can end the wait of a command behind the deletion, and the
command returns `Unavailable`. Such a command changed nothing, but urdr does not
retry it. Send it again with the same command ID.

A deletion makes at most 20 attempts and then returns `Unavailable`. The
message `stream not deleted` means that it could not get the locks and changed
nothing: repeat it after the maintenance. Another `Unavailable` or a
cancelled call can also come after a commit. It is safe to repeat the
deletion in every case.

To erase many streams, call `Delete` for one after the other and leave pauses
between them. The deletions of one process take turns. Those of several processes
conflict with each other, and each conflict makes the writers of all shards wait. Watch the latency
of commands and `Behind` while you do it, and prefer quiet hours.

The entries of skipped events stay in `urdr requests`. Command outcomes
retain their normal expiration policy. The deletion mark keeps the type and ID
of the stream for good, so that nobody can use the ID again. An outcome names its
stream too, and one of a command on two streams names both, even when only one of
them was deleted.

On FoundationDB, a deletion does not wait for workers, and they do not wait
for it. Only new events on the stream itself, new subscribers and other
deletions on the shard can delay it. A stream that takes commands without a
pause can use up the five seconds of a transaction. The deletion then ends
with `Unavailable`, which does not tell whether the stream is already hidden.
Stop those commands and repeat the deletion.

FoundationDB hides the stream and releases claims before cleaning up
the log. If a timeout interrupts a deletion, repeat it with the same
ID to finish cleanup. A subsequent deletion on that shard also resumes
the sweep. A large backlog of uncollected steps or a long history can
extend cleanup. Deletion cannot retract events already delivered to an
application or erase copies in its read models, caches or backups.

### Reconciling a prepared command after deletion

Keep the exact prepared request, including its original deadline. An
authorized `Lookup` can confirm the decision after either stream is erased,
even after collection of the ordinary outcome. A missing proof cannot
establish rejection. Stop and reconcile independently if the Cell has lost
evidence in a restore. Repeating a command under a new ID can repeat the work.

Account for one permanent record per prepared decision, including rejections.
The Cell writes it in the outcome transaction. The key is a 32-byte digest
and the value is 41 or 49 bytes before database overhead. Shortening outcome
retention does not remove these records. PostgreSQL schema 53 requires a
new database. FoundationDB layout 57 requires a new domain and source.

### Erasing a stream from tracked Views

`Stream.Delete` refuses a stream that a [tracked View](API.md#tracked-views)
applies, because it would leave the rows of the View. Use
[`ops.BeginErasure`](API.md#erasing-a-stream) in an App that has the Views.
`urdr erasures` lists the operations that have not ended:

| Column | Meaning |
| --- | --- |
| `STAGE` | `preparing` can still be aborted. `decided` can only be completed. `aborting` was interrupted: call `Abort` again. |
| `ERASES_FROM` | `cell` alone, or also the tracked Views, with `(done)` behind those that have erased. A copy that urdr does not know, such as a table of an untracked View, never shows here. |
| `LEDGER` | Whether a restore would know of the erasure. |

- The stream takes no commands while the operation is open, so do not leave one.
  After a crash, call `Complete` or `Abort` for each of `ops.ListErasures`.
- `Complete` logs whom it waits for. A paused or failing subscriber holds it back,
  as it holds back a deletion. Resume it, or abort and begin with
  `WithIgnoredSubscribers`.
- An `Action` that sends a command to the stream itself cannot finish while the
  stream is closed, and `Complete` waits for it forever. Abort, let it finish, and
  begin again with a new ID.
- A [scheduled command](API.md#timers-and-reservations) that targets the stream, or
  that one of its events scheduled, holds the decision back until it ended. The
  log names it. Cancel it, or give up on it if its firing is committed. To let it
  run, abort. `Stream.Delete` refuses such a stream too.
- A send without a recorded outcome for an event of the stream holds the decision
  back, also one of an ignored subscriber. [Reconcile it](#reconcile-a-send-of-a-paused-action),
  or abort.
- A View that no running App has any more still takes part, because its tables can
  hold the stream. Run an App that has it and its `OnErase`.
- If the application's database has lost the generation that the Cell serves, the
  erasure cannot be decided. Abort it and rebuild the View first.
- A View with `WithRebuildAfterErase` answers no queries from the erasure until
  its rebuild. Plan both together. You can erase more streams before the rebuild.
  Commands on other streams go on. If an `Action` still has an event of the
  stream to erase that needs the View, the log says so, and `Complete` cannot
  succeed: abort, rebuild the View and erase the stream then. A new generation
  cannot start or become public while an erasure runs.
- After the decision the events of the stream no longer show in the event log,
  although they are there until every View has erased its rows.

### Steps after a deletion

A deletion erases the steps recorded for the stream. A worker of an ignored
subscriber can still hold an event of it, and so can any worker whose lease ran
out. Its handler goes on and can finish another step. The Cell does not store
that step, and the handler gets its result without noticing. So no step of the
stream is left once the deletion has succeeded, even if the handler then fails
or its process stops. The side effect of the step has still happened.

Workers that record steps of the stream without a pause do not hold back its
deletion. On PostgreSQL they can make it conflict, and the next attempt then
keeps them out as described [above](#deleting-a-stream-through-a-cell).

On FoundationDB, steps can remain after an interrupted deletion until it is
repeated. That includes a deletion that a restore refused, and one that a backup
has only in part. Repeat it in a process that opened the restored domain.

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

Views, Actions and relays deliver events **at least once**. Use:
- **`a.Effect(name)`** (derived from the event's position, the processing ID and
  the name) to make external API calls idempotent across retries and backup
  restores. After a restore, a new event in the place of a removed one has
  another key.
- **`urdr.Step`** to checkpoint each external side effect's result under
  `(position, processing ID, step name)` so a partial failure does not repeat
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
databases and backups together. Do not clear those markers.

### PostgreSQL schema version

This version needs schema 53 and refuses a database of any other schema
version without changing it. The positions that earlier versions stored, in
`caused_by`, steps and failures, are written another way, and there is no
conversion. Start with a new database. Keep the old database with the version
that wrote it. FoundationDB refuses a domain of another layout the same way.

### What a backup holds

Back up urdr's entire PostgreSQL database as one consistent snapshot.
Back up each application index with its receipts or rebuild it from
retained history. Restoring only a destination can leave the live checkpoint
ahead of its data.

| Table | What it keeps |
| --- | --- |
| `urdr_meta` | Database configuration including source ID, current and past epochs, the key that signs command tokens, shard count and schema version |
| `urdr_shards` | Per-shard latest `seq` (`0..N-1`) |
| `urdr_streams` | Per-stream latest version and update time |
| `urdr_events` | All events, indexed by `(shard, stream_type, stream_id, version)` and `(shard, seq)` |
| `urdr_commands` | Command deduplication outcomes, immutable request hashes and when each outcome may be forgotten |
| `urdr_decision_proofs` | Permanent fingerprints and decisions for reconciling a prepared command after erasure |
| `urdr_grants` | Subscriber checkpoints, control generations, failure flags, counts of parked streams, retry times and active grants |
| `urdr_cell_state` | Versioned steps, timers and due indexes, failures, parked streams, requests and registry |
| `urdr_unique` | Cross-stream claims and the generation of each claim |
| `urdr_unique_generation` | Current generations, stream-wide invalidations and pending cleanup |
| `urdr_emission` | Per-shard epoch and version of the [emission contract](API.md#emission-contract) |
| `urdr_emission_records` | The versions of the contract and its operations |
| `urdr_deletions` | Per-shard control rows by which a deletion conflicts with commands that only read a stream |
| `urdr_deleted`, `urdr_snapshots` | Deleted stream tombstones and snapshots |

### PostgreSQL backups

Back up the entire database with `pg_dump`, or use PostgreSQL physical backups
and WAL archiving for point-in-time recovery. Include schema, data, and sequence
state; a table-by-table export taken at different times is not sufficient.
Follow the PostgreSQL backup tool's restore instructions as step 2 of the next
section.

### Restoring an earlier state

A restored database looks like the original at an earlier time. If an App
simply opens it, a new event can take the place of one that the restore
removed. The [`recovery`](../recovery/recovery.go) package starts a new epoch
first. It works for PostgreSQL and FoundationDB. The source stays the same.

An event keeps its ID through every restore, because the ID holds the epoch in
which the event was committed. Only new events get the new epoch. Two restores
of the same backup therefore never give two events one ID, as long as each
restore gets an epoch that was never used before.

A request [prepared](API.md#sending-a-command-again) before the restore can
recover a retained decision. Otherwise it fails with `OUTCOME_UNKNOWN`.
Give clients using a fixed contract the new epoch after reconciling their
earlier requests.

Follow the steps for every restore of an event database, also for a failover
that lost the last commits.

1. **Stop everything.** Stop every App, `cluster.Handler` and console that uses
   the database, and revoke their database access. Until step 3 has finished,
   nothing can tell a restored database from the original. A process that opens
   or writes to it before then undoes the guarantee. Never let two copies with
   the same source run.
2. **Restore** the whole database, or the whole domain on
   [FoundationDB](#restoring-a-foundationdb-domain). Do not combine tables or
   ranges from different times.
3. **Isolate** the restored database. Choose an epoch with `recovery.NewEpoch`
   and record it outside the database. Every recovery host must use the
   same `recovery.EpochRegistry` for this source. It reserves the name before
   the database changes. Repeat an interrupted call with the same name.
   Only a database already in that isolation can finish it. If the registry
   spent the name before the database changed, repeat with a fresh name.
   Never change the registry to get past a refusal.
   `Isolate` records where the old epoch ends on each shard, revokes all
   grants and pauses all subscribers. From then on the database refuses every
   process that opened it before, and no App can open it.
4. **Reconcile** the erasures, if the application records them in a
   [ledger](#erasures-after-a-restore).
5. **Inspect** it. The report has the number of events, the subscribers, the
   held schedules and the problems found in the log, streams, outcomes,
   progress and the records of the [emission contract](API.md#emission-contract).
   `Resume` refuses a database with problems. Repair it, or restore
   another backup and start again with a new epoch.
6. **Answer the questions** of the report from records outside the database.
   urdr cannot answer them and does not keep such records. It stores the answers
   that `Resume` gets, but it does not check that they are true.

   | Question | What to find out |
   | --- | --- |
   | `deletions` | Which streams were deleted after the backup and are not in the ledger that step 4 took in? They are back. See [below](#erasures-after-a-restore). |
   | `decisions` | Which skips, pauses, handler versions and other decisions of operators were made after the backup? |
   | `sends` | What was sent to other systems after the backup, also for events that are gone? Ask the receivers. A missing step in the database does not prove that nothing was sent. |
   | `schedules` | Which scheduled commands were added, ran or were canceled after the backup? |
   | `read-models` | Were the read models and other databases restored to the same time? Rebuild the others. A read model that saw removed events must not be reused. Close the databases of [tracked Views](#restoring-the-cell-under-tracked-views) before you answer. |

   A stream that was deleted after the backup can be read as soon as the
   database is open. Delete it before, with step 4.
   If the report names a ledger in `TimerLedger`, compare the scheduled commands
   with it: put the result of `recovery.ReviewTimers` into `Approval.Timers`.
   `Resume` refuses to go on without this, and also when the ledger and the
   database [contradict each other](#the-ledger-of-scheduled-commands).
7. **Resume** with the operator's name, the digest of the report and an answer
   to each question. The database keeps the approval. `Resume` inspects again
   and refuses when the storage changed since the report. If you cannot answer
   a question, leave the database isolated. Once the approval checks pass,
   the registry consumes the right to open that epoch. After an ambiguous
   result, repeat the exact approval. If the database already opened, it
   confirms the approval. If it stayed isolated but the registry consumed
   the right, isolate in a new epoch and repeat all the checks.
8. **Start the Apps** with new database credentials. Commands work again. Every
   subscriber stays paused, also one whose name the backup does not have.
   Resume them one by one, each after you compared its receipts and external
   effects with the log. First the ones that only write read models, then the
   ones that send.

```go
epochs := recovery.EpochDirectory("/mnt/recovery/shop-epochs")
storage, err := postgres.OpenRecovery(ctx, url, epochs) // Or foundationdb.OpenRecovery.
if err != nil {
	return err
}
defer storage.Close()
if err := storage.Isolate(ctx, epoch); err != nil {
	return err
}
report, err := storage.Inspect(ctx)
if err != nil {
	return err
}
// Only if the application uses ops.RecordTimers.
ledger := recovery.TimerDirectory("/srv/urdr/timers")
review, findings, err := recovery.ReviewTimers(ctx, storage, ledger)
```

Provision a private directory on independent durable storage before first
use. `EpochDirectory` needs atomic directory creation and directory sync.
Keep all entries permanently. Do not replace the directory with an empty
one or restore it with the Cell. If its history is missing, stop recovery.
If these filesystem guarantees are unavailable, implement `EpochRegistry`
with conditional, durable writes on a separate service. Its calls must
be independent of the Cell, which may be locked during approval. The
registry only tracks epochs. The answers to the recovery questions need
their own evidence.

The [example](../recovery/example_test.go) shows the approval too. Nothing
resumes by itself. The steps cover one event database. urdr does not coordinate
them with other databases or with the systems that received effects.

#### Erasures after a restore

A backup from before an erasure still has the stream. An App with
[`WithErasureLedger`](API.md#erasing-a-stream) keeps the later history in a
`recovery.ErasureLedger`, for example in a directory on independent durable
storage as for the epochs. Never restore the ledger with a backup and never
remove an entry. If it is lost, keep a restored database isolated.

`Reconcile` compares the ledger with the isolated database:

| Ledger | Isolated database | What happens |
| --- | --- | --- |
| `decided` | anything but aborted | The stream is erased again. No subscriber is asked. Its scheduled commands and unresolved sends in the backup end, because they had ended before the erasure. |
| `aborted` | anything but decided | The stream is open. |
| `preparing` | decided, or aborting | The ledger gets that result, and the database follows. |
| `preparing` | anything else | Nobody knows. `Inspect` reports a problem and `Resume` refuses. |
| nothing | decided or erased | `Reconcile` refuses the ledger. It is an old copy or the one of another Cell. |
| the opposite | decided, erased or aborted | `Reconcile` refuses the ledger. |

The Cell does not keep the name of every erasure. It names enough of them to tell
that a ledger is an earlier copy, also when several erasures ran at once. It does
not notice when somebody removed an older entry. Such a stream stays erased in
the Cell, but a View restored from before that erasure keeps it.

Nothing was erased from a View before the ledger says `decided`. So for an
unknown one you may choose either result. Ask whoever requested the erasure,
record the result with `FinishErasure` and call `Reconcile` again:

```go
ledger := recovery.ErasureDirectory("/mnt/recovery/shop-erasures")
if err := storage.Reconcile(ctx, ledger); err != nil {
	return err
}
report, err := storage.Inspect(ctx)
```

To repeat a deletion that no ledger has, for example one by `Stream.Delete`, add
it with `PrepareErasure` and `FinishErasure` under a new operation ID and the
epoch before the restore. Then call `Reconcile`. From then on the Cell takes
erasures with a ledger only.

A backup from before the first erasure does not know that there is a ledger, so
`Inspect` cannot ask for it. An App with `WithErasureLedger` finds that out:
`Migrate` fails and `Run` starts no worker until the database was isolated again
and reconciled.

The Views follow without an operator. When a tracked View registers in the new
epoch for the first time, it first erases from all its generations in the
application's database what the ledger says. It does not start without the ledger,
without `OnErase` for a stream type that was erased, or when `Reconcile` was
left out. The result of an erased event is final. Taking in the
omissions of an earlier epoch does not change it.

If only the application's database goes back, the Cell does not notice. Stop the
processes that use the database, restore it, and call `ops.ReapplyErasures` in an
App with these Views and the ledger before you start any other process. What it
erases again is only what the restored database does not know to be erased.

#### What the new epoch changes

What the new epoch does to things from before it:

| From before | Afterwards |
| --- | --- |
| Event positions, receipts and `caused_by` | Stay valid. A position of an event that the restore removed is refused with `InvalidArgument`. |
| [Command tokens](API.md#command-tokens) | Refused with `InvalidArgument`. |
| Cursors of subscriptions, watches and replays | Refused with `InvalidArgument`. `subscriber.Run` returns the error. |
| Grants | Revoked. |
| Command outcomes | Kept. A command sent again gets its first result and its old token. |
| The emission contract | Kept. A change that was running at the time of the backup is running again, and its events stay closed. Complete it with the same ID, or abort it. |
| Scheduled commands and timers | Held, also the ones that were firing. They do not run until an operator [decides about each](#scheduled-commands-after-a-restore). |
| Subscribers | Paused, at the checkpoint of the backup. |
| Generations of [tracked Views](#restoring-the-cell-under-tracked-views) | Closed with `FailedPrecondition`. Rebuild the Views as new generations. |
| Names that the backup does not have | Paused when they are first registered. |

#### Scheduled commands after a restore

The backup cannot show whether a scheduled command ran, was canceled or was
replaced after it was taken. `urdr scheduled` and the console list each one as
`held`. With a [ledger](#the-ledger-of-scheduled-commands), `urdr evidence` lists
each command from before the restore and what the ledger shows about it. This
includes reservations that the restore removed:

| Verdict | Meaning | What to do |
| --- | --- | --- |
| `unfired` | No attempt ran it, and nobody asked to cancel or replace it. | `urdr rebook <key> --evidence <text>`, or cancel it |
| `canceled` | It was canceled, replaced or given up, or that was requested. | `urdr unschedule <key>` |
| `decided` | It ran, or can never run. | `urdr rebook` closes a firing whose decision the backup has. Otherwise `urdr unschedule`, with `--give-up` for one that was firing. |
| `fired` | An attempt may have run it, and nothing tells how that ended. | Ask the receivers. Then close it as above, and schedule a new command if the work is still needed. |
| `unconfirmed` | The restored Cell does not have it, and nothing tells whether it ever did. | Ask the caller. The event of a timer sets it again when its subscriber handles it. |
| `missing` | It was scheduled without this ledger. | Ask the receivers, as for `fired`. |
| `conflict` | The ledger and the Cell contradict each other. | [Stop](#the-ledger-of-scheduled-commands). |

`rebook` starts a new operation in the current epoch and closes the old one. It
keeps the command, its streams and its time, so a command that is overdue runs
at once. It accepts only an `unfired` command, and checks that itself. It
follows the command through every earlier restore: a command that was rebooked
once and then ran stays closed, also when the same backup is restored again. The
old key never runs in the new epoch. The Cell stores the text and your name with
the request. If it still has the decision of a firing, the command ran, and
`rebook` only closes the firing and prints no key. Repeating `rebook` returns
the same new key.

A timer that the restore removed cannot be rebooked: its event schedules it when
its subscriber handles it again. Without a ledger nothing can be rebooked.
Cancel the held commands. A command that is held never runs, so you can also
leave it.

A caller keeps its `Reservation`. `Reserved` returns `ReservationRebooked` with
the epoch in which the reservation goes on. Set `Reservation.Epoch` to that one
to look up or cancel the rebooked command. A reservation without a record in
the restored database fails with `ReasonOutcomeUnknown`, and is never scheduled.

An event from before the restore can be handled again when its subscriber
resumes. A timer that it sets is held too, because an earlier delivery may have
set it, and the command may have run. A change that the restored Cell already
has stays as it is.

#### The ledger of scheduled commands

An application that opens its Cell with
[`ops.RecordTimers`](API.md#timers-and-reservations) writes every reservation,
cancellation, firing and rebooking to a ledger too. For `recovery.TimerDirectory`,
create a private directory at an absolute path that every process of the
application and every operator can reach. Its filesystem must support atomic
hard links and durable file and directory sync. A call returns only after the
sync, so the latency of the filesystem adds to every change of a timer.

- **Never restore it, and never delete from it.** Keep it outside every backup
  set that the Cell belongs to. A ledger that went back to an earlier state has
  forgotten firings, and a forgotten firing lets a command run twice.
- It keeps the requests of direct reservations. Protect it like the event
  database.
- If it is unavailable, no timer changes or fires until it is back. Everything
  else goes on.
- A crash between the ledger and the Cell leaves evidence of something that may
  not have happened. This only stops a rebooking. Repeating the call finishes it.

`ReviewTimers` finds a ledger that lost something by comparing it with what the
backup still knows. It cannot find a loss of facts from after the backup. When
it reports conflicts, `Resume` refuses. Look for the right ledger or repair it
from a newer copy. If it cannot be saved, set `Approval.DropTimerLedger` instead
of `Approval.Timers`. The Cell then opens without a ledger and never accepts that
one again. Nothing from before the restore can be rebooked any more. Start a new
ledger in a new directory.

A storage from before the restore can stay open by mistake. Its workers cannot
run a command that was rebooked, because only one of the two gets into the
ledger, and its cancellations of such a command are refused.

#### Subscribers after a restore

A subscriber that the backup does not know can still have sent something, and
urdr cannot tell it from one that is really new. In a database that was ever
restored, every subscriber therefore waits for its own resume:

| Case | After the restore |
| --- | --- |
| A new name, a renamed subscriber, or a copy with `FromRelay` | Paused, also when the source of the copy runs. Resume it by its own name, before or after its first start. |
| A resumed subscriber whose process restarts or whose lanes were cleared | Goes on. The resume is kept apart from the lanes. |
| Another restore | Paused again, with every name that has a checkpoint or was ever paused or resumed. |

A database that was never restored starts new subscribers at once, as before.

`urdr.BeforeRestore(err)` recognizes these refusals. A subscriber in another
application must decide where to start again. It keeps events that the restore
removed and has to compensate for them. Reading from the beginning is safe when
it deduplicates by position, because the kept events have the same ones.

A command whose outcome was lost runs again when a client repeats it. Before you
start the Apps, find the commands sent after the backup in records that the
restore did not change.

A change of the emission contract that waits for
[required processing](API.md#emission-contract) goes on only after you resumed
that View or Action.

#### Old processes and their work

A process with an old connection or remote client can neither write nor read
after `Isolate`, even if step 1 missed it. Each call checks the epoch in the
transaction or statement that does the work, so a query fails also when it finds
no new event for a state in memory. Commands, queries, handlers and changes of
the emission contract get `Aborted`. This is no business decision, so nothing
records it as one. `Check` and `/readyz` fail. Restart the process. The Cell
itself answers `FailedPrecondition` with the reason `DATABASE_RESTORED`, which
also reaches callers of the subscription and admin services. An App waiting
for a follower with `Await` returns `Aborted` with the same reason.

A command that is under way in an old process stores nothing in the restored
database. If an attempt before the restore lost its answer, the command may have
succeeded, and the backup may have it or not. The App cannot tell and does not
repeat it. When the caller sends it again with the same command ID to a new
process, it gets the saved outcome if the backup has one. Otherwise the command
is carried out.

A handler from before the restore can also use another App, which was opened
after it in the same process. That App refuses the work with `Aborted` if it can
tell where it comes from: commands, timers, steps, `ScheduleAt` and
`Unschedule`. It knows it through the context of the handler, and for `Send`,
`SendAccepted`, `Schedule` and `Step` also through the event that
is passed to them. It cannot know it in these cases:

- A handler calls `Execute` or `ScheduleAt` with a context that does not come
  from its own.
- A handler hands its input to another process, or to a goroutine with another
  context.
- A caller read the input before the restore, also through `Replay`.

The App carries out such work in the restored database. Pass the context on, and
stop all processes before the restore. Then no handler from before is left, and
only callers outside can still have input from before.

An old process can receive a token, cursor or position that a new one issued,
for example through a load balancer. The old process returns
`DATABASE_RESTORED`. The token or cursor may still be valid.
`subscriber.Run` keeps its cursor and tries again. A caller of `Await`
should do the same with its token.

On PostgreSQL, `Isolate` waits for transactions that are already writing.
Later writers wait behind it. Each write either commits in the old epoch
or fails. A [deletion](#deleting-a-stream-through-a-cell) that encountered
a conflict before `Isolate` and retries after it fails and removes nothing.

A background poll can sometimes answer without consulting the database.
An old process can keep reporting no work during the intervals below.

| Poll | How long |
| --- | --- |
| Due timers and released claims on FoundationDB, while the process waits for a watch | Until FoundationDB reports the change that `Isolate` makes. That normally takes milliseconds, but nothing limits it, for example while the process has no connection. |
| Due timers on FoundationDB, while another worker with the same commands has the lease of the shard | Until the lease that the process knows of ends, at most 3 seconds. |
| Released claims on PostgreSQL | At most 30 seconds after the last poll that asked the database. |

Such an answer does no work. The process must claim a timer or sweep a claim in a
transaction, and that is refused.

After discovery, `urdr.Connect` also sends `Urdr-Cell-Source`, a fingerprint of
the log it opened. Forward it unchanged. A mismatch returns `SOURCE_MISMATCH`
before checking the epoch, and `/readyz` returns 421. The fingerprint identifies
the destination and does not authenticate the caller.

A client of `cluster.Handler` names its epoch in the header `Urdr-Cell-Epoch`.
The server refuses a request without it with `FailedPrecondition`, because it
cannot tell when that client connected. Only `DescribeCell`, which tells the
epoch, and probes of `/readyz` work without it or with an empty one. A proxy must
pass it on unchanged. The server refuses every request with several values, in
one line or more and also when they are equal, because it cannot tell which one
is from the client. `/readyz` answers those with status 400.

### Checking a restored database

`Inspect` compares the events, shard counters, stream heads, outcomes, deletion
marks and checkpoints with each other. An outcome whose events are gone is damage
unless the stream has a deletion mark. An outcome of two streams is checked
against both. It also reports data on shards that the database does not have and
the contract of a View or an Action that is damaged, lost or not the one that its
lanes belong to. On FoundationDB it reports a damaged start record and a key that
names no subscriber too. `Resume` refuses a database with any of these problems.
Restore the contract from another backup, because it never changes.

`Inspect` cannot find what the backup itself does not have. It knows that a
contract is lost from the lanes and, on PostgreSQL, from the processing IDs of an
Action in `urdr_processors` or, on FoundationDB, from the start record. Without
any of these, the subscriber looks like one that never started. Lanes that are
lost are no problem by themselves. The next start chooses their position again and
discards the failures, parked streams and skips that belong to the former one. The
other lanes stay as they are. With `FromRelay`, a lost lane takes the position
that the other relay has now, with the streams it has parked and the skips it
has not reached. The start is refused with `FailedPrecondition` while that relay
has no position on the shard or is not the one that the App registers.

`Isolate` also finishes when it cannot read what a subscriber was told last. It
replaces a damaged marker with one that says paused, so nothing runs because of
the damage, and `Inspect` does not report it. It does the same for a lost marker
when the lanes of the subscriber show that there was one. Failures from before
then do not count, and those after the resume do. The handler version comes from
the lanes. If those were cleared as well, the next process that registers the
subscriber sets its own version, so start the right release first.

Outside a restore, a damaged marker still fails the calls that read it. After a
marker was lost there, the subscriber goes on, but its failures are not listed and
`WithGiveUpAfter` does not end them until an operator pauses and resumes it.

After `Resume`, check group lag in the console or with
`urdr status`, and resend a command ID known to be in the backup. It must return
its recorded result without a new event.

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
its due index commit together on the shard selected by the timer name. A step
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
boundary. There is no combined cross-cell admin console in this release. Group
failures, pauses, retries, and step results expose remote work through existing
operational APIs and telemetry. Inspect the destination as well as the source.
`urdr pending-sends` lists the sends without a decision.

Remote delivery is at least once. Keep destination command outcomes for the entire
supported outage/replay period (the destination store's `WithOutcomeRetention` must reflect this).
The destination cannot see how far the Action of another application is.
A destination that forgets outcomes decides a request only until the deadline
that its contract gave when the request was prepared. A retry after that fails
with `RESEND_UNDECIDED` for one minute and with `RESEND_EXPIRED` after it,
unless the outcome is still there.

A recorded request names the destination's epoch and target rules. After a
restore of the destination or a change of its rules, the send keeps failing with
`OUTCOME_UNKNOWN` or `TARGET_RULES_CHANGED`. Compare both sides, and
[reconcile the send](#reconcile-a-send-of-a-paused-action). An event that was
not sent before the change is prepared for the new state and does not fail.
Drain or pause the Actions that send to a destination before you restore it or
change its target rules. With `WithRemoteContract` every attempt names the same
contract, and the destination refuses all of them after such a change. Before
you configure the new contract, resolve the events that failed.

HTTP authorization and service credentials belong to the configured typed
client.

### Tracked Action sends

`RemoteCommand.Send` and `SendItem` retain the prepared command, logical
destination, effect key and attempt in the source Cell. The record is on
the event's shard. It includes the request body and any item ID. It does
not store the response body. Restrict access to worker state and backups.

The request body goes from the Cell in the transaction that records the
destination's decision. A record of a few hundred bytes remains, with the
decision, the digest of the request and the item ID. With `WithOutcomeRetention`
it goes once the retention is over and the event is done, like the outcome of a
command that an Action sent. The event is done when every Action that has or had
the handler has passed it, and its stream is not parked. Without a retention, the
default, the record stays for good.

An erasure or a deletion of the stream needs a decision about its sends first. So
no request body remains in the Cell after it, unless somebody has
[cleared a halted lane](#recovering-from-an-isolated-subscriber-lane-halt) with an
undecided send. The small record goes as described above. Do not put personal data
in an item ID. Backups and a
[work ledger](#restore-action-work-from-a-ledger) keep the bodies that they have.

A record without a decision is never collected. One that
[RestoreWork](#restore-action-work-from-a-ledger) has put back has
[rules of its own](#records-that-a-restore-puts-back).

After a lost reply, restart with the same processing ID and authorization
scope. The worker asks for the recorded decision before
sending again. If the destination can no longer establish the outcome,
pause the Action and reconcile against independent records. A deadline
or missing result alone does not justify compensation. Do not skip or erase
an event while an attempt is unresolved. No Ack passes it, even on a retry of a
parked stream. Ignoring this subscriber during deletion cannot override an
outstanding send.

A release that sends something else, or nothing, finishes the recorded send
[with its own request](API.md#change-or-remove-a-remote-send). It waits if it
does not have the `RemoteCommand` of that destination. The error of the parked
stream and a warning then name the destination. Deploy a release that has the
constructor. Run `ops.CheckRemotes` before you leave one out. With a Cell behind
HTTP, upgrade its servers before the applications. An older server does not tell
a worker about the open sends that no handler makes now, and refuses to pass
their events.

Run `urdr pending-sends --limit 50` on the operator endpoint. Continue
with `--cursor` and the value printed after the page. Each row identifies
the subscriber, processing ID, effect, event, destination and latest
attempt. Use its key to reconcile with the destination. The timestamp
comes from the source server's clock. Start a new scan after a restore.
A send can finish or a new one can start between pages. To inventory an
unchanging set, stop workers first. A missing row proves neither delivery
nor rejection.

#### Reconcile a send of a paused Action

Normally the worker that gets the event again asks the destination and
records the answer. While the Action has to stay stopped, for example
after a restore, an operator can record it instead. Build a tool from the application's own registrations that opens
the source Cell and calls `ops.ReconcileSend` with each row of
`ListPendingSends`. Use the `RemoteCommand` and credentials that the Action
sends with, and name the operator with `urdr.WithActor`.

1. Pause the Action. After a restore it is already paused. If a grant
   issued before an ownership change has made a send during the freeze,
   the freeze itself supplies the stop. Fetch fresh evidence after each
   change of generation.
2. Wait until its workers returned their grants. A worker that still handles
   an event keeps its grant, and one that crashed loses it after about ten
   seconds. Until then the call fails with FailedPrecondition.
3. Call `ops.ReconcileSend` for each pending send. It asks the destination for the
   recorded decision, and the Cell stores it if the pause, the send and its
   last attempt are still the same. Repeat the call if the answer is lost.
4. Resume the Action or complete the handover. Its handler runs again,
   gets the recorded decisions
   and finishes the rest of the event. Only then is the event acknowledged.

| Error | Meaning |
| --- | --- |
| FailedPrecondition | The Action is running or a worker has a grant. The destination has not decided. The row belongs to another Action, destination or request. The Cell has another decision. The message says which. |
| Aborted | The Action was paused again or the attempt changed. List the sends again. |
| NotFound | The Cell has no record of the send, for example because a restore removed it. |

Reconciling never sends the command, passes the event or replaces a decision.
A destination without a decision leaves the send open, since a delayed
request can still arrive. When a refusal contradicts what the destination
says, leave the Action paused and find out why. `urdr requests` lists each
recorded reconciliation and its operator. With `--json` it includes the
command ID and the decision as evidence.

If the live destination replies with `RESEND_EXPIRED` and the deadline
including clock skew has passed, an operator identified by `WithActor` can
use `WithDecisionArchive` on the RemoteCommand. This also works during
isolation with `ops.ConfirmWork`. Use an independent, trusted copy of the
destination's committed decisions. Restrict access to it and authenticate
operators in the application. urdr checks the request identity and relies on
the archive for the truth of the outcome. A mismatched decision fails with
DataLoss. If the copy is missing, keep the send open. Never infer a rejection
from expiry or create a replacement command to resolve the entry.

The index stores one summary for each open tracked send and removes it
with the decision. A page reads at most one bounded range per shard visited.
It does not scan past decisions or fetch request bodies.

The Cell keeps a count of open sends per event in the subscriber's lane.
The first reservation and the final decision update this index in the same
transaction as the effect. The encoded index is limited to 48 KiB per lane.
When it fills, starting another send can return ResourceExhausted. Resolving
an existing attempt still frees space. Large IDs reduce the number of
positions that fit. A busy lane serializes these updates with grants and
acknowledgements. A lane with no pending sends needs no effect lookup on Ack.

After a source restore, the owner can still read a retained decision or
confirm an existing attempt by querying the destination. A missing entry
may have been lost with the backup. The Cell refuses new attempts for
events from before the restore. Keep those deliveries on hold until the
external work has been accounted for. `ops.ReconcileSend` resolves only an entry
that the Cell still has, and only by its last attempt there. Attempts after
the backup are not in that entry. Compare it with independent records first.

The Cell cannot refuse a release that sends a command of the App under the same
effect name instead. Without a ledger, nothing in the restored Cell shows that a
request had been sent. Do not start such a release until these deliveries are
reconciled. Restoring the work from a complete ledger puts the note of the send
back, and the command then does not run.

### Restore Action work from a ledger

#### Begin to record the work of a running Action

A new Action has its ledger from the start. An Action that already runs without
one gets it in a release that calls `ops.RecordWork` and hands the Action over with
`ops.WithReplace`. The change waits while a tracked send has no outcome, because
the ledger never saw its attempts. Let the former release finish the event, or
reconcile the send.

The change does not copy earlier work. If an event comes again, the ledger gets
the Step or decision that the Cell holds. A decision then has the number of its
attempt, without the attempts that nobody recorded.

Take a new backup after the change is complete, and keep it as the oldest one
that you can restore together with the ledger. A backup is usable with a ledger
if the contract of an Action in it names the ledger. `Report.Work` lists those
ledgers after `Isolate` and `Inspect`. The same holds for the first Action that
uses a new ledger.

An older backup does not know that the ledger exists. RestoreWork refuses such a
ledger with FailedPrecondition and imports nothing, since nothing in the Cell
shows that it belongs there. **Resume does not ask for it either.** Compare
`Report.Work` with your own list of ledgers before you approve a restore. If one
is missing, restore a backup from after the change. Without one, keep the Cell
closed and reconcile the work since the backup with its destinations.

An older backup can still list the ledger because another Action used it
already. Then the entries of the changed Action are `unregistered`, see below.
If a send was open in that backup, RestoreWork refuses its entry as a conflict.
Restore a backup from after the change.

#### Import the ledger

Fence all writers to the ledger before inspecting the isolated Cell. Check
that the evidence covers the whole rollback interval, including Actions
registered after the backup. A backup cannot tell you that a registration
or an entire chain of attempts is missing. If the inventory is incomplete,
keep the affected processing closed and reconcile with the business owner.

For each ledger in `Report.Work`, use the original shared directory. If an
attempt has no result, use the original remote command and authorization
scope to call `ops.ConfirmWork(ctx, remote, ledger, source, key)`. The key is the full
`ActionWork.Key` from `VisitWork`. The call checks every attempt in order
and looks up the request. It never executes it. An unknown answer, a gap
before an open attempt or conflicting evidence blocks recovery.

Then list what the ledger has and the backup has no place for:

```go
open, err := recovery.ReviewWork(ctx, storage, ledger)
```

| Gap | Meaning | What to do |
| --- | --- | --- |
| `event-lost` | The restore removed the event. No Action gets it again. | Find out what the destination did, and correct the business state if the event has to exist. A client that repeats the lost command makes a new event and a new send. |
| `unregistered` | No Action in the backup records this processing ID in the ledger. A release that registers it later gets the event again. | Check that the processing ID belongs to the release that you will deploy. If the send is open, call `ops.ConfirmWork` first. |

Record the result for each finding:

```go
err := recovery.ReconcileWork(ctx, ledger, finding, operator, evidence)
```

The verdict is a permanent entry of the ledger. It counts only while the
storage has that gap and the ledger has that same choice, attempt or decision.
After a further restore the verdict still holds, and nobody has to repeat it. Another
backup that has the event ignores it. A decision that arrives after the verdict
needs a new one. `ReconcileWork` then fails with `Aborted`, so review again.

A verdict never hides evidence. RestoreWork installs the decision or Step of an
unregistered Action, and its first delivery finds it instead of sending. An
open send can be closed by a verdict only if its event is lost. Check with the
destination before you do that: a delayed request can still arrive.

Call `recovery.RestoreWork(ctx, storage, epoch, operation, ledger)` while
isolated. Keep the same operation ID for retries. The first pass checks
the history, the gaps and the outcomes, and records a digest per key in
memory. It changes nothing if one of them is unexplained. The second checks
those digests and installs one key per transaction. No worker can use a
partial import. Inspect again and approve the new digest only when all
ledgers are complete. `Reconciled` in the report counts the entries that rest
on a verdict. Keep the ledger fenced until Resume finishes.

A replacement or split may put the processing ID in a different group in the
backup. For a settled decision or Step, recovery checks the original contract
in the ledger and the owner in the backup. Both must bind the same
processing ID and stream type to that ledger. The next owner can be the first
to copy the decision, if the ledger was unavailable
before the handover. The send still belongs to the owner and contract of its
first recorded attempt. An attempt still pending in the backup must match them.

#### Records that a restore puts back

RestoreWork goes through the whole ledger, so it also puts back records of sends
that the Cell had removed before the backup. With `WithOutcomeRetention`, the Cell
removes them again once their events are done, and the retention or an hour after
that, whichever is longer. Without a retention they stay for good, like the records
of all other sends. The rest of this section is about a Cell with one. The recovery
does not know the retention, so the first process that looks at a record after the
restore decides by its own.

Some of the records have to wait, because the Action that sent is not in the backup, or did
not have the handler there. It gets the event again when it is registered. So a
record waits unless the backup has the Action that sent, and that one has passed the
event, or has or had the handler.

The wait ends when an Action gets the handler that neither had it in the backup nor
had given it up there. The record then goes like any other, once that Action has
passed the event. An Action from the backup that runs again does not end the wait,
because it can pass the event without the handler.

Two limits remain:

- If no such Action comes, the records stay, for example when the Action from the
  backup keeps the handler for good. That is a few hundred bytes for each send that a
  later Action made between the backup and the failure. A record from before the
  backup can stay in the same way only if the Action that sent had no lanes there any
  more, or had handed the handler over in a split before it was done with the event.
  Records that stay delay nothing else.
- If another new Action takes the handler first and the retention is over after it has
  passed the event, an Action that starts from the beginning later sends again. That
  is the same in a Cell that was never restored.

Keep requests, Step results, decisions and verdicts private. Include the ledger
in your retention and erasure plan. A deleted event cannot become runnable by
importing a Step. If the backup contradicts the original contract, RestoreWork
fails. Restore another backup or keep the storage isolated.

### A stalled destination

Share one `urdr.Destination` per service in each process.
A connection failure or overload pauses pulls for 250 ms. Each consecutive
failed probe doubles the wait up to 10 seconds. Calls already running can
finish. The next probe admits one call. After a successful round, the
concurrency limit doubles up to the configured maximum. The attempt rate
still applies. An outage consumes no event retry allowance. An outstanding
grant is returned or its completed prefix acknowledged before waiting.

A process restart resets these counters. For a fleet budget, divide the
rate among processes or enforce it at the service. Account for client
retries and calls that continue after cancellation. Never repeat a payment
with an unknown result to test recovery. Query its status first.

Separate unrelated destinations into different Actions. Without a
destination limit, a failed handler can park enough streams to stall its shard.
External read-model updates must be idempotent and commit their consumed position
with their data where supported. They cannot use the event DB's transaction for
atomic cross-DB updates. Monitor replication lag before serving freshness-sensitive
queries. `Await` covers acknowledgement, including skips.

### Migrating from managed views and SQL projections

Replace single-stream reads with `StateAt` where the folded state suffices.
For an index or aggregate, register `Observe` or `ObserveBatch` on a **new**
View name. Old checkpoints can still exist in `urdr_followers`. Reusing
a name can skip history needed by the new destination.

1. Back up the event database and the old read models. Check that retained
   events cover the required history. Replay cannot recover deleted events.
2. Drain pending projection operations with the old workers before retiring
   them. Update clients and the console together. The projection rebuild
   and resume RPCs are gone.
3. Build a separate destination from history with the new group. Check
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

A database of an [earlier schema](#postgresql-schema-version) cannot be
served. No conversion tool is provided.

### Rebuilding an application-owned read model

For an offline rebuild, stop all writers to that read model and the
corresponding group on every process. Keep the source event log and
group checkpoints. Prepare an empty destination, including empty deduplication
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
resume the group and verify catch-up before serving fresh reads.

Live processing may repeat events in the replay range. Keep receipts with
the data they describe. Restoring the destination to an earlier point than
the group checkpoint requires replay even when the group shows no lag.
A new group name starts from history by default and can also build a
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
scheduled maintenance job), call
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
| `the contract of subscriber … does not belong to every lane` | Either side can be damaged. Compare the field `ContractID` of all lanes and of the start record. If they all have one value, restore the state entry of the contract from a backup of this subscriber and leave the lanes alone. If a single lane differs from the others and the start record, that lane is damaged. Handle it like a halted one, for its shard only. If you cannot tell, use a new name |
| `the state entry "generation/<subscriber>"` (FoundationDB) | Restore this entry of shard zero from a backup. It has the pause, the handler version and the generation, so take a backup in which these are the same as in the healthy lanes: `Paused`, `HandlerVersion` and `Epoch`. Then do step 5 |
| `the start record of subscriber …` (FoundationDB) | Follow [its procedure](#recovering-a-damaged-subscriber-start-record) |
| `the contract and the start record …` (FoundationDB) | They name different registrations, and no healthy lane tells which one is right. Restore both from one backup |
| `the lane of subscriber … on shard …` is damaged (FoundationDB) | Follow [the next section](#recovering-from-an-isolated-subscriber-lane-halt), for the named shards only |
| `the lane … does not fit the event counter of the shard` (FoundationDB) | Repair nothing yet. The audit in step 2 finds out which of the two is damaged, and halts the lane or the Cell |

1. Stop the workers of that subscriber. Keep a copy of its lanes on every
   shard and of the records above.
2. On FoundationDB, run `foundationdb.Audit(ctx, client)`. Repeat
   `ops.BeginEmissionChange` or `Complete` with the same ID and read the end of
   the error again.
3. Repair in the order of the table: first the state entries, then the start
   record, then the lanes. A cleared lane relies on the others when it starts
   again.
4. Register the subscriber again with `App.Migrate`. It compares the records
   with the registration, and fails while they do not fit.
5. After you restored the entry `generation/<subscriber>`, pause and resume the
   subscriber once. If it is paused already and only some lanes are, pausing it
   succeeds all the same. A lane that starts again takes its state from this
   entry. If the entry was older than the healthy lanes, one shard would stay
   paused, or keep an older handler version, and **nothing reports that**. One
   pause and one resume give the entry and all lanes the same state in a new
   generation.
6. Repeat the call of step 2. It can name a record that it could not compare
   before. When it names none, start the workers.

Without a backup of the contract, abort the change and register the View or
the Action under a new name.

These answers are not `DataLoss`, and there is nothing to repair:

- `… has not started` or `… has not handled` means that a subscriber is not
  registered or has to go on. Run its release.
- `… is a Relay` means that the name belongs to a relay, which cannot be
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
without an error in the log. `Migrate` and `Run` succeed. `ops.ReadStatus` shows
the subscriber as stopped and `urdr.stopped` is 1 in every process that
registers it and runs, so alert on those. Both return to normal once the
lane is repaired. `urdr.lag` leaves the halted shard out.

If the contract does not have the
[required processing](API.md#emission-contract) of that subscriber yet, it
cannot get it while the lane is damaged. `Migrate` succeeds and logs what is
missing, and all other commands go on. Events of a stream type that is new
with this processing fail with `Unavailable`. `ops.BeginEmissionChange` and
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
hold its receipts. The Cell may have removed outcomes of `Send`, also of a `RemoteCommand`, for
events that were done longer ago than the retention. Those commands run again, and
those requests are sent again. Give the open sends of the lane a decision before you
clear it ([ReconcileSend](#reconcile-a-send-of-a-paused-action)). With `FromNow`, the shard goes on after its newest event
and the ones in between are never delivered. Check `WithStart` before you
clear the lane. With `FromRelay`, the shard goes on where that relay is
at the time, with the streams it has parked. The pause and handler version
stay.

The new start also decides what a [command token](API.md#command-tokens)
means for the shard. Until then `Await` waits. Afterwards it succeeds only
for events that the subscriber got since. The start discards the failures,
parked streams and skips of the former lane, so an event skipped before can
be delivered again. A skip between the two steps fails with
`FailedPrecondition`.

The new start determines which recorded steps the Action keeps. An Ack
normally leads to step cleanup, but a crash between Ack and cleanup can
leave a step behind. If the new start delivers the event again, the Action
reuses any surviving steps and skips their side effects. This applies to
`FromBeginning`. Startup cleanup removes steps for events the
new start leaves out, such as earlier events with `FromNow`.

Until that start, no worker receives a cleared shard, not even one that was
left running, and a grant from before the clearing cannot be acknowledged.
The start record tells a cleared lane from a new subscriber, also when all
lanes are gone. The other shards go on. A worker that finds no work on them
asks again after the usual retry backoff of at most 120 ms, so a new event
on a healthy shard can wait that long. Meanwhile it logs, at most every ten
seconds, that the subscriber has no position or that the group is no longer
registered. `ops.ReadStatus` shows the subscriber as stopped and `urdr.stopped`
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

If registration, a pause, a change of the emission contract or `Inspect` reports
`DataLoss` naming the start record, check
`(domain bytes, 0, "started", subscriber)`. It is unreadable, or it names
another registration than the contract and the healthy lanes. A lane audit
and `ops.ReadStatus` can both look healthy meanwhile. Workers with intact lanes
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
  start record and all lanes can make a previously started subscriber look
  new and replay old events.

### Recovering from a cell-wide audit halt

If an audit finds shard log or directory corruption, it writes a halt for the
current epoch to `("audit", domain, source)`. The same transaction sets the
stop mark in the control record `(domain bytes, shard, "emission")` of every
shard. `Check()` (`/readyz`), `CommitDecision`, and all delivery RPCs fail with
`DataLoss`, and so do changes of steps and timers. A write that has read its
control record before the halt does not commit after it. An audit that
succeeds, a change of the emission contract and a new release never clear the
mark. Clearing the audit key alone does not open the Cell. Never edit this key
or a stop mark to bypass verification. To recover:

1. Stop all writers and consumers for the halted cell.
2. Preserve a backup/snapshot of the halted database for investigation.
3. Restore the domain from a verified backup with the procedure below.

### Restoring a FoundationDB domain

Follow [Restoring an earlier state](#restoring-an-earlier-state). A domain
consists of these tuple ranges, and all must come from the same version:

- `(domain bytes, ...)`, which has the control records of the emission contract
- `("audit", domain, ...)` and `("audit_cut", domain, ...)`
- `("dense", "layout", domain)`, `("dense", "identity", domain)`,
  `("dense", "history", domain, ...)`, `("dense", "fence", domain)` and
  `("dense", "approval", domain, ...)`
- `("dense", "source", source)`

Clear all of them in the destination before the restore.

**The cluster's version must be ahead of the backup.** FoundationDB orders new
events by the cluster's own version. A new cluster can be behind the one that
made the backup, and new events would then come before old ones. Open refuses
such a domain with `FailedPrecondition`, and `Inspect` reports it as a
`version` problem with the command to run:

    fdbcli -C fdb.cluster --exec "writemode on; advanceversion <version>"

`advanceversion` affects the whole cluster and cannot be undone. Use a cluster
where that is acceptable. The cluster recovers right after it, so the next
`Inspect` can return `Unavailable`. Call it again.

`Isolate` takes several transactions. If it stops between them, `Inspect` and
`Open` refuse the domain. `Inspect` then names the epoch to repeat `Isolate` with.
A call that was only slow does nothing once another one has finished.

`Isolate` ends the audit of the old epoch, a halt included, together with its
`audit_cut` marks. It also moves the control records to the new epoch and clears
their stop marks. A damaged one stays as it is and is an `emission` problem. If
the audit found a control record damaged, the halt replaced it by a stopped
record without its version. Such a backup cannot be used: take one from before
the damage, and never put back a single control record. `Inspect` reads the
whole log again, also below the marks. A
halted or damaged lane is a `progress` problem. So is a damaged
[start record](#recovering-a-damaged-subscriber-start-record); the subscriber is
paused all the same.
[Repair it](#recovering-from-an-isolated-subscriber-lane-halt) by hand, but
start its processes only after `Resume`. The first delivery in the new epoch
waits for one more audit.

## Operator skips for tracked Views

Use this only if missing the update is acceptable. Keep the operator tool
private. Restrict access to both databases and the external ledger. For
`recovery.SkipDirectory`, create a private directory at an absolute path
shared by all operators. Its filesystem must support atomic hard links and
durable file and directory sync. Keep the ledger outside both backup sets
and retain all records. Losing a record can erase the only evidence that
an omission was requested after a backup.

1. Check the public generation and the failed position. Record a globally
   unique operation ID, the actor and the position before starting. Never
   reuse the ID for another request.
2. Call `ops.OmitFailed` on that View. The Cell first reserves the operation against
   a switch, a rebuild and new dependencies. It refuses the reservation if
   a dependent Action has yet to pass the position or has a parked stream
   on its shard. It then pins the failure and revokes the grant. The ledger must acknowledge preparation before the application
   store attempts to prohibit the update. A worker already in its transaction
   may still win. The application store decides which result committed.
3. If a connection fails or a process stops, leave the failure in place.
   Restore access and repeat with the same ID, actor and position. A failure
   can stay pinned indefinitely. Do not clear it by hand. If the subscriber
   is paused, resume it before retrying. If the ledger confirms that another
   request owns the ID, the Cell releases this reservation without changing
   the retry policy. Use a fresh ID only for the conflicting new request.
4. Inspect the operation history. A recovered update counts as applied.
   An operator skip counts as omitted. The worker can advance in either case.
   A confirmed omission cannot be cancelled. If releasing the reservation
   fails, repeat the call even if the operation history shows the result.
   Only an actual omission limits the starting point of a new dependent
   Action. A cancelled operation cannot claim a later failure.

### A ledger that the backup does not name

A skip ledger has a stable identity, which the contract of an Action or of a
tracked View fixes. A copy of the whole directory keeps it, so a ledger can move
to another path. Stop writers before moving it. An empty directory gets
a new identity. Each skip write and scan checks the open directory against
the registered identity. If a mount changes during an omission, restore the
original directory before retrying with the same operation ID. After a restore the Cell
refuses another ledger for the same Action, its replacement and the groups
split from it, for the same generation, and for a generation that is new or takes
over from the public one. Give the original ledger back then. A refused
generation keeps its name in the application's database, so register the
corrected release under a new one.

The Cell compares only with the contracts it has. It cannot detect a wrong
ledger in these cases:

- The backup is from before the Action or the View was registered with a ledger.
- The contract of the public generation is damaged.
- A new group takes a processing ID that its former owner gave up.
- The directory has the right identity but lacks records, for example after it
  was itself restored from an older copy.

Write down the path and the identity of each ledger and the time of its
adoption outside the backups. Before you resume from a backup that is
older, or in one of the other cases, check the configured ledger against that
record by hand.

### Recovering skips after a restore

After a restore, keep the affected workers stopped. Use `VisitSkips` to
inventory the evidence, including preparing records. A preparing record
does not prove that the application transaction failed. Reconcile it with
the original generation's evidence before releasing work. Check that the
ledger covers the entire interval since the backup. A missing file cannot
be distinguished from a decision that was never made.

Register with the same ledger. In the same generation, registration restores
missing omissions and stops if evidence for an applied update is missing.
After a Cell restore, use a fresh generation. Registration restores confirmed
exclusions for events still present and refuses unresolved decisions from
the old epoch. A final ledger decision also releases its restored reservation
so rebuilding can begin. A current operator retains its reservation until it
finishes. A reservation without evidence needs independent reconciliation.
Registration never advances the checkpoint or copies an applied receipt.
Replaying history rebuilds the updates. Retry interrupted registration with
the same settings. Keep workers stopped if the ledger is incomplete or if
a dependent still needs an excluded event.
