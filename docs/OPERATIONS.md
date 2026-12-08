# urdr — Failures and recovery

What a process stopping, a database or service outage, or a restore from a
backup leaves behind, what urdr does about it, and what the application
and its operators do. [SPEC.md](SPEC.md) says what urdr guarantees and
[API.md](API.md) how an application uses it; this document follows those
guarantees through failures. The tests named here run on PostgreSQL and
on SQLite, except where they are about one of them.

## 1. A process stopping

A process can stop at any point: killed, out of memory, the machine
losing power. Everything urdr stores, it stores in one database
transaction with what depends on it, so a transaction either happened
with all of it or did not happen. What matters is which side of a commit
the process stopped on.

| Where the process stopped | What the database holds | What happens next |
| --- | --- | --- |
| A command, before its transaction commits (deciding, or inside the transaction, inline projections included) | Nothing of it: no events on any of its streams, no outcome under its id, no row of an inline projection | The client got no response and sends the command again with its id; it runs once |
| A command, after its transaction commits and before the client got the response | Its events, its outcome under its id and the inline projections' rows, together | Sent again with its id, it returns the recorded outcome (the same versions, position and state, or the same rejection) and does not run again |
| A background projection, applying a batch | Its tables and its position change in one transaction: both or neither | It applies the batch again from its last position |
| A reaction, after its side effects and before its progress is stored | The commands it sent (each in its own transaction) and the steps it did (`urdr.Step`, each recorded as it was done), not its timers, nor its position. A reactor partition stores its position once for a run of reactions of one batch (up to 100 events), sooner after a reaction that changes timers or gives up, and once 100 ms have passed, so the reactions since then are not stored either. A process that stops (its `Run` context ends) stores the reactions done, within 5 s, and begins no more | The reactor reacts to those events again: their side effects outside the database are repeated (§3), except the steps recorded, which return what they recorded; the commands they send replay their outcomes, and their timer changes are stored once |
| A step of a reaction, after its effect and before it is recorded | Nothing of the step | The reaction runs again and does the step again (§3) |
| A reaction's progress, inside its transaction | Nothing of that transaction: the timer changes, the event's steps being deleted and the position go together | As above |
| A timer's (or a scheduled) command, after its transaction commits and before it is cleared | The command's events and outcome; the scheduled command, claimed by the stopped process | The claim runs out after a minute; then the command runs again under its id, replays its outcome, and is cleared. If the timer was moved or canceled meanwhile, the old command is gone and only the new one runs |
| `Migrate` recording where a new reactor starts (one nothing is recorded for: its names and, registered `WithNewEventsOnly`, the last event stored), or `Run` doing that in a process that did not migrate, or moving a reactor onto other partitions | The names and their positions change in one transaction: all of them or none. `Migrate` changes nothing for a reactor that something is recorded for, whatever partitions it is registered with: the processes still running it go on as they were, with their failures | The next `Migrate` or `Run` records them. A new reactor registered `WithNewEventsOnly` then starts after the events stored by that later moment, so the events stored between the two are not reacted to: store none before `Migrate` has returned. A reactor whose partitions changed is moved by the first `Run` with the new ones, from the earliest position of the old ones then |
| `Migrate`, building a projection's new version of its tables | The tables, the version recorded, and a background projection's position change in one transaction (an inline projection's events applied too): the old version or the new | The next start builds it again |
| The same, or a rebuild, on MySQL, where the tables are built in another database and renamed into place | Before the rename: the old tables and version, a database `urdr_rebuild_…` with the unfinished ones and, once they are built, a row of `urdr_rebuilds` saying what is to change with them. After it: the new tables, the row, and a table `urdr_swapped_…` marking that they are in place. The rename is not cancelled when its caller gives up: it waits up to 30 s for the transactions using the old tables, and the caller waits for the server's answer for up to 60 s, then reports what happened. A rename whose connection failed may still happen on the server meanwhile; the process then waits for that session to end and finishes the rebuild, or reports an error if it cannot tell within a minute | The next rebuild of the projection drops the leftover databases (each rebuild has its own). A row of `urdr_rebuilds` is finished by the next process that advances the projection or reads its version, once the session that was renaming has ended: with the mark, it records the version and starts the projection over; without, it deletes the row. The projection does not advance until then, so the tables, the version and the position always change together. The old tables, moved into the `urdr_rebuild_…` database by the rename, go with that database, which the rebuild drops as it ends, or else at the next rebuild; dropping it by hand is safe when no rebuild runs. A table `urdr_swapped_…` with no row of `urdr_rebuilds` is of a finished rebuild that could not remove it: the next `Migrate` does |
| `Delete` on PostgreSQL, after it recorded the stream deleted (`urdr_deleted`) and before it deleted the events: while it waits for the transactions that were running then to end, or failing or stopping meanwhile (its context ending, say) | The stream recorded deleted, with its events, snapshots and their steps | Commands on the stream are refused (`FailedPrecondition`), and its events are still read, by `History` and the projections too. `Delete` called again waits for the transactions running then, and deletes them |
| `Delete` on PostgreSQL finding, once those transactions have ended, that one of them appended to the stream an event a background projection or reactor has not passed | The same | `Delete` is `FailedPrecondition`. Called again once they have passed the event, it deletes the stream |
| A command, after its events' positions were reserved and before its transaction commits (PostgreSQL), or its transaction rolling back | The positions are used by no event: they are gaps in the positions | Nothing: positions skip numbers, and no reader counts on them following each other |
| A command, after its transaction commits and before its events are numbered (the default adapter: MySQL) | The events, with no `seq` | Whichever process sequences next numbers them: the one holding the sequencer's lock within 50 ms, or any process after its own next append. A process whose sequencer's connection hangs numbers its own events within 5 s |
| A process that vanishes without its connections being closed (the machine stopped, the network dropped: no FIN or RST reaches the server), on the default adapter | The server takes its sessions for idle ones, with the locks they hold, until it notices. The ones that would stop every process are ended by the server 20 s after their last statement (MySQL's `wait_timeout`, PostgreSQL's `idle_in_transaction_session_timeout` and `idle_session_timeout`, set for those sessions only and never above the limit they have): the transaction that numbers events (the row of `urdr_log`), the session holding the sequencer's lock, and the one holding the lock of a projection's rebuilds. Every other session lasts as long as the server lets an idle one: a command's transaction keeps its streams' locks and its row of `urdr_barrier`, a projection's batch its row of `urdr_projections`, a reactor's session its lock, `Migrate` its lock, a claim of a request its row of `urdr_requests`, and a `Delete` or a replay the gate (`urdr_gate`) that holds every append back | Within 20 s events are numbered again, another process becomes the sequencer, and, unless the process was in a `Delete` or a replay, the projection can be rebuilt and advances (a rebuild that had recorded its row is finished by the next process to look, as above). For the rest, bound it on the server: MySQL's `wait_timeout` (8 h by default; `mysql.Open` takes it in the data source name, `wait_timeout=300`, at least as long as the longest pause between two statements of one transaction of the application's), PostgreSQL's `idle_in_transaction_session_timeout`, or TCP keepalive on the server (`tcp_keepalives_idle` and the like on PostgreSQL, the kernel's `net.ipv4.tcp_keepalive_time` for MySQL). Until then, a `Delete` or a replay that held the gate stops every append in every process and every other `Delete` and replay, commands on the same streams wait and fail with the database's lock timeout, the sequencer's low watermark does not move (events are still numbered), `Delete` and a replay wait, that reactor does not react in the other processes, and the request whose claim was being made is not run, while the other requests are: a claim skips a row another session has locked, looking at it again for a second |
| A process holding a lease of Leases outside the database (`coord/redis`'s Leases: a reactor's partition while it reacts, the default adapter's sequencer), killed before it releases it | Nothing of it in the database; in Redis, the lease's key until it expires, 15 s after the process last extended it (`coord/redis`'s `WithTTL`) | The other processes take the lease once it has expired: until then that reactor partition does not react in them, and events are numbered by each process for itself after 250 ms rather than by one sequencer. A session lock, which the adapters use without Leases, is free as soon as the server sees the connection close |
| Any of these, after its transaction commits and before the change is announced (PostgreSQL) | The change | The other processes' projections, reactors, subscriptions and waiting queries notice it within a second, when they next check whether a transaction ended; so do a running process's own when announcing fails |
| A subscriber, after handling an event and before saving its position | The subscriber's own store decides | It handles the event again |

A timer's command that is running when its timer is moved or canceled
finishes; what it did is not undone. When it ends, whether it succeeded
or failed, urdr clears or puts off only the command it claimed, so the
command that replaced it, or a command a request scheduled again under
the same id, is left as it is, and a canceled command that failed is not
tried again.

Tests: `tests/crash_test.go` kills a child process (SIGKILL) at the
points of a command, a reaction and a timer's command, on every adapter,
and checks the database and what a new process does;
`mise run crash` kills it again and again at random moments while it runs
commands, reactions and timers, then sends every command again and checks
that each ran once, that the inline projection matches the events, and
that every event was reacted to; when the mailer passed deposits it did
not mail, it logs where every projection and reactor is and the
passed-over events' order. `tests/timer_run_test.go` replaces and
cancels timers while their commands run, and `store/storetest` has a run
whose claim ran out, and an old run, leave the timer's new command alone
on every adapter.

### The client's side

A client that sends a command with an id (`WithCommandID`) and gets no
response, or an error that is not a decision (below), sends it again with
the same id until it gets an answer: the command runs at most once, and
the answer is the first run's. Ids are shared by all clients, so a
client makes ones that cannot be guessed (UUIDs). A command without an id
is not deduplicated: sending it again may run it twice. Ids are kept
forever by default; `WithCommandIDRetention` keeps them for a while, and a
client must stop retrying well within that time.

### How durable a commit is

On PostgreSQL a commit is durable as the server's `synchronous_commit`
says (`on` by default: it survives the server crashing).

The SQLite adapter runs in WAL mode with `synchronous=NORMAL`: a commit
survives the process stopping, but the operating system crashing or the
machine losing power can lose the last commits, whose clients may have
been told they succeeded. The database stays consistent; it is as if
those commands had never run.

## 2. Outages and decisions

urdr tells a command's decision from a failure to decide. A decision is
recorded under the command's id and returned to every retry; a failure is
not recorded, so the command runs again when sent again.

| What happened | The client gets | Recorded under the id |
| --- | --- | --- |
| The handler or `Load` returned a `*connect.Error` with a decision's code (`InvalidArgument`, `FailedPrecondition`, `PermissionDenied`, `NotFound`, `AlreadyExists`, …) | That error | Yes |
| A unique value an inline projection keeps is taken | `AlreadyExists` | Yes |
| A stream of the command was deleted | `FailedPrecondition` | Yes |
| The handler returned any other error, or a `*connect.Error` with `Unavailable`, `Internal`, `Unknown`, `Aborted`, `Canceled` or `DeadlineExceeded` | `Internal`, or that code | No |
| `Load` returned an error that is not a `*connect.Error` | `Unavailable` | No |
| The database failed: a lost connection, a timeout, a busy SQLite file | `Internal` (or `Canceled`, `DeadlineExceeded` when the request's context ended) | No |
| The database failed after the transaction committed (the result was lost on the way back) | `Internal` | Yes, by the commit: a retry replays it |
| The command lost the race for its stream too many times in a row | `Aborted` | No |
| The stream is not at the version the request expects (`WithExpectedVersion`) | `Aborted` | No (for a command a reaction sends or a timer runs, it is a decision: `FailedPrecondition`, recorded) |
| A rejection could not be recorded (the database failed) | `Internal` | No: a retry decides again, on the state then |
| The authorization check (`WithAuthorization`) denied or failed, for a request | Its error | No (for a command a reaction sends or a timer runs, a denial is recorded) |

So a handler or `Load` returns a `*connect.Error` only for what is a
decision about the command, and anything else for what may pass. On
PostgreSQL a cut connection rolls the transaction back; on SQLite a
command waits up to ten seconds for another connection's write lock,
whatever its context's deadline, before failing.

The same split holds in the background: a command a reaction sends
(`Send`) returns a decision as `rejected` and a failure as `err`, which the
reaction returns to be retried; a scheduled command that fails is put off
(from a second, doubling up to an hour) and runs again under its id; a
background projection's handler returning `Unavailable`, or the database
failing, is retried with backoff, and any other error stops the
projection until an operator resumes or skips (API.md §4).

Tests: `tests/outage_test.go` fails the database before and after a
commit, fails recording a rejection, cuts a PostgreSQL connection inside a
command's transaction, fails `Load` and
handlers in requests, and fails `Load` in reactions and scheduled
commands. Each adapter's own tests hold what its database does:
`store/sqlite/busy_test.go` holds SQLite's write lock on another
connection while an append waits for it and fails, and
`store/mysql/mysql_test.go` kills the session of an append's
transaction; both check that nothing is stored and that the store
appends afterwards. The put-off's delays are in the adapters' contract
(`store.Timers`' `PutOff`), which `store/storetest` checks.

### A paused reactor

Pausing a reactor or a relay (`Reactor.Pause`, `urdr pause`, the
console; API.md §6) is an operator's answer to an outage of what its
reactions call, or to a mistake in a handler: instead of every event
being retried against it, the reactor waits, and the events wait in the
database.

| What | What it leaves | What happens meanwhile, and after |
| --- | --- | --- |
| The pause | A row of `urdr_paused` under the reactor's name, a request (`pause`) naming who asked, and no failure of the reactor's partitions: those recorded are forgotten | Every process running the reactor finds it: at once from the notice, and otherwise at its next look at the database (within a second on PostgreSQL, 100 ms on the default adapter, 200 ms on SQLite); a round that begins after the pause finds it in any case. A process that starts later finds it too. No reaction begins, nothing is retried or logged once a partition has found the pause (the next two rows say when a reaction in progress, or a retry, does), and readiness (`Check`) is not failed. The events are stored as ever, so the reactor's lag grows: `Status`, the console and the metrics `urdr.lag` and `urdr.paused` show it |
| A reaction in progress when the reactor is paused | Its side effects and the commands it sent; once it ends, its position and its timer changes, as for any reaction | It finishes. If it fails, the failure is not recorded, and the event is tried again after the resume. The partition goes to record the failure and finds the pause in that transaction: it then logs nothing and reports no error. It does not go to record it when it recorded a failure on the same event less than a minute before (it was already retrying the event, and records that once a minute): it then logs the attempt once more (`a reaction failed; retrying`), `Err` keeps the error, and it waits as before a retry until its process learns of the pause, at once when the notice has come already, and its next round finds it. The partition records a position within 100 ms, or when the reaction in progress ends, and a batch whose reactions all end sooner than that may finish. On PostgreSQL (`store/postgres`) and SQLite the statement that records the position tells of the pause, and the other reactions of the batch do not begin after it. On the default adapter (`store/sql`, so MySQL) it does not: they do not begin once the partition has recorded a position after its process heard of the pause, which is at once in the process that paused and from a Signal's notice, and otherwise at the process's next look at the database, within 100 ms; a batch that ends before that is finished |
| A process stopping, or starting, while the reactor is paused | The pause and the positions | The process that starts finds the reactor paused, and reacts to nothing |
| The commands the reactor's timers scheduled before the pause | The scheduled commands (`urdr_schedule`) | They run when due: a pause keeps reactions from beginning, not the schedule. `urdr unschedule` cancels one |
| An operator retries an event the reactor skipped (`Retry`, `urdr retry`) | Nothing more than a retry does | The event is reacted to, paused or not |
| `Delete` of a stream whose events the reactor has not passed | The stream | Refused, as for any reactor behind, until the reactor is resumed and has passed them |
| A partition that was waiting to retry a failing event when the reactor is paused | No failure: the pause forgot it | It stops waiting once its process learns of the pause, and its next round finds it: it then reports no error (`Err` is nil). The event is tried again after the resume. An operator's skip of that event, or the partition giving up on it (`WithGiveUpAfter`), at the same time as the pause is either recorded before it, or finds the failure forgotten and skips nothing: a paused reactor's partition is not moved |
| The resume | No row of `urdr_paused`, a request (`resume`), and no failure of its partitions: none was recorded meanwhile | The partitions go on from their positions, in every process, once it learns of the resume as it does of a pause: every event stored meanwhile is reacted to, in the usual order, and none whose reaction was recorded is repeated. `WithGiveUpAfter` counts from the first failure after the resume |

Tests: `tests/pause_test.go` pauses and resumes a reactor and a relay,
from the process running it, from another, through AdminService, across
a restart, with a reaction in progress, with one that fails after the
pause, while it retries a failing event, before it gives up
(`WithGiveUpAfter`), across a change of its partitions, and with a
Signal that loses every notice; `store/storetest` holds every adapter
to what `Pause`, `Unpause`, `React`, `ReportFailure` and `SkipReaction`
promise.

### A Signal or Leases outside the database

An adapter given a Signal or Leases of another service (API.md §10:
Redis, with `coord/redis`) keeps nothing there that the data depends on.
Whatever that service does, the events, the outcomes, the positions and
the read models are what the database's transactions made them; the
service only decides how soon a process learns of a change and how often
work is done twice.

| What happened | What it leaves | What happens meanwhile, and after |
| --- | --- | --- |
| The Signal's service is down, or unreachable from some processes | Nothing | Those processes find changes by looking at the database: within a second on PostgreSQL, within 100 ms on the default adapter (and events numbered within 50 to 250 ms). Each logs one warning (`the signal stopped listening`; `the Redis signal lost its subscription` with `coord/redis`), tries to listen again every second, and logs when it does. With `coord/redis` a process still hears of its own changes at once |
| The service accepts connections and does not answer (it hangs, or the network drops its packets) | Nothing | As when it is down, a second later: each call is given a second (a lease asked for, a `Publish`, the wait for the Signal to listen when a process starts listening), whatever the client's own timeouts, and after a lease was not answered the Leases are left alone for 5 s |
| The Signal loses notices (Redis pub/sub keeps none for a subscriber that is not connected; a failover drops what was in flight) | Nothing | As above, for those changes only |
| The Leases' service is down | Nothing | Each process takes its database's session locks instead, as without Leases, and asks the Leases again every 5 s, logging one warning (`the leases failed`). A process that reaches the service and one that does not may then both hold a reactor's partition: see the next row |
| Two processes both hold a lease (one stalled for longer than its lease lasts, a Redis failover lost the key, the service is reachable from some processes only) | Nothing wrong in the database: one of them records the position with what its reactions wrote, the other's transaction finds the position moved and rolls back | The reactions of both ran, so their side effects outside the database happened twice (§3: idempotency keys make that harmless); the commands they sent ran once, by their ids. Two sequencers take turns on the row of `urdr_log` |
| The service comes back empty (Redis restarted without persistence) | Nothing | Leases are taken again as they are asked for; a process that held one finds it lost, or another takes it meanwhile, as in the row above |
| A process cannot reach the service while it holds a lease | The lease, until it expires | With `coord/redis`, the process takes the lease for lost once it could not extend it for two thirds of its time (10 s of the default 15), a third before another process can take it: its reactor is passed no more events under it and its sequencer stops; they ask for the lease again, and go on under the database's locks while the Leases fail. A reaction that was running then finishes, and may be done again by the next holder |
| A process stops while holding a lease | The lease, until it expires (§1) | That reactor partition waits for up to the lease's time in the other processes |
| An operator skips or retries a reaction while the reactor is busy | Nothing | The request waits a second for the reactor's lease, which a reactor with events to react to takes again as soon as it has released it, then goes on under the database's lock; the position is recorded compare-and-set, so a reaction in progress to the event skipped has its write rolled back |

Redis holds nothing to back up or restore for urdr, and needs no
persistence.

Tests: `tests/components_test.go` runs commands, a background projection
and a reactor with a Signal that loses every notice or fails, with
Leases that every process holds at once, and with Leases that fail, and
checks that every event was applied once and reacted to, and every
command a reaction sent ran once. The adapter contract's tests
(`store/storetest`) give each adapter the same ones, and have two
processes that hold the same lease record, report a failure, skip and
seed against each other. `coord/redis`'s own tests run the contract of a
Signal and Leases (`coord/coordtest`) against a Redis server.

## 3. Side effects outside the database

What a reaction does outside urdr's database (sending a mail, charging a
card, calling another service) cannot commit with the reaction's
progress. urdr reacts to each event at least once, so such an effect can
happen more than once for one event:

- the process stops, or the database fails, after the effect and before
  the reaction's progress is stored (§1);
- the reaction fails after the effect (a later call in it fails) and is
  retried;
- an operator retries an event the reactor skipped (`Retry`, `urdr
  retry`), or gave up on (`WithGiveUpAfter`) after an effect that took;
- the reactor's partitions change (`WithPartitions`: some events are
  reacted to again), two versions of the application run side by side in
  a rolling deploy with different partitions, or the reactor is renamed
  (a new name starts from the first event, unless the reactor is
  registered `WithNewEventsOnly`: then the new name starts after the
  events stored when the application migrates with it, or when it first
  runs in an application that does not migrate, and the events between
  the old name's position and that moment are not reacted to);
- a process loses its database connection while it reacts, so that
  another process takes the reactor over and reacts to the same events.

The same holds for a subscriber (`subscriber.Run`) and for a background
projection that writes anywhere but its transaction.

A relay (`urdr.NewRelay`) is a reactor whose effect is publishing to a
broker, a batch of events at a time, so each of the cases above leaves
events in the broker twice: the batch the broker took before the process
stopped or the call failed is published again whole, with the same
message ids (the events' positions; the `urdr-id` header of a Kafka
record, the `urdr-id` field of a Redis entry) and in the same order
within each stream. Consumers pass by what they have handled: an id
they remember, or a version of a stream not above the last they handled.
Nothing is published out of a stream's order, except an event an
operator retries after it was skipped, which comes after later events of
its stream.

A relay's position is in the database, as a reactor's: while the broker
is down, or does not answer (each call is given 30 seconds), the relay
retries with backoff and falls behind (`Status` shows
the lag and the error), and goes on from its position when the broker is
back, however long that takes; the events wait in the database. A
message the broker refuses for good (too large) holds the relay, or its
partition, on that event until it is skipped (`SkipFailed`, `urdr
skip`, or `WithGiveUpAfter`); the events after it in the batch may have
been published already and are published again. A stream is not deleted
(`Delete`) before the relay has passed its events. The broker holds
copies: restoring the database to an earlier state (§4) leaves the
broker with events the database no longer has, and events appended
after the restore take positions, and so message ids, that the broker
has seen; consumers that must survive it tell by the events' streams
and versions with their `recorded_at`.

What does not repeat: commands a reaction sends or schedules carry ids
derived from the event, so they run once however often the reaction runs;
a handler (`Decide`) does nothing but decide; and timers are changed with
the reaction's progress.

### Steps

An effect a reaction does as a step (`urdr.Step`, `urdr.StepResult`) is
recorded in `urdr_steps` as soon as it is done, with what it returned,
and is not done again in any of the cases above while it is recorded:
the reaction that runs again for the event goes on after it, with its
result. That narrows when the effect can repeat to:

- the process stops, or the database fails, after the effect and before
  the step is recorded, a window of one statement rather than of the
  rest of the reaction; a reaction whose write of the step failed fails,
  and is retried from that step;
- two processes react to the same event at once (the last case above):
  both may do the step, and both go on with the result recorded first;
- the step is no longer recorded: its event's reaction succeeded (the
  steps are deleted with the reactor's progress) and the reactor reacts
  to the event again all the same, as after its partitions changed, it
  was renamed, or its position was lost;
- the step's name changed between two versions of the application, or
  its row was deleted by hand.

So an idempotency key (below) is still what makes the effect itself safe
to repeat; a step spares the calls and keeps the result.

What is left recorded:

| When | What `urdr_steps` holds | What to do |
| --- | --- | --- |
| A reaction is failing on an event, or the process stopped in it | The steps done so far | Nothing: the retry goes on after them, and deletes them when it succeeds |
| The reactor gave up on the event (`urdr.Skip`, `SkipFailed`, `WithGiveUpAfter`) | The event's steps, for as long as it is skipped | `Retry` goes on after them and deletes them when it succeeds |
| A step's result is recorded as another message than the reaction now reads (the type changed while the event was retried or skipped) | The step; the reaction fails with `step "…" is recorded with …` and does not do the effect again | Deploy a version that reads the recorded message, or rename the step to do the effect again; skipping the event keeps the step |
| Two processes reacted to an event at once, and the one that lost recorded a step after the other had passed the event; or a reaction's steps were recorded and the version that then succeeded on the event calls no step | The step, of an event the reactor has passed | Nothing is wrong: the step is returned if the reactor reacts to the event again, and deleted when that reaction succeeds. The row can be deleted by hand |

Deleting a stream (`Delete`) deletes the steps of its events. The table
is part of the database's one consistent copy (§4): restored without
it, reactions that were in progress do their steps again.

### Idempotency keys

An external service that takes an idempotency key drops a request whose
key it has seen. `Envelope.IdempotencyKey(effect)` (and so a `Reaction`'s)
gives a key for one effect of handling an event: the same each time the
event is handled, in any process and after any of the repeats above, and
different for another event or another effect. `effect` names the kind of
effect, so that one event's mail and its payment get different keys:

```go
urdr.ReactTo(fulfilment, orders, (*orderv1.OrderEvent).GetPlaced,
	func(ctx context.Context, r urdr.Reaction[*orderv1.OrderEvent], placed *orderv1.Placed) error {
		return mailer.Send(ctx, mail.Message{
			To:             placed.GetEmail(),
			IdempotencyKey: r.IdempotencyKey("order-confirmation"),
		})
	})
```

A subscriber gets the same key for the same event with
`subscriber.IdempotencyKey(e, effect)`.

The key is a UUID derived from the effect and the event's identity: the
run of the command that appended it, its stream and its version. It does
not use the event's position: after a restore from a backup (§4), new
events take the positions of the events lost since, but they come from
new runs, so their keys differ from those of the effects already done.

A service keeps the keys it has seen for a while (a day, say). A reaction
retried after that, or an event retried long after it was skipped, can
repeat the effect. For a service that takes no key, the application can
record the keys it has acted on in a table of its own, check it before
the effect and write it after: that narrows the window to the effect
itself, but cannot close it.

## 4. Backing up and restoring

### What a backup holds

urdr's guarantees rest on its tables agreeing with each other and with the
application's tables, so a backup holds all of them as of one moment, in
one consistent copy of the database. Never back up or restore some tables
apart from the others.

| Table | What it keeps | Lost or out of step, then |
| --- | --- | --- |
| `urdr_events` | The events | Everything else is derived from them |
| `urdr_commands` | Command ids' outcomes | Commands sent again run again; reactions' and timers' commands too |
| `urdr_projections` | The positions of background projections and of reactors (and their partitions) | Projections apply events again onto their tables; reactors react to every event again, repeating their side effects, or, registered `WithNewEventsOnly` and with their row of `urdr_reactors` lost too, to none of the events stored by then |
| `urdr_reactors` | The names a reactor records its positions under | Repartitioning starts from the wrong place |
| `urdr_paused` | The reactors an operator paused | A paused reactor reacts again |
| `urdr_schedule` | Scheduled commands and timers' commands | They never run |
| `urdr_timers` | Each timer's last change | Reacting to events again brings back canceled timers |
| `urdr_steps` | The steps done by reactions that have not succeeded yet, or that gave up on their event, with their results (§3) | The reactions do those steps again, and their results are gone |
| `urdr_projection_versions` | The version of each projection's tables (`WithVersion`, and its `WithSchema`'s digest) | The next start builds every projection's tables again |
| `urdr_skipped`, `urdr_failures` | What projections and reactors gave up on or fail on | Skipped events are no longer listed to retry |
| `urdr_schema` (PostgreSQL, MySQL) | The digest of urdr's schema as `Migrate` last created it | The next start runs urdr's schema again |
| `urdr_log`, `urdr_barrier`, `urdr_gate`, `urdr_resumes` (MySQL) | The last number the sequencer gave and its low watermark; the rows appending transactions hold; a counter the processes poll | Events get numbers already given, or are never numbered: followers skip or repeat events |
| `urdr_rebuilds` (MySQL) | A rebuild whose tables are in place and whose version is not recorded yet (§1) | The projection's tables and its recorded version disagree |
| `urdr_deleted`, `urdr_gone` (PostgreSQL, MySQL) | Deleted streams, and where their events were in the order | A deleted stream's id can be appended to again |
| `urdr_snapshots` | Snapshots | Nothing: states are folded from the events again |
| `urdr_requests`, `urdr_registry` | Operators' requests, what the application registered | The console's history; the registry is recorded again when the application runs |
| The application's tables | Inline and background projections' read models, anything else | An inline projection out of step with the events, or a background one with its position |

### SQLite

- **Online**, while the application runs: `VACUUM INTO` writes a copy of
  the whole database as one read transaction sees it, without stopping
  writers (WAL mode):

  ```sh
  sqlite3 app.db "VACUUM INTO '/backups/app-$(date +%Y%m%dT%H%M%S).db'"
  ```

  The application can run the same statement on its own `*sql.DB`.
  (`sqlite3 app.db ".backup ..."` works too, but starts over when another
  connection writes meanwhile, so it may not finish under load.) Litestream and
  similar tools copy the WAL continuously.
- **Offline**: stop the application and copy `app.db` together with its
  `-wal` file, if there is one.
- Do not copy `app.db` alone while the application runs: commits still in
  the WAL file would be missing.
- **Restoring**: stop the application, remove `app.db` and its `-wal` and
  `-shm` files, put the copy in its place, and start the application.

`tests/sqlite_test.go` copies a database with `VACUUM INTO` while commands
run and checks that the copy holds each command's events, outcome and
inline rows together or none of them, and that the application goes on
from it.

### PostgreSQL

- **Physical backups** are the way: `pg_basebackup` with WAL archiving
  (and point-in-time recovery), or a managed service's snapshots. A
  restored physical backup is the cluster as it was, transaction ids
  included.
- **Logical dumps** (`pg_dump`) of the whole database are consistent too,
  but restoring one into another cluster needs one more step, as does
  moving the database to another cluster with logical replication. urdr orders
  events by the id of the transaction that appended them, and a new
  cluster's transaction ids start below the ones the dump recorded, so
  the events appended after the restore would sort before the old ones
  and no projection, reactor or subscriber would ever read them. `Migrate`
  refuses such a database with `postgres.ErrTxIDsBehind`, naming the
  largest id recorded. Before starting the application, move the cluster's
  transaction id epoch past that id (this is cluster-wide, and needs the
  server stopped and access to its data directory, which managed services
  do not give):

  ```sh
  largest=...  # the largest id recorded, which the error names
  echo $(( largest / 4294967296 + 1 ))  # the epoch past it
  pg_ctl stop -D "$PGDATA"
  pg_resetwal --epoch=<that number> -D "$PGDATA"
  pg_ctl start -D "$PGDATA"
  ```

  Restoring a dump into the cluster it came from, or into one that has run
  more transactions since, needs nothing more.

### MySQL

The MySQL adapter depends on nothing outside its tables: the order of
events is the `seq` column, not a transaction id, so any consistent copy
of the database restores into any server.

- **Logical dumps**: `mysqldump --single-transaction` (or MySQL Shell's
  dump utilities) of the application's database reads every table in one
  InnoDB snapshot, urdr's and the application's together. Do not dump
  while a projection is being rebuilt or `Migrate` runs: DDL during the
  dump breaks its snapshot, and mysqldump fails or the copy is not of one
  moment. Leave the `urdr_rebuild_…` databases out; they hold only
  unfinished or replaced tables.
- **Physical backups** (Percona XtraBackup, MySQL Enterprise Backup, a
  managed service's snapshots) and point-in-time recovery from the binary
  log work as for any InnoDB database.
- **Restoring**: stop the application, restore, start it. An event that
  was committed and not yet numbered when the copy was made is numbered
  when the application runs; a row of `urdr_rebuilds` in the copy is
  finished as after a crash (§1).

### Restoring an earlier state

Whatever happened after the backup is gone: events, outcomes, timers.
What has left the database since may disagree with it:

- **Clients** that were told a command succeeded after the backup may send
  it again with its id: it runs again, which is what they want.
- **Side effects** done for the lost events (mails) stay done. The events
  that take their place have other idempotency keys (§3), so their effects
  are not dropped as repeats.
- **Positions** handed out after the backup would be given again to new
  events. Before the application starts, move the counter past every
  position handed out before the restore, e.g. by a million, so that no
  position anyone saw names another event. On PostgreSQL each process
  reserves positions in blocks of up to 1024 ahead of the events that use
  them, so the counter is ahead of the last event by up to that much for
  each process that ran; a million covers it:

  ```sql
  -- PostgreSQL
  SELECT setval(pg_get_serial_sequence('urdr_events', 'position'),
    nextval(pg_get_serial_sequence('urdr_events', 'position')) + 1000000);
  -- SQLite
  UPDATE sqlite_sequence SET seq = seq + 1000000 WHERE name = 'urdr_events';
  -- MySQL: the next position, a number past every one handed out
  ALTER TABLE urdr_events AUTO_INCREMENT = 2000000;
  ```

  A subscriber whose saved position was a lost event's: on PostgreSQL
  and MySQL it gets `InvalidArgument` (`subscriber.Run` returns it), since no event has
  the position; set its position back to one it handled that the restored
  database has, since it tolerates repeats. SQLite accepts any position up
  to the last one handed out: with the counter moved, the subscriber goes
  on from its position and gets every new event, and nothing tells it that
  it was ahead. Without the counter moved, new events take the lost
  positions, and a subscriber past them goes on from its position once it
  is handed out again, missing the new events before it.

- **Processes** keep the events of the streams their commands used in
  memory (`WithStateCache`), and a command decides on them when its
  append finds the stream at the version they end at. Restore with every
  process stopped, and start them again afterwards, so that none decides
  on events the restored database does not hold. The same holds after a
  PostgreSQL or MySQL failover that lost commits (asynchronous
  replication): restart the processes.

### Checking a restored database

1. Start the application. `Migrate` succeeds (on PostgreSQL, after the
   transaction id check above). On MySQL, `SELECT count(*) FROM
   urdr_events WHERE seq IS NULL` is 0 once it runs.
2. `urdr status` (or the console): every background projection and
   reactor catches up, none stops, and the overdue scheduled commands run.
   A reactor that was paused as of the backup is paused again, and waits
   for `urdr resume <reactor>`.
   `urdr skipped <name>` and `urdr scheduled` list what was skipped and
   what is scheduled as of the backup.
3. These queries return no rows (on MySQL the column `key` is named
   `command_key`):

   ```sql
   -- An accepted outcome without its event (unless one of its streams
   -- was deleted: deleting a stream keeps the outcomes).
   SELECT key FROM urdr_commands c WHERE rejection IS NULL AND position > 0
     AND NOT EXISTS (SELECT 1 FROM urdr_events e WHERE e.position = c.position);
   -- A projection or reactor past the last event (unless the last events'
   -- streams were deleted; on PostgreSQL, urdr_gone keeps their positions).
   SELECT name FROM urdr_projections WHERE position > (SELECT coalesce(max(position), 0) FROM urdr_events);
   -- A timer's command whose timer's last change is missing.
   SELECT key FROM urdr_schedule s WHERE timer IS NOT NULL
     AND NOT EXISTS (SELECT 1 FROM urdr_timers t WHERE t.timer = s.timer);
   ```

4. Send again a command whose id is in the backup: it is replayed, with
   no new event.
5. Check the application's inline projections against the events, as the
   application knows how (rebuilding a copy, or comparing totals); a
   projection that can be rebuilt (`WithSchema` or `WithReset`) can simply be rebuilt.
