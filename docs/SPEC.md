# urdr — Specification (draft 2)

urdr is a Go framework for building CQRS + Event Sourcing applications
easily, without having to think about the machinery.

§1 lists the requirements. Everything else follows one rule: **choose
what makes the better CQRS implementation; where the better choice depends
on the use case, let the application choose.**

## 1. Requirements

- **Easy**: an application developer writes domain logic and read models in
  plain Go; the framework does the rest.
- **Single node is enough**: one application process and one database is a
  complete deployment.
- **Scale-out stays possible**: nothing in the design may prevent running
  more application processes later. Multi-node operation is not built now.
- **Go**.
- **Clients call commands and queries over Connect** (connect-go v2), or
  through another web framework's handlers, which call them as Go
  functions; a package apart from urdr's own (`httpjson`) reads the
  request and answers it over plain HTTP as a Connect server would.
- **Commands and events are types defined in `.proto`.**
- **The database sits behind an adapter**, so another database can be
  plugged in; supporting more than one is welcome but not required. The
  first adapter is **PostgreSQL**; a **SQLite** adapter serves an
  application that runs as one process with its database in a file; a
  **default adapter** in portable SQL serves any other SQL database with
  concurrent writers through a small dialect, **MySQL** first.
- **Each read-model table chooses when it is updated**: in the command's
  transaction (a client reads its own writes at once) or in the background
  (it may lag).
- **Everything else follows the rule above.**

## 2. What a developer writes

Commands, events and queries in `.proto`; state, command handlers and
projections in plain Go using the generated types. The developer API is in
[API.md](API.md).

**Testing**: handlers are tested as given events, a command, and the
events decided (or the rejection), without a database, and a reactor's
reaction as an event, and the commands it sends and the timers it sets
or cancels, with the commands' outcomes as the test says; projections,
reactors and queries against a fresh database per test, waiting until
the background work has caught up.

## 3. Commands

- **Streams**: a command names its stream by type and id (e.g. `cart-42`).
  A stream with no events starts at version 0 from the state type's zero
  value.
- **Execution**: loads the stream's state from its events, runs the
  handler, and appends the new events. On success the response carries the
  stream's new version and the events' global position.
- **Events kept in memory**: a process keeps the events of the streams its
  commands used last (a bounded amount), and builds a command's state from
  them without reading the stream. They may be behind the database when
  another process appended since: the append's version check refuses such
  a decision and the command is decided again on the database's events. A
  handler's error, a stream left without an event, a version other than
  the one expected and a stream deleted since are what the append does not
  check, so they count only once decided on the database's events. Nothing kept is needed by another
  process.
- **Handlers only decide**: a handler decides events from the state and the
  command; it does not call external services. This is what makes
  re-decision (below) safe. Side effects belong in reactors (§6).
- **Inputs from outside the stream**: what a decision needs from elsewhere
  (another service, another database, a read model, another stream's
  state) is loaded once per run of the command, before the handler, and
  passed to it; a re-decision reuses it. Loading only reads.
- **Creating a stream**: a command may name the new stream's id itself
  when the request names none, and reports it; repeated with the same
  command id, it reports the stream it created the first time.
- **Commands on two streams**: a command may decide on two streams'
  states and append to both in one transaction, or to neither, for a
  decision that needs both to agree (a transfer between two accounts).
  This is the only consistency across streams besides unique values (§5);
  urdr does not take the tag-based (DCB) approach, which would trade the
  typed per-stream API for flexibility urdr does not aim for.
- **Concurrent commands on one stream**: optimistic concurrency. The append
  checks the stream's version; a command that lost the race is decided
  again on the new state. After a limited number of lost races in a row it
  fails with a conflict error. A command may also name the version the
  client expects the stream at (the one it read): at another version a
  client's command fails with the same conflict error without being
  decided, so that a user's edit does not silently overwrite a change they
  have not seen. A command a reaction sends or a scheduled one, which no
  client would read again, is rejected instead, and the rejection is
  recorded as its outcome.
- **Repeated commands**: the client may give a command an id (a field of
  the command message the application names), recorded in the same transaction as the
  append; whether a command needs deduplication depends on the use case, so
  without an id it is not deduplicated. A command sent again with the same id
  is not run again and gets the first result, including a rejection and its
  structured error details. Concurrent retries return that same outcome
  even if a later decision would reject it. Ids are one namespace for all
  clients, as in event stores: a client makes ids no one else can guess
  (UUIDs), so that no other client can use one first. Ids are kept forever
  by default; an application may set a retention period.
- **Errors** map to Connect codes: a rejection by the handler is a Connect
  error with its code (e.g. `FailedPrecondition`; `InvalidArgument` for
  malformed input); a conflict → `Aborted`; a unique-value collision (§5)
  → `AlreadyExists`. Any other error from the handler is a failure, not a
  decision (`Internal`): it is not recorded under the command id, so an
  outage the handler ran into is not stored as a rejection, and the
  command may be sent again.
- **Authentication / authorization** is the application's, through Connect
  interceptors or a command authorization option. For requests it runs on
  every attempt, including replays, and when scheduling, and a failed
  check does not record a command outcome. For a command a reaction sends
  and at scheduled execution it runs once and a denial is recorded, so a
  retried reaction, or the same id scheduled again, gets the same
  outcome. Handlers receive the request
  context for state-dependent rules. A repeated command is answered from
  its recorded outcome, whatever a handler would decide now: a command
  without an input to load is decided and appends as a new one would,
  and the append, finding the id recorded, stores nothing, so that a new
  id costs no statement of its own; one with an input reads the outcome
  first, and loads nothing for a repeat.

## 4. Events

- Each stream type's events are one proto message with a `oneof` (a closed
  union), stored in order per stream and overall.
- An event is stored as that union message, so its identity is the `oneof`
  field number.
- **Encoding**: binary protobuf. Proto's own evolution rules then apply —
  fields can be added, and renamed without touching stored events, since
  binary protobuf identifies fields by number. (protojson identifies fields
  by name, so a rename would break old events.)
- **Schema changes** beyond proto's rules (splitting a field, changing its
  meaning): the new shape is a new case of the union, and an application
  registers an upcaster rewriting the old case into it; old events are
  upcast wherever they are read, and stay stored as written.
- **Metadata**: every event records where it came from: the command
  message and its run, the event whose reaction sent the command (if
  any), a correlation id shared by everything that follows from one
  request, and who acted (as the application names them, through the
  request's context).
- **Deleting a stream**: a stream's events and snapshots can be deleted
  for good, once every background projection and reactor has passed them;
  its id is not reused. Projections learn of it from an event the
  application appends first. Deleting takes no lock that commands take:
  on PostgreSQL it records the stream deleted, which every command that
  appends from then on sees and is refused by, waits for the commands
  that were running, and then deletes the events. A command among those
  that appended to the stream can leave a projection behind again: the
  stream then stays deleted with its events until a later `Delete`,
  once the projections have passed them.
- **Personal data** (a user asks to be forgotten, but their name is inside
  stored events) is the application's to design: it encrypts the fields it
  chooses itself, and a field that can be deleted is modelled as optional.
  urdr treats no data specially.

## 5. Projections and queries

- The developer writes the read-model tables' DDL and SQL; the framework
  runs it in its transaction and owns only its own tables (events,
  projection positions, command ids, snapshots). A projection's handler
  queues the statements that apply an event, which run once it has
  returned, so that a command costs no more than the same writes made by
  hand: on PostgreSQL the command's events and its inline projections'
  statements go to the database together and are answered together, one
  round trip for the whole command. A background projection's round
  sends the statements its handlers queued for its events together with
  the statement that records its position, in its transaction. A handler
  that must read in the transaction is given it instead, and then a
  command on its stream type, or a round of its projection, waits for
  the answer of each statement.
- **Changing a read model**: a projection names the version of its tables.
  When the application starts with a projection that is new, or whose
  version is higher than the one recorded, its tables are created again
  from its DDL (or emptied, when the developer's migrations create them)
  and every event is applied to them: an inline projection's at once, a
  background one's in the background. Changing the DDL without a new
  version, or starting with an older version than the one recorded, fails
  the start. A process still running an older version during a deploy
  leaves the rebuilt background projection to the newer ones.
- **In the command's transaction**: if the projection fails, the command
  fails. A `UNIQUE` constraint on such a table is how a value is kept unique
  across streams (e.g. two users signing up with the same email at the same
  moment: one command succeeds, the other gets `AlreadyExists`).
- **In the background**: runs in the application process. It never skips an
  event, including one whose transaction commits after an event with a
  higher position (guaranteed by the database adapter). Its table writes
  and its position update are one transaction. On PostgreSQL this means
  waiting for every older write transaction on the server to end, so a
  long one delays background work (never skips it). The default adapter
  (MySQL) instead numbers events once they have committed and reads them
  in that order, so the order of the log is the order of commits, not of
  positions, and nothing waits for a long transaction. On an event it cannot apply
  it stops and reports the error rather than skipping the event; an error
  that is temporary (the database's, or one the handler marks as
  unavailable) is retried with backoff, so it goes on by itself once the
  cause is gone.
- **Reading a stream**: its history (its events, a page at a time) and its
  state at any version can be read directly, without a projection. Newest-first
  history uses a version cursor and a database-enforced page limit; appends
  do not shift older pages.
- **Operating projections**: a projection given a way to empty its tables
  can be rebuilt (a background one starts over from the first event; an
  inline one is rebuilt in one transaction while commands wait). A stopped
  background projection can be resumed. A background projection can be
  made to skip the event it stopped on or keeps retrying, and so can a
  reactor partition the event it keeps retrying, or a reactor can give up
  by itself on an event it has failed on for a set time; skipped events
  are listed and can be retried. What a projection or reactor fails on is recorded in
  the database, so any process sees it, and resuming or skipping in one
  goes on in all.
- **Queries** read the tables, or one stream's current state, which needs
  no projection and includes every command that returned. A query may
  pass the global position from a command's response to wait until a
  background projection has reached it, so a client can read its own
  writes from a lagging table when it needs to. Lists are read a page at a
  time, keyed by the last item read, so that changes between pages do not
  shift the pages after them. The usual queries (a stream's state, a
  projection after a position) are wired from options in the proto, as
  commands are.

## 6. Reacting to events

- **Reactors** run in the background like background projections, and do
  side effects (e.g. send a confirmation email when an order is placed).
  Delivery is at least once with retries, so a reactor must tolerate a
  repeat; its position is recorded only after it succeeds, for a run of
  reactions at once (those begun within 100 ms), so a process that crashes
  repeats the reactions since the last one recorded; one that stops (its
  `Run` context ends) records them and begins no more. A reaction
  can ask for an idempotency key for each of its side effects, to give
  the external service: the same on every repeat, and derived from the
  event's identity, not its position, so that it stays unique after a
  restore. A reactor can run in partitions by stream, so that streams are
  reacted to at the same time and a failing reaction holds up only its
  own partition.
- **Steps**: a reaction is retried whole, so of two side effects the
  first would be done again when the second fails. A reaction can do a
  side effect as a named step instead: once the effect is done, the
  step is recorded in the database, with what it returned, in a write of
  its own. When the reaction runs again for the event (a retry after
  something later failed, a process that stopped before the position
  was recorded, a retry of an event the reactor gave up on, another
  process taking over), a recorded step is not done again and returns
  what was recorded, so the reaction goes on after the steps done and
  still has their results (a payment's receipt). A step that fails
  records nothing. A step is still done at least once: the process can
  stop between the effect and the write, and two processes reacting to
  one event at once may both do it, the first one's result being the
  one recorded for both; the idempotency key is what makes the effect
  itself safe to repeat. Steps are recorded under the reactor's name,
  the event's position and the step's name, so they outlast a change of
  partitions. They are deleted in the transaction that records the
  reactor past the event once a reaction to it that called a step has
  succeeded (one that calls none, as a later version's may, leaves
  those an earlier try recorded), kept for an
  event the reactor gave up on until its retry succeeds, and deleted
  with their stream. A result is recorded with its message's name, and
  one recorded as another message fails the reaction rather than doing
  the effect again. A reaction that calls no step costs no statement
  more; the first step called reads the event's steps once, and each
  step done is one write. Steps are inside one reaction to one event:
  what spans several events stays events, reactions and timers
  (process managers, below).
- **Pausing a reactor**: an operator can pause a reactor, a relay
  included, and resume it, from any process, the admin API, the console
  or the command line. The pause is recorded in the database under the
  reactor's name, so it holds in every process and across restarts.
  While paused, a reactor begins no reaction: one in progress finishes
  and is recorded, a round that begins after the pause reads nothing,
  and the events wait in the database. The reactions of a batch already
  read stop beginning where the adapter learns of the pause: on
  PostgreSQL and SQLite at the next record of the position (the
  statement tells of the pause), and on the default adapter (MySQL) when
  the notice of the pause reaches the process, which is at once in the
  process that paused and with a Signal, and otherwise within the 100 ms
  between its looks at the database; a process that learns of it later
  than its batch takes finishes the batch. A paused reactor reports no
  error and fails no readiness check; the status and a metric show it.
  Pausing forgets the failures recorded for the reactor and none is
  recorded while it is paused, so a reaction in progress that fails
  after the pause is not retried until the resume, and an event is not
  skipped for a paused reactor: a skip and a pause take turns in the
  database, so a skip is recorded before the pause or not at all. A
  partition that was already retrying an event may log one more failed
  attempt as the pause is made, before it learns of it. Resumed, the
  reactor goes on from where it was, missing and repeating nothing it
  recorded, and a failure is counted from the first one after the
  resume. A pause only keeps reactions from beginning: commands the
  reactor's timers already scheduled still run when due, a retry of a
  skipped event still reacts, and a stream still cannot be deleted
  before the reactor has passed its events. A round of a reactor that is
  not paused costs no statement more for it: the pause is read by a
  statement the round runs anyway, and besides only by the transaction
  that records a failure and, after a notice of a pause or a resume, by
  a partition waiting to retry.
- **A new reactor** starts from the first event, so that it reacts to
  the whole history, unless it is registered to start at the new events
  only: then it is recorded after the events that can be read at that
  moment (one that commits later, or is held back then, is reacted to),
  and a reactor that has run before is left where it is. The moment is
  when the application migrates, so that an application that migrates
  before it serves reacts to every event stored from then on, or, for
  one that runs without migrating, when a process first runs the
  reactor. In a rolling deploy the first process to migrate with a new
  reactor, or to run it, decides where it starts. Migrating changes
  nothing for a reactor that has run, also when it is registered with
  other partitions: the processes of the deployment before may still
  run it, so the first process that runs it with the new partitions
  moves it onto them.
- **Process managers** react to events by issuing commands, possibly after
  a timer (e.g. after an order is placed, reduce the stock). The commands
  carry ids derived from the triggering event, so a retried reaction does
  not run a command twice. A reactor names its timers with the
  application's ids (an order's id), so a later event moves or cancels a
  timer by that id, in the same transaction as the reactor's progress;
  reacting to an earlier event again does not undo a later change. A
  request can set such a timer too, under a command id of its own, and
  cancel it.
- **Subscriptions**: other services follow the events over a Connect
  streaming RPC, from a position they keep, optionally only some stream
  types or events. A stream type is exposed either with its own event
  union, or translated into a separate union that is the contract with
  other services, so the domain's events can change without them; the
  translation runs as events are sent and stores nothing, it may leave an
  event out, and the metadata naming the domain's command and actor is
  left out with it. Each exposed stream type can let only some
  subscribers in, checked when a subscription starts; one asking for
  every stream type gets those it is let in to. A Go package does a subscriber's bookkeeping (its
  position, resubscribing, retrying its handler). Subscribing is the
  default way for another service to get the events.
- **Relays** publish the events to a message broker, for the services
  that read them there: the same events as a subscription sends, as they
  are or translated, each as one message keyed by its stream. A relay
  runs like a reactor (a lease, a position recorded in the database once
  the broker has a batch, retries, optional partitions by stream, pausing
  and resuming, starting at the new events only), so
  publishing is at least once, a message published again has the same
  id, and a stream's events are published in order. What publishes is a
  contract of one method, a package apart from the core, with an
  implementation for Kafka and one for Redis Streams, each in a package
  of its own so that only the applications using it get its client. A
  broker failing makes a relay fall behind and changes nothing stored.

## 7. Snapshots

Opt-in per stream type, for long streams. A snapshot stores the state, as
JSON, with a version of the state type; when the state type changes, old
snapshots are ignored and the state is rebuilt from events.

## 8. Telemetry

urdr reports spans and metrics through the OpenTelemetry API. An
extension, the `otel` package, sets the SDK up when the application starts serving:
traces, metrics and logs go over OTLP as the standard `OTEL_*` environment
variables say, each RPC is traced, and the application can bring its own
providers or set the SDK up itself. Without the extension urdr does not
depend on the SDK. A command's trace
continues into the background projections and reactions of its events, the
commands they send and the commands they schedule. An event sent to a
subscriber is traced in the subscription's request, linked to the command
that appended it. What runs with no request around it (the rounds of
projections, reactors and relays, the default adapter's sequencer, the
notices, the scheduled commands' runs, operators' requests, migrating
and rebuilding) has spans of its own, linked to the commands whose
events it handles, which are the parents of the statements it runs;
looking for work and finding none leaves no span.

Each process records what the application registered (its stream types
with their event unions' descriptors, projections, reactors and
commands) in the database when it starts running, and every ten minutes
while it runs, so that a console reading the database alone shows them
and decodes the events and scheduled commands. A stream type, projection
or reactor last recorded more than an hour before the latest recording is
taken as gone, as after a deploy renamed it; an event union and a command
stay, and while the application is down, what it last ran stays.

Operators see how far each background projection and reactor is (events
behind, and how old the oldest of them is), whether one stopped, whether
a reactor is paused, what was
skipped and how many scheduled commands are overdue, as metrics, from Go,
and through a Connect admin service that also counts the events stored
lately by stream type and case, rebuilds, resumes and
retries, pauses and resumes reactors, lists and cancels scheduled commands, lists the streams of a
type by the beginning of their ids, sends the events as they are
appended and shows a stream's state at a version and what that version's
event changed in it, that the `urdr`
command calls from a terminal, and that a web console, served beside it,
shows in a browser. Rebuilding and retrying need the application's code,
so the admin service records them as requests in the database, which a
process running the projection or reactor claims and runs: no process is
reached directly. Resumes and skips, pausing and resuming a reactor, and
canceling a scheduled command,
are done at once and recorded with the requests, so that the requests show
who did what. The admin service is served on an address of its own, apart
from the application's services, so that a mistake in the application's
access checks cannot expose it. A readiness check fails when the database
is unreachable or a projection stopped in that process; the application's
server answers it at `/readyz` without credentials, for a load balancer
or an orchestrator. The admin service
returns the events it reads as JSON too, so that the `urdr` command and a
console need no copy of the protos. The admin service can also be served
without the application, from the database alone, by a small command of
the application's own that opens its store (the `urdr` command links no
database driver, so that a new adapter does not grow it): everything it
reports and does goes through the database already, and it
decodes the events with the descriptors the application's processes
recorded there; a stream's state, which only the application's code folds,
is the one thing it cannot show. It and the application's admin server
can authenticate who uses them, with HTTP Basic or an OpenID Connect
provider whose roles, groups or domains say who operates and who only
reads, recording them as who requested what. An
application can serve gRPC server reflection, so that generic tools such
as `grpcurl` call its services without a copy of the protos.

## 9. Keeping scale-out possible

Operation on several nodes is not built ("Not in scope"). Several
processes of an application on one database work, and the design keeps
the rest open as follows. One part of it is built: an adapter's Signal
and Leases, described below, can be another service's, and `coord/redis`
is them on Redis.

- Application processes hold no state that another process would need: a
  stream's state is rebuilt from the database (or a snapshot in it), and
  concurrency is decided by the database.
- Projections, reactors and process managers record their position in the
  database, so another process can take one over; a process chooses which
  of them, and whether the scheduled commands, it runs, so requests and
  background work can be served by different processes.
- Changes are announced to the processes after they commit, those made
  while one announcement is being sent going together in the next, so
  that announcing does not make the commands of every process commit one
  at a time; a change left unannounced, by a process that stops before
  announcing it or a failure to send, is noticed within a second. The
  default adapter, by itself, announces a process's changes within the
  process and finds the others' by polling; given a Signal
  (`mysql.WithSignal`, `store/sql`'s `WithSignal`), it announces them
  through the Signal to every process, its own included, and polls for
  what the Signal lost.
- Where the adapter needs one process to do something for all (the
  default adapter's numbering of committed events), any process can do it
  and a row lock in the database decides which; locks held outside a
  transaction only avoid doing work twice.
- What is correct is decided by the transactions of the one database
  that holds the events, and by nothing else: a follower's position
  moves compare-and-set in the transaction of what its events made it
  write, the sequencer holds the log's row, a claim is taken in the
  transaction that reads it. Two parts work outside those transactions,
  and only make things sooner or spare work, so each can be given to
  another service by an adapter that takes it (`postgres.WithSignal`,
  `postgres.WithLeases`, `mysql.WithSignal`, `mysql.WithLeases`, and
  `store/sql`'s). Their contract is the package `coord`, apart from the
  database's (`store`), and `coord/redis` is both on Redis:

  | Part | What it does | Its own | When it fails, loses or disagrees |
  | --- | --- | --- | --- |
  | Signal (`coord.Signal`) | Carries what changed (events, a projection advancing, a schedule, a resume or a pause, a request, events waiting to be numbered) from the process that committed it to the others, after the commit, at most one publish every 5 ms; the process that committed tells itself in memory | PostgreSQL: `NOTIFY`. Default adapter: within the process, the other processes polling. SQLite: within the process (it takes no other) | The change is found by the next look at the database (every second on PostgreSQL, 100 ms on the default adapter): later, never lost. A service that does not answer costs a call a second at most |
  | Leases (`coord.Leases`) | Give a reactor's partition, and the default adapter's sequencing, to one process at a time | A lock of a database session | Two processes that both hold a lease do the work twice, and the database records it once: the other's transaction finds the position moved and rolls back. Reactions' side effects outside the database are repeated, as after any retry. A holder that can no longer keep its lease stops before the lease runs out. While the service fails, or gives no answer within a second, the adapter takes its database's locks |

  What is correct only while no one else does it keeps the database's
  locks whatever the Leases: a projection's batch (its transaction's
  lock), a rebuild, `Migrate`.
- A due scheduled command is claimed by the process that runs it, so two
  processes do not both run it; a claim left by a process that stopped
  runs out after a minute.
- An operator's request to rebuild a projection or retry a skipped event
  is a row in the database, claimed the same way by a process running the
  projection or reactor, which extends its claim while it runs; the admin
  service never reaches a process directly.

## 10. Failures and backups

Everything urdr stores, it stores in one transaction with what depends on
it, so a process stopping at any point leaves each command and
projection batch done or not done at all, and a reaction whose progress
was not stored to be reacted to again, its side effects outside the
database with it, as a relay's events are published again; the application goes on from there when it runs
again. A failure to decide (an outage, a lost race) is never recorded as
a command's outcome. A backup is one consistent copy of the whole
database, urdr's tables and the application's together; on PostgreSQL, a
logical dump restored into another cluster needs its transaction ids
moved past the dump's, which the adapter checks for when it migrates;
the default adapter (MySQL) depends on nothing outside its tables, so a
dump restores anywhere.
[OPERATIONS.md](OPERATIONS.md) details all of it.

## Not in scope

Multiple nodes, replication, partitioning, a control plane (a list of the
processes, or a way to command a process directly), exactly-once
publishing to a broker (transactions with the broker), brokers other
than those above, workflows written as one function that waits for
events or sleeps across them (a reaction records its steps, and no
more), and any mechanism whose only purpose is to enforce how applications are
written.
