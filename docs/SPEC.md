# urdr — Specification (draft 2)

urdr is a Go framework for building CQRS + Event Sourcing applications
easily, without having to think about the machinery.

Where the owner decided something, it is stated in §1. Everything else
follows the owner's rule: **choose what makes the better CQRS
implementation; where the better choice depends on the use case, let the
application choose.**

## 1. Requirements (from the owner)

- **Easy**: an application developer writes domain logic and read models in
  plain Go; the framework does the rest.
- **Single node is enough**: one application process and one database is a
  complete deployment.
- **Scale-out stays possible**: nothing in the design may prevent running
  more application processes later. Multi-node operation is not built now.
- **Go**.
- **Clients call commands and queries over Connect** (connect-go v2).
- **Commands and events are types defined in `.proto`.**
- **The database sits behind an adapter**, so another database can be
  plugged in; supporting more than one is welcome but not required. The
  first adapter is **PostgreSQL**; a **SQLite** adapter serves an
  application that runs as one process with its database in a file.
- **Each read-model table chooses when it is updated**: in the command's
  transaction (a client reads its own writes at once) or in the background
  (it may lag).
- **Everything else follows the rule above.**

## 2. What a developer writes

Commands, events and queries in `.proto`; state, command handlers and
projections in plain Go using the generated types. The developer API is in
[API.md](API.md).

**Testing**: handlers are tested as given events, a command, and the
events decided (or the rejection), without a database; projections,
reactors and queries against a fresh database per test, waiting until the
background work has caught up.

## 3. Commands

- **Streams**: a command names its stream by type and id (e.g. `cart-42`).
  A stream with no events starts at version 0 from the state type's zero
  value.
- **Execution**: loads the stream's state from its events, runs the
  handler, and appends the new events. On success the response carries the
  stream's new version and the events' global position.
- **Handlers only decide**: a handler decides events from the state and the
  command; it does not call external services. This is what makes
  re-decision (below) safe. Side effects belong in reactors (§6).
- **Commands on two streams**: a command may decide on two streams'
  states and append to both in one transaction, or to neither, for a
  decision that needs both to agree (a transfer between two accounts).
  This is the only consistency across streams besides unique values (§5);
  urdr does not take the tag-based (DCB) approach, which would trade the
  typed per-stream API for flexibility the owner does not need.
- **Concurrent commands on one stream**: optimistic concurrency. The append
  checks the stream's version; a command that lost the race is decided
  again on the new state. After a limited number of lost races in a row it
  fails with a conflict error.
- **Repeated commands**: the client may give a command an id (a field of
  the command message the application names), recorded in the same transaction as the
  append; whether a command needs deduplication depends on the use case, so
  without an id it is not deduplicated. A command sent again with the same id
  is not run again and gets the first result, including a rejection. Ids
  are kept forever by default; an application may set a retention period.
- **Errors** map to Connect codes: a rejection by the handler →
  `FailedPrecondition` (or `InvalidArgument` for malformed input); a
  conflict → `Aborted`; a unique-value collision (§5) → `AlreadyExists`.
- **Authentication / authorization** is the application's, through Connect
  interceptors. Handlers receive the request context, so they can check
  who is calling.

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
  application appends first.
- **Personal data** (a user asks to be forgotten, but their name is inside
  stored events) is the application's to design: it encrypts the fields it
  chooses itself, and a field that can be deleted is modelled as optional.
  urdr treats no data specially.

## 5. Projections and queries

- The developer creates read-model tables and writes the SQL; the framework
  passes the transaction and owns only its own tables (events, projection
  positions, command ids, snapshots).
- **In the command's transaction**: if the projection fails, the command
  fails. A `UNIQUE` constraint on such a table is how a value is kept unique
  across streams (e.g. two users signing up with the same email at the same
  moment: one command succeeds, the other gets `AlreadyExists`).
- **In the background**: runs in the application process. It never skips an
  event, including one whose transaction commits after an event with a
  higher position (guaranteed by the database adapter). Its table writes
  and its position update are one transaction. On PostgreSQL this means
  waiting for every older write transaction on the server to end, so a
  long one delays background work (never skips it). On an event it cannot apply
  it stops and reports the error rather than skipping the event.
- **Reading a stream**: its history (its events, a page at a time) and its
  state at any version can be read directly, without a projection.
- **Operating projections**: a projection given a way to empty its tables
  can be rebuilt (a background one starts over from the first event; an
  inline one is rebuilt in one transaction while commands wait). A stopped
  background projection can be resumed, or made to skip the event it
  stopped on; skipped events (also a reactor's) are listed and can be
  retried.
- **Queries** read the tables. A query may pass the global position from a
  command's response to wait until a background projection has reached it,
  so a client can read its own writes from a lagging table when it needs
  to.

## 6. Reacting to events

- **Reactors** run in the background like background projections, and do
  side effects (e.g. send a confirmation email when an order is placed).
  Delivery is at least once with retries, so a reactor must tolerate a
  repeat; its position is recorded only after it succeeds. A reactor can
  run in partitions by stream, so that streams are reacted to at the same
  time and a failing reaction holds up only its own partition.
- **Process managers** react to events by issuing commands, possibly after
  a timer (e.g. after an order is placed, reduce the stock). The commands
  carry ids derived from the triggering event, so a retried reaction does
  not run a command twice.
- **Subscriptions**: other services follow the events over a Connect
  streaming RPC, from a position they keep, optionally only some stream
  types or events. A Go package does a subscriber's bookkeeping (its
  position, resubscribing, retrying its handler). A relay to Kafka or similar can
  be built on it; the framework does not ship one.

## 7. Snapshots

Opt-in per stream type, for long streams. A snapshot stores the state, as
JSON, with a version of the state type; when the state type changes, old
snapshots are ignored and the state is rebuilt from events.

## 8. Telemetry

urdr reports spans and metrics through the OpenTelemetry API, so an
application sends them over OTLP to whatever it uses. A command's trace
continues into the background projections and reactions of its events, the
commands they send and the commands they schedule. An event sent to a
subscriber is traced in the subscription's request, linked to the command
that appended it.

Operators see how far each background projection and reactor is (events
behind, and how old the oldest of them is), whether one stopped, what was
skipped and how many scheduled commands are overdue, as metrics, from Go,
and through a Connect admin service that also rebuilds, resumes and
retries. A health check fails when the database is unreachable or a
projection stopped.

## 9. Keeping scale-out possible

Not built now; the design only keeps it open:

- Application processes hold no state that another process would need: a
  stream's state is rebuilt from the database (or a snapshot in it), and
  concurrency is decided by the database.
- Projections, reactors and process managers record their position in the
  database, so another process can take one over.
- A due scheduled command is claimed by the process that runs it, so two
  processes do not both run it; a claim left by a process that stopped
  runs out after a minute.

## 10. Milestones

1. (Done) Commands (§3), events with binary encoding (§4), projections and queries
   (§5), the PostgreSQL adapter, and the shopping-cart example application.
2. (Done) Reactors, process managers and subscriptions (§6).
3. (Done) Snapshots (§7) and upcasters (§4).
   Then: telemetry over OpenTelemetry (§8).
4. (Planned) What event sourcing commonly offers and urdr does not yet:
   - Rebuilding a projection: today its recorded position and its tables
     are deleted by hand, and it then starts over from the first event.
   - Event metadata: causation and correlation ids (which event or request
     a command and its events came from), and who acted. Today only the
     time an event was stored is recorded; a command a reaction sends
     carries its causing event's position only in its id.
   - Reading a stream's history: urdr reads it internally but exposes no
     API for it.
   - A stream's state at a past version: built internally (replaying a
     repeated command) but not exposed.
   - Deleting or archiving streams.
   - Subscribing to selected event types, rather than every event of the
     exposed stream types.

   The first three are likely needed first: rebuilding after a
   projection's logic changes, tracing what led to what, and inspecting a
   stream.

## Not in scope (unless the owner adds it)

Multiple nodes, replication, partitioning, a control plane, a Kafka relay,
and any mechanism whose only purpose is to enforce how applications are
written.
