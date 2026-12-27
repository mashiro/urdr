# urdr — Specification (draft 3)

This document describes the current contract. The
[third-edition design proposal](design/README.md) also covers planned
features and their [acceptance tests](design/EVIDENCE.md#reviews).

urdr is a Go framework for building distributed CQRS + Event Sourcing
applications easily, without having to think about the machinery.

§1 lists the requirements. Everything else follows one rule: **choose
what makes the better CQRS implementation; where the better choice depends
on the use case, let the application choose.**

Each App uses one `urdr.Cell` for its command outcomes, event log and
subscriber progress. The Cell represents one [FoundationDB domain](FOUNDATIONDB.md)
in one cluster or one PostgreSQL database. Both provide the same handlers,
atomic commands on one or two streams, conditional state and delivery
ordered by shard. Stream listings use the storage implementation's order.
Storage-specific diagnostics such as FoundationDB key placement are optional
and outside the shared Cell contract.

The optional [`urdr.Run`](API.md#10-the-application--testing) passes
`DATABASE_URL` to the opener supplied by the application. It opens the
Cell, builds the App, migrates and checks it before serving, and closes
the App before the Cell. Applications can control these steps directly.
With `urdr.New(cell)` the caller is responsible for closing the Cell.
Opening an App does not move data or change ownership.

## 1. Requirements

- **Easy**: an application developer writes domain logic and typed read
  models in plain Go; the framework handles storage, sharding, batching,
  pagination, event delivery, Actions, timers and operations.
- **Horizontally scalable, easy to operate**: one container and one Go
  process is a complete local deployment. Multiple stateless Go processes
  can share one Cell. An App uses a single log. No mandatory sidecar.
- **Grows with a shop**: a shop can start on one node and grow within one
  FoundationDB cluster without rewriting its business logic. Independent
  shops own their storage and workers.
- **Go**.
- **Clients call commands and queries over Connect** (connect-go v2), or
  through another web framework's handlers, which call them as Go
  functions; `httpjson` answers them over plain HTTP with JSON as a
  Connect server would.
- **Commands, events and queries are types defined in `.proto`.**
- **Storage sits behind the Cell contract**. The direct adapters are
  `store/foundationdb` and `store/postgres`. An HTTP client and an in-memory
  implementation for tests implement the same contract.
- **Read models belong to applications.** Current state is available
  immediately, and so are lists with one row for each stream (`List`), which the
  Cell keeps. For everything else applications own their connections and write
  read models in observers outside the command transaction. An asynchronous index
  can wait for delivery by token.

## 2. What a developer writes

Commands, events and queries in `.proto`. State, command handlers,
uniqueness rules (`Unique`), Views and Actions in Go using the
generated types. The developer API is in [API.md](API.md).

**Testing**: handlers are tested as given events, a command, and the
events decided (or the rejection), without a database. An Action is tested as
an event, the commands it sends and the timers it sets
or cancels, with the commands' outcomes as the test says. Test
Views, Actions and queries against each Cell, waiting until background work
has caught up. The integration suite uses a fresh PostgreSQL database
for application data in all three configurations.

## 3. Commands

An App may opt into [speculative execution](API.md#speculative-execution)
for a pure decision. The first attempt may use an unverified cache prefix.
Only the authoritative command outcome and stream version determine whether
it commits. Ordinary calls retain their lookup order.

- **Streams**: a command names its stream by type and id (e.g. `cart-42`).
  A stream with no events starts at version 0 from the state type's zero
  value. Every stream maps deterministically to a logical shard
  (`fnv32a(stream_type, "\x00", stream_id) % shard_count`, default 64).
- **Execution**. The App folds history, runs the handler and submits its
  decision. The Cell checks every expected version, including streams
  with no new events, and commits the outcome with any events, snapshots
  and unique changes. PostgreSQL retries serialization conflicts
  (SQLSTATE `40001`). A successful command returns the new version and
  a source-scoped token for all events it wrote.
- **Events kept in memory**. A bounded, sharded cache holds immutable
  event bytes and optional snapshots with their state version. Ordinary
  commands refresh the cached prefix before deciding. On a lookup miss,
  the Cell may include the first page after that prefix. A version conflict
  refreshes the state before a new decision. An identified pure command
  can opt into a speculative first attempt on its cached prefix. A replay
  loads the state at the versions recorded in the outcome.
- **Handlers only decide**: a handler decides events from the state and the
  command; it does not call external services. This is what makes
  re-decision safe. Side effects belong in Actions (§6).
- **Inputs from outside the stream**: what a decision needs from elsewhere
  (another service, another database, an index, another stream's state) is
  loaded before the handler, once per run of the command, and passed to it;
  a re-decision reuses it, unless it comes from rows of a list that have
  changed (§5). Loading only reads. A failure to load is no
  decision, whatever its code is.
- **The time and stream id of a decision**: `Now` is one time for the whole
  run of a command, in its authorization, loader and handler, also when it
  is decided again after a conflict. A later attempt under the same command
  id is another run. `StreamID` is the id of the first stream, also one the
  command makes.
- **The time of an event**. The writer records its time. Stream version
  and shard position determine order. Clocks can differ across writers,
  so events on different shards have no guaranteed time order.
- **Creating a stream**: a command may name the new stream's id itself
  when the request names none, and reports it; repeated with the same
  command id, it reports the stream it created the first time.
- **Commands on two streams**: a command may decide on two streams'
  states and append to both in one transaction,
  or to neither, for a decision that needs both to agree (a transfer
  between two accounts). When the two streams belong to different shards,
  PostgreSQL updates them in ascending order to prevent deadlocks.
  The returned `token` covers the events on both streams. This is the only
  consistency across streams besides unique claims (§5); urdr does not take the
  tag-based (DCB) approach.
- **Concurrent commands on one stream**: optimistic concurrency. The append
  checks the stream's version; a command that lost the race is decided
  again on the new state. After a limited number of lost races in a row it
  fails with `Aborted`. Within one App, commands on a stream are decided one
  after another in the order they came, after they loaded their input. A
  command on two streams waits for both in a fixed order. The number that may
  wait for a stream is limited. One more fails with `ResourceExhausted`, is not
  decided and can be sent again. A cancelled command leaves the queue. Nested
  commands in the same context skip the wait. The queue only avoids lost
  races. The Cell always checks the versions. A command may also name the version the client
  expects the stream at (`WithExpectedVersion`): at another version a
  client's command fails with `Aborted` without being decided; a command an
  Action sends or a scheduled one is rejected with `FailedPrecondition`
  and recorded as its outcome.
- **Commands on a new or an existing stream**: a command may require its
  stream to have events or to have none. Otherwise it is rejected with
  `NotFound` or `AlreadyExists` without running its handler. The append
  checks the version the decision saw, so of two concurrent creates of a
  stream one is accepted.
- **Repeated commands**: the client may give a command an id, recorded in
  the same transaction as the append; without an id it is not
  deduplicated. A command sent again with the same id appends nothing and
  gets the first result, including a rejection and its structured error
  details. An ordinary replay bypasses the loader and handler. The first
  stream scopes the ID. Reuse on that stream with a different command or
  payload returns `InvalidArgument`. The recorded decision also answers a
  lookup that does not run the command, with the same authorization, and
  outlives the stream. Explicit IDs are retained forever
  by default. A positive duration has a ten-second minimum. The lifetime
  of an internal result is one hour or the configured duration if shorter.
- **Decisions after deletion**. The same transaction as a prepared decision
  records a permanent fingerprint, committed versions and rejection bit.
  The fingerprint binds the epoch, ordered targets, operation, ID, input and
  deadline within the Cell. After either target is deleted the authorized
  lookup can still reconcile the exact request. It returns no token or
  rejection body. A restore can lose this evidence with the decision.
- **Sending a request again**: a request can be prepared before its first send.
  It then holds the application's source, the epoch of its database, the
  operation, the rules that choose the streams, the command id, a digest of
  the input and, if the server forgets outcomes, the time until which it
  decides the request. The server decides it only while all of these match,
  and keeps the outcome of the request at least until that time. That includes
  an outcome that the same command got before without being prepared, from
  when the request finds it. The clocks of its processes may be one minute
  apart. The time comes from the request and not from the retention of the
  server that it reaches, so servers with different retentions decide the same
  requests. Within that bound, no process decides a request that another one
  reported as expired, also not with an attempt that began before and was held
  up. A server that cannot make sure of that says so instead. It returns an
  outcome that it still has to the request, and reports that there is none
  only after it checked that it has forgotten none. After a restore a prepared
  request can find the outcome that the backup kept. It is never decided in
  the new epoch, and a missing outcome is reported as unknown. When the rules
  differ, the server refuses the request and does not look on another stream.
  A client asks the server for these values for each new request, or uses
  values that the application fixed, and never changes them afterwards.
  Preparing, looking up and executing such a request use their own service,
  never the command's RPC. A server without the service decides nothing, no
  server runs a command for a question, and no interceptor sees a question as
  a success of the command. A prepared request that arrives on another RPC is
  refused before any code of the application sees it. A server offers this
  only for the commands that it names, which must have an authorization. All
  three take that permission first. An interceptor or handler that changes
  such a request makes the server refuse it before it decides. A request that
  was not prepared is only deduplicated by its command id.
- **Commands on one stream take turns** in one process. A limited number may
  wait for each stream. One more is refused before it loads its input. A copy
  of a request that waited for the first one gets the first one's outcome. A
  command that waited only for others does not look for an outcome again.
- **What an error proves**: a rejection carries the record of its decision:
  source, epoch, stream, command id, operation, input digest, outcome and
  versions. Only an error whose record matches the request proves that the
  command was rejected. A code alone proves nothing: a rejection by the
  handler and a conflict over a unique value can both be `AlreadyExists`. A
  server never passes on a record that it did not confirm.
- **Errors** map to Connect codes: a handler rejection is a Connect error
  with its code; a conflict → `Aborted`; a unique-value collision (§5) →
  `AlreadyExists`. Any other error from the handler is `Internal` and is
  not recorded under the command id.
- **Authentication / authorization** is the application's, through Connect
  interceptors or `WithAuthorization`. For requests it runs on every
  attempt, including replays, and a denial records no outcome. For an
  Action or a timer, a denial is recorded and a retry gets the saved decision.

## 4. Events and Sharded Log

- Each stream type's events are one proto message with a `oneof` (a closed
  union), stored in binary protobuf so proto evolution rules apply. Each
  case is a message with the default, length-prefixed encoding.
- **Sharded log**. Every event belongs to its stream's shard. The storage
  gives it an ordering key, and the keys of a shard increase in the order of
  its events. The log width is fixed at setup.
- **Event addressing**:
  - An opaque, source-scoped position identifies each event in history,
    delivery, failures, `caused_by` and admin inspection.
    A consumer must preserve the whole position. It names the source, the
    epoch of the commit, the shard and the ordering key, and never changes. A
    restore starts a new epoch, so two restores of one backup never give two
    events the same position. Only the storage adapter knows what the key
    contains. A log has at most 1024 shards, a source 512 bytes, an epoch 13
    bytes and a key 255 bytes, and an adapter can allow less.
  - Natural identity `(stream_type, stream_id, version)` is immutable
    across restores and used to derive idempotency keys.
  - An opaque command `Token` lets a query wait on only the shard(s) a
    command wrote. It names the source, its epoch at the commit, and for
    each written stream the first and last version and the last position.
    A replay of the command ID returns the same token. The Cell signs it
    and refuses a changed, partial or foreign one, one from before a
    restore, and one whose query period is over. Event positions include
    the source too, but are not tokens.
  - Subscription `Cursor` is an opaque shard-watermark token encoding the
    last position seen per shard, its source and the current epoch.
- **Concurrency**. The Cell can commit independent shard writes without
  serializing them on a global counter. Logical shards share CPU, network
  and storage capacity. A hot stream still has one version to update.
- **Schema changes** beyond proto's rules use registered upcasters; stored
  events stay as written. An upcaster has a version. Each reader converts an
  event once. Kept state and snapshots of another version are not used.
- **Metadata**: every event records its command name, run id, causing
  event's position (`caused_by`), correlation id, and actor.
- **Deleting a stream**: a stream's events, snapshots, unique claims, and
  steps can be deleted once every subscriber started in the Cell and
  every subscriber registered in the deleting App has passed its last event
  on that shard. A caller may explicitly exempt names for one deletion,
  accepting that those subscribers can lose unread events. The storage
  transaction checks progress and marks the stream deleted together.
  Concurrent registration and deletion can occur in either order. A
  subscriber started first is protected. One started after deletion
  cannot recover deleted events. Outstanding grants may contain copies.
  A deleted stream's ID is never reused.
  A deleted position still counts toward progress and cumulative activity.
  Replay and new grants skip its contents. Under
  PostgreSQL `SERIALIZABLE`, `Delete` and `Append` on the same stream
  serialize automatically. A command that only reads a stream, or its row in
  a list, is decided before the deletion or not at all. The same holds for the
  closing and the decision of an [erasure](API.md#erasing-a-stream). Another process that keeps the stream's events
  in memory answers `StateAt` at a version from them until it runs a
  command on the stream or drops them.
- **Personal data** is the application's to design (field encryption,
  optional fields). urdr treats no data specially.

### Emission contract

The emission contract of a Cell says which events writers may store and who
has to process them. It holds, for each stream type:

- the event union and the stored cases by number and name,
- the version of the upcaster and the cases it can turn each case into,
- the version of the claim rules in each namespace,
- the [required processing](#6-reacting-to-events) and its owner.

**Checking.** Every shard has a small control record with the epoch and the
number of the active contract version, also when the shard has no event. A
transaction that writes a shard compares the record there, in the same
transaction, with what the writer sent. One transaction reads one control
record for each shard it writes. It reads no subscriber and calls no other
service. A cached stream, a snapshot or a reused read version never grants the
right to write.

The Cell refuses a decision of another epoch or contract version, an event
case that the contract does not have, a case whose name and number disagree,
data that is not one message under the number of its case, a claim without a
rule, and a writer whose upcaster or claim rules have another version. A
refusal stores nothing, not even an outcome. A saved outcome is still returned
to a retried command of the same epoch. Work is granted, acknowledged and
recorded only on a shard that a halt has not stopped. An App reads the
contract again when the Cell refuses its version, and sends the decision once
more if its own rules still hold.

A connection belongs to the epoch that it was opened under. After a
[restore](OPERATIONS.md#restoring-an-earlier-state) the Cell refuses every read
and write of an older one, directly and over HTTP. So an App never stores a
decision that it made from the state before, even at the same stream version.
The command fails with `Aborted`, which is not a decision. The App does not
decide it again: an attempt whose answer got lost may have succeeded before the
restore.

A handler can go on after a restore because of a former event and use an App
that was opened later. The source and epoch of that event travel in the context
of the handler and in the `ActionContext` or `Delivery`. The App compares them, and
refuses the commands, timers and steps that come from another epoch. It cannot
refuse what it cannot recognize: input without either of them, and values that
were read before the restore. The Cell carries that out like new work. Stop
every process before a restore, as
the [procedure](OPERATIONS.md#restoring-an-earlier-state) requires.

A stream type that no App has declared is not in the contract. The Cell stores
its events as before.

**Unknown events.** A release decides only on a state with every event that matters.
While releases run beside each other, a stream can have an event that one of them does
not know. That release refuses the commands that depend on the stream with
`Unavailable` and the reason `EVENT_UNKNOWN`, and records nothing. The refusal holds
for:

- the streams of the command, also both of `NewCommand2`;
- the state that the authorization, `Load` or the handler of a command reads, or the
  handler of a View or an Action;
- the rows that a command decides on. They do not tell of such an event, so the
  contract does. It keeps a new case as unused until a command is about to store the
  first one. That command changes the contract before it commits, if the contract lets
  it store the event at all, and every decision names the contract that it is sent
  under. When the contract has changed since the decision, the release looks at its
  rows again. So none that commits later was made on rows without the event.

An application can say that an event does not matter (`Ignorable`), which the contract
keeps for good. A snapshot of a release without the event says that it leaves the event
out. Only a release that does not know the event either uses it. A release can say that
it only reads one (`ReadsOnly`). When it runs everywhere before the one that stores
the event, no command is refused. The check before a deployment
(`ops.CheckEmission`) requires that such a release has come first and that no process
runs any more that does not know the event.

Each process has a record in the Cell with the event cases that its release knows. It
writes the record before its first commit and renews it every 15 seconds. The Cell
forgets it when the process stops, or after a minute without a renewal, by the clock
that the Cell uses for its grants. A refusal reads these records after the command was
refused, and gives the reason `EVENT_KNOWN_NOWHERE` if no process knows the event. No
decision depends on the records, and a commit goes on if its process cannot write one.
A wrong record costs a client its search or makes it end early.

An upcaster does not get an event that the release does not know, so it cannot hide one.

A prepared request that is refused can be sent again to any process: its command ID
keeps it from being decided twice. The generated client does so for up to ten seconds if
a process runs that knows the event, and the server closes the connection that it
answered on. A command without an ID is
refused for this reason only if no commit of it may have gone through. Otherwise its
outcome is unknown, and the error says so. A handler of an Action that meets such a
refusal leaves its event to a worker of a later release. The failure names the event
that the worker did not know, and each worker names the ones it knows, so the Cell
offers the retry to a worker that knows it, and at once. A decision of an Action can
leave out an event that is declared ignorable, so its worker counts such an event as
known. A tracked View has to apply every event that it takes, so its worker knows only
those in its own code. A worker that names an event and still cannot handle what waits
for it stops naming it until the emission contract changes or it handles one of the
others. A worker that is behind gets
the event only if the unknown event is of another stream, because that one can be
deleted. It does after 30 seconds. When more than 240 streams of a shard wait for the
same event of other streams, it does after 125 milliseconds for each of them, so these
tries take a bounded part of the time however many wait. When one of them succeeds, the
worker asks for the others at once. It counts as no failure and is never given up.
A scheduled command is tried again two seconds after each refusal, which is no attempt.

**Changing.** An App that starts adds what cannot contradict a stored event: a
new stream type, a new event case, and the processing required for them. While
the owner of that processing has not started or has a damaged lane, the App
leaves out its stream type and goes on with the others.
Every other change is an operation with an ID that the caller chooses:

1. *Begin* closes the affected events for all writers. Only then does it
   record the end of every shard as the cut. An event that a slow writer
   stored in time is at or before the cut.
2. *Rebuild* applies the new claim rules to the stored events, if they
   changed. The new claims are kept apart from the active ones. Two streams
   with one value end the operation without a change. Until activation nobody
   can claim, release or look up a value in the namespace. The rebuild goes
   in pages. A stream that is deleted between two of them loses only its own
   claims.
3. *Activate* requires that the owners of required processing have handled
   the events up to the cut, if the upcaster of their stream type changes or
   their obligation ends. An owner that has a parked stream on a shard with
   events up to the cut is not done, also when the stream is parked for an event
   after it. An owner with a halted lane has to be repaired first, on whatever
   shard, because the Cell no longer knows its position there. *Activate* then
   makes the new contract the active one on all shards in one transaction.
4. *Abort* opens the events again under the former contract. It also gives
   groups that are changing hands back to their former owner. It is possible
   until activation. It is also the way out when an owner has to store a
   closed event before it is done, which the Cell cannot foresee. The change
   reports the failure of the owner while it waits.

The release that begins an operation has to know every stream type with claims
in a namespace that it rebuilds, and every case of that type that may have been
stored. The Cell refuses the operation otherwise, before it closes an event. A
stored event that the release cannot read during the rebuild ends the
operation without a change.

The Cell stores the definition of a version before any control record names
it. A version never changes. A change of the upcaster or the claim rules
closes the stream type. A change of required processing closes only the
stored cases that can turn into a required one. When the upcaster does not
say which cases it changes, that is the whole stream type. Repeating a step
returns the state of the operation. A step of another epoch, operation or
number changes nothing, and the ID of an ended operation never starts
another one. A restore keeps the contract and a running operation, which the
new epoch can complete or abort. The Cell runs one operation at a time.

**Handing groups over.** An operation can give a View or an Action another
registration, and move processing IDs of an Action to new Actions. The Cell
refuses it at the beginning when the new owners could not go on with the work:
if the kind, the event union or the place of a View's data changes, if a
conversion changes that the operation does not change in the contract too, if a
split would separate work whose order counts across streams or handlers that
share timers, if a new name or
processing ID is in use, and if the change drops work without naming it. Two
stages come between the rebuild and the activation:

1. *Freeze* first stops new grants and renewals of the groups. A worker may
   finish what it has. Once no grant is valid, the Cell takes the grants away in
   the transaction that also checks again what the former owner has to finish
   itself: the events up to the cut whose work the new registration drops or
   converts in another way, every effect without a known outcome, every
   omission of a View's update without a result, and for a new shard order every parked stream. If something is left, the former owner goes
   on until it is done.
2. *Move* gives each group that splits off the position, the parked streams and
   the skips of the first one, in pages. A repeated page changes nothing. The
   copies count as records of the new group from the start, so the deletion of
   a stream finds them. Nobody works on either group. Steps, timers and effect
   records need no copy, because their keys have the processing ID and not the
   group.

*Activate* then changes the registrations, the owners of the processing IDs and
the contract in one transaction. At every moment the Cell gives grants to at
most one owner of a processing ID. After the fence, no acknowledgement, step,
timer or effect record of a former grant gets into the Cell. A request that a
worker has already sent to another system is outside this rule.

A condition on a View stays with the processing ID. The activation makes the
group that has the handler a dependent of the View and removes one that has no
such handler left, in the same transaction. Until then the View asks the former
group, which has every event that a new owner can still wait for. A switch and
a handover exclude each other. A stronger condition covers only events after the
change. The Cell closes these events first, and the former owner finishes the
stored ones. A new contract of the public generation has to keep the events of
all dependents.

No skip can begin while a group is frozen. A handler that was required and is
optional in the new registration counts as dropped work, because it no longer
promises to handle the events.

Required work that the new registration drops without naming it keeps its
obligation without an owner. Its events are closed until an operation gives
the work to a registration that has the handler, or ends it by name. No release
can pass such an event as out of scope.

A new version of an upcaster changes which state, claims and work follow from
the stored events. Processes of the former release cannot store events of the
type afterwards, nor receive work with them. Processes of the new
release wait in the same way before activation.

## 5. Read Models, Uniqueness, and Queries

- **Lists** (`List`): one row for each stream of a type, made by a function
  from its state. The Cell stores the changed rows in the transaction of the
  events, with a copy for each index, and commands on different streams do not
  conflict over a list. A page includes every command that returned before the
  read, in the order of a value and then of the stream ID. Its rows are of one
  moment, unless another release has left more outdated rows than a response
  tells.
  A list has versions. The emission contract names the ones that the Cell keeps,
  at most four of each list. Registering one closes nothing: a release makes the
  rows of the stored events while all commands go on. A command stores the rows of
  the versions that its release can make. For the others the Cell marks the stream
  in the same transaction. A reader gets the marked streams with their versions
  at the moment of the page, makes their rows from the events and leaves out the
  stored ones. A row that arrives after the stream has changed again leaves the
  mark there, so a mark never goes too early.
  When more rows are outdated than a response tells, a reader goes once through
  the marks there are at its call. The page then has every command that returned
  before the call, and rows of later ones may be there or not. Each stored row
  has the version of the stream that it was made from, so an older one never
  replaces a newer one, and reads end however many commands there are.
  Processes record the versions they use, and one that nobody has used for 24
  hours goes. They also compare stored rows with what their code makes, because
  the version cannot tell that a function has changed.

- **Decisions on lists** (`RowsBy`): the Cell stores the events or the rejection
  of a command only if the rows under a value are the ones that it was decided
  on and no row of that version of the list is outdated. It checks this in
  the transaction of the decision, so a row that another command adds at the
  same time counts too. A command that is refused loads the rows and is decided
  again. Commands under other values do not conflict. Several values are checked
  together, at most 16.
  Within one App a command that was refused is the next one on its values. Others
  that decide on them get in line, and those that only change them wait at most
  100 ms. Between processes nothing gives an order. A process that loses again and
  again leaves pauses for the others, and a command that has used up its attempts
  fails with `Aborted`, which records nothing.
  While releases with different versions of the list run, each decides on the
  oldest complete version without outdated rows that it makes. A release that
  makes the former one as well (`WithFormerList`) shares it with the release
  before. Each version in the contract names what its rows come from: the event
  cases, the upcaster and the version of the state in snapshots. A release
  stores a row of another version only if it is the one that the release of that
  version makes. For a release that knows fewer events it leaves these events out.
  Once a stream has one that matters, no release decides on such a version.
  If the state has another version, the application says that the rows are the same
  (`WithSameRowsAsState`). For a list with such commands, adding or removing
  snapshots counts as saying so. The new release then compares each stream with the
  stored row while it fills its own version, and the fill does not go on past a
  difference. It compares the streams that the former release changes later when it
  makes their rows, at the latest before the next process serves. It stores no
  row of the former version before the fill is complete. A difference that
  only later events show is reported by the checks of both releases.
  Of two releases whose commands decide on the list, the second does not start if
  neither makes the rows of both, apart from a list whose stream has an upcaster and
  a new event. With that, and beside a release without the list, decisions stay
  correct, but can be made again and fail in the end with `Aborted` or `Unavailable`.
  This holds for the rows that a release reads and the rule that it has.
  While a release with another rule or another row function runs, each command
  obeys the rule of the release that decides it. The rows can then break the
  rule of the other one.

- **Application-owned read models**: a dedicated View may deliver
  ordered batches for one stream type within a shard. A successful handler
  acknowledges the entire batch. A failed attempt may repeat writes.
  Receipts and effects belong in the same destination transaction.
  `ApplyOnce` filters out events with a receipt. The application supplies
  the transaction and stores the receipts, in any database. `receipts/postgres`
  does both for a read model written through `pgx`.
- **Tracked Views** (optional): one generation of a View commits its updates
  together with one record per event, under the View's name, the generation's
  random ID and the event's position. A record is `applied` or `omitted` and
  never changes, and an event with one is never applied again. The store
  accepts operator requests only for the public generation. Recovery can
  restore confirmed omissions into a private generation before publication. An update
  and an omission compete for the same record. The first commit wins. The
  Cell accepts an operator skip only for an opted-in tracked View. Its
  contract fixes the identity of the ledger. Once the public generation has
  one, the Cell refuses a new generation and a switch with another ledger. It
  first blocks generation changes and new dependencies and checks that
  no dependent Action needs the event. It reserves the failure and revokes the outstanding grant. Before requesting
  an omission the operator records intent outside both databases. Only
  after that ledger confirms the committed result may the Cell release
  the failure and record the operation. Ordinary updates need no ledger
  access. Registration restores confirmed omissions for surviving events
  before delivery can start. A new generation must replay applied events
  to produce its own evidence. A dependent Action must have passed any
  exclusion before that generation can take over. The stream's
  current event, converted once from the stored bytes, decides whether the View
  applies it. The contract of a generation is immutable and covers the stream
  types, cases, conversion versions, revision and order. The application's database
  stores it with the Cell's source and epoch, and the Cell binds the View's
  progress to the generation's ID. Either side refuses the other when they do not
  match. The application's database accepts updates and publications of one epoch
  per source, checked in the transaction that commits them. The first
  registration in a later epoch of the same history moves it forward, and waits
  for the updates that run. Only an operator moves it to another history. A
  restore of the Cell thus ends every earlier generation. Until the application's
  database has the new epoch, an old process can still commit there what the Cell
  had delivered to it. The two databases never commit together. The
  first generation that the Cell accepts becomes public, and a refused one never
  does. Only an operation replaces it (see *Switching generations*). Registration can be repeated after any interruption. An event whose case
  a release does not know fails, unless the View selects other cases and the
  stream has no conversion. An ordinary View stores none of this.
- **Erasing a stream from the Cell and its Views**. `Delete` works on the Cell
  alone, and refuses a stream that a [tracked View](API.md#tracked-views)
  applies. An erasure is an operation with an ID that also covers these Views,
  with every generation that has a position, retired ones included.
  1. *Close*. The stream takes no commands. The operation fixes the Views that
     take part. It excludes a switch of them, and no subscriber can start that
     would still get events of this stream type.
  2. *Prepare*. Each application tries its part in a transaction that it rolls
     back. If a View has to be rebuilt afterwards, the Cell also closes the events
     of the Actions that need its public generation, and waits until they have
     handled the stored ones, also of other streams. If an earlier erasure has
     already left the View without a public generation, the Cell does neither.
     Such events wait for the rebuild, which waits for the end of the erasure.
  3. *Decide*. One transaction of the Cell checks that everything has handled the
     stream, apart from generations that are retired or that an erasure has made
     useless, and that no scheduled command targets it or comes from one of its
     events, and marks it erased. A reservation made at the same time either is
     refused or holds the decision back. Like a deletion, it is refused while a
     send for one of the events has no recorded outcome, also of an ignored
     subscriber and of an event that was delivered after step 1.
     Afterwards no worker gets the events or records work for them, although they
     are still there. A replay, a subscription and the operator's reads of the log
     leave them out too, and their positions and cursors stay valid. Only a read of
     the stream itself still finds them, because the next step needs it, and a
     list of streams still has its ID and version. An abort before the decision leaves the stream as it was.
     There is none afterwards.
  4. *Erase*. Each application erases its tables and turns the evidence of the
     events into `ViewErased` in one transaction, so a late update finds nothing
     to apply. Then the Cell removes the events.

  Every step can be repeated and compares the epoch and the stage. The
  application can keep a ledger that no restore takes back. The operation is
  recorded there before its decision, and its decision before anything is erased
  from a View. An abort is recorded before the stream opens. The guarantee
  ends at the registered Views. urdr does not know of other copies, of data that
  was already read or of effects that were already sent.
- **Switching generations**. An operation makes another generation of a tracked
  View public. The application's database holds one record per View with the
  public generation, the retired ones and the last operation. A transaction of
  that database decides the operation, and the Cell follows once it has read the
  committed decision. An operation has an ID and a number, and every step
  compares them, the epoch and the stage in its transaction, so a late or
  repeated step changes nothing.
  1. *Close*. The Cell closes the events of the Actions that need the public
     generation and gives neither generation new work.
  2. *Cut*. In one snapshot the Cell finds the end of every shard. Both
     generations go on up to there.
  3. *Prepare*. Both have handled everything before the cut, and the Actions the
     events that needed the former generation, with no stream parked.
  4. *Freeze and compare*. The application's database takes the authority to
     write from both, waits for running updates and lets the application compare
     them in one snapshot.
  5. *Publish*. One transaction makes the new generation public, unless the
     operation was aborted or data was erased since the freeze. The Cell then
     opens the events and both generations go on.

  An abort is possible until the publication and restores everything. A generation
  that an erasure has made useless still gets no events after it. Switching
  back is another operation. A generation is retired explicitly and never when an
  Action still needs evidence that only older generations have. A *rebuild*
  replaces a generation that is lost or can get no more events. It stops the
  Actions that need the public generation instead of waiting for them. They go on
  under the same processing IDs and need a generation with the same handlers that
  has evidence of all their open events. A restore of the Cell in the middle
  leaves an operation that can only be aborted. One operation runs per Cell,
  together with those of the [emission contract](#emission-contract).
- **First-class cross-stream uniqueness (`Unique`)**: declarative claims
  and releases bound to stream events (`Claim`, `Release`, `ReleaseAll`),
  committed with the command's events and outcome. A Cell limits each
  namespace and value to 512 UTF-8 bytes and each command to 256 changes
  across both streams. Each claim or release of one value counts once.
  `ReleaseAll` counts once regardless of the number of values held.
  Exceeding the command limit returns `ResourceExhausted`. A stream can
  hold any number of values. `ReleaseAll` advances the generation of one
  stream and namespace. Deletion invalidates all its namespaces at once.
  A new owner can claim the value as soon as the invalidation commits.
  Cleanup runs in bounded pages and cannot revoke a newer claim.
  Collisions return `AlreadyExists`. `Lookup` checks a bounded number of
  keys to resolve a value to its current stream ID. A stream type has one
  claim rule per namespace, with a version. Stored events have claims only
  under the version of the [emission contract](#emission-contract).
- **Reading a stream**: history (with version cursor and newest-first
  support) and state at any version are read directly from the stream.
- **Queries** read stream state or call application handlers. Generated
  queries with `after` can wait on the View that feeds the index. Queries
  with `applied` need evidence from a tracked View for every event of the
  command that the View applies, on both streams. They ask the Cell about the
  public generation alone. They then check the evidence, check that the
  generation is still public and read, in one snapshot of the application's
  database. After that they ask the Cell again, and do not answer if it was
  restored or the token expired. A query without a token asks the Cell only then.
  They distinguish an event that waits from one that is out of range, omitted,
  deleted or without evidence, a command without targets or events, and a
  database that cannot be read. None of these counts as applied.

## 6. Reacting to events

- **Views and Actions** share the grant and checkpoint protocol below. A
  View updates an application-owned read model. An Action runs named
  handlers in registration order for each event. Handlers are required by
  default. Only an Action handler declared with `WithOptionalProcessing`
  can return `Skip` as success. It declines its own work, runs again on
  redelivery and leaves every other handler responsible for its own work.
  Any failure retries the event, including earlier successful handlers.
  An Action can skip a failed event by operator request or a registered
  give-up deadline only if every matching handler is optional and no send
  at that position awaits a decision. One transaction records the skip
  and revokes the grant. A later grant cannot reserve another send at
  that position. With `ops.RecordSkips`, the Action records intent outside
  the backup first and confirms it after the Cell commits. The contract
  fixes the identity of that ledger. The Cell checks that the skip still
  belongs to the registered contract and ledger when it revokes the grant.
  For Actions and Views, each write and scan checks the identity of the
  opened skip ledger. A retry confirms a result only on its original ledger.
  A restart, a replacement and a split
  are refused with another one. After a restore,
  a confirmed skip prevents delivery to those processing IDs at that
  position, including under a new group name. An unresolved intent
  prevents the affected group from starting.
  Fixed groups reject copied starts. Views reject automatic give-up.
  Only a tracked View that explicitly allows omissions accepts an operator
  skip through its own API.
  Returning `Skip` from a required handler fails the event.
- **Registration**. The first start of each fixed group atomically binds its
  subscriber name, kind, code revision, batch mode, ordering policy, ordered
  stream types, event unions, cases, processing IDs and optionality, and for a tracked View
  the ID of its generation and how each stream converts stored events. Each Action
  processing ID belongs to one group in the Cell. Registration checks
  ownership, stores the contract and creates all lanes in the same
  transaction. Only an operation that [hands the group
  over](#emission-contract) changes the stored contract. A mismatch fails
  registration, naming the difference, and a pull with the wrong contract
  receives no grant. A stored contract that is lost, or that contradicts the
  subscriber's lanes, is `DataLoss` and never a free name. `Migrate` fails on a mismatch. `Run` leaves the refused
  group out and runs the others. A group with another contract
  stands by until an operation gives it to that process. These checks assume trusted
  workers and a Cell server that supports fixed groups.
- **Required processing**. `WithRequiredProcessing` makes the required handlers of a
  View or an Action part of the emission contract. A case that a handler
  requires can be stored only while the contract names an owner for it. For
  a stream type that has events, the obligation starts after the cut of an
  operation. Removing the handler from the code does not remove it from the
  contract. An operation ends it when the caller names it. A tracked View cannot
  have the option, because each generation would be another owner. The contract
  proves that the owner is registered and has passed the events up to a cut.
  It does not prove that a handler wrote its data.
- **Waiting for a View**. A handler of an Action can require that a tracked View
  has applied the event, in the public generation or in any that the release
  names. The condition is part of the contract of the group. Registration checks that
  the View applies every event of the handler from the Action's start on. The
  check reads the public generation and the evidence in one snapshot before the
  handler runs and locks nothing afterwards. An event that waits gives back its
  grant and parks its stream. It is looked at again within two seconds and never
  counts as a failure. Evidence that is lost or an omitted update is one.
- **Action keys** derive from the source-scoped event position, processing
  ID, effect name and optional item ID. An item can be any string. An empty
  item differs from none. Keys survive worker changes and retries. The
  destination must deduplicate them. An application that uses the key
  directly supplies its own evidence of delivery.
- **Remote sends** of an Action use `RemoteCommand.Send` or `SendItem`.
  The source Cell checks the grant, event and processing ID and records
  the prepared request and attempt together. Only the winner sends.
  A second transaction records the decision under the current grant and
  attempt. A redelivery with a pending attempt queries the destination
  before retrying that exact request. A lost answer does not establish
  rejection. A confirmed decision survives a worker restart. The transaction that
  records it removes the request from the record. The rest of the record stays as
  long as the outcome of a command of the Action. The first
  recorded request is the one of the effect for `Send` and `SendItem`. A release
  whose handler sends another one, or to another destination, goes on with the
  first. The App knows its destinations before it runs. An event whose recorded
  destination it does not have waits for a release that has it. A pull names
  the events that have a pending send, and the worker finishes the sends that
  the handlers left out after these have succeeded. The Cell
  refuses an Ack that would pass a pending send. The worker can still
  park the stream, and other streams can advance. Even an ignored
  subscriber's undecided send blocks deletion of its source stream. A source
  restore blocks new attempts for events from an earlier epoch. While the
  subscriber is paused or frozen and no worker holds a grant on its lane,
  `ops.ReconcileSend` records
  the destination's decision for the last attempt. One transaction checks the
  epoch, the stop generation, the send, the attempt and that no other decision
  exists. It starts no attempt and does not move the subscriber. After
  the destination confirms expiry, an identified operator may recover its
  original decision from a trusted archive. The source checks the source ID,
  epoch, command ID, operation, input digest and outcome. Missing evidence
  leaves the send unresolved. There is no
  atomic commit across the two Cells.

  With `ops.RecordWork`, the external ledger must confirm each choice
  before use, each attempt before transmission and each outcome before
  returning it. During isolation, a recovery operation binds the epoch and
  ledger to a digest of the evidence. Resume requires a complete import for
  each ledger in the surviving contracts. Operators must establish that
  the ledger covers the rollback interval and that writers have stopped.
  An Action can begin to use a ledger only while none of its tracked sends is
  open. The ledger never gets an attempt from before that. A decision that is
  read again stands without them. RestoreWork refuses a ledger that no contract
  in the backup names, so operators need a backup from after the change.
  A send keeps the owner and contract of its first recorded attempt, also if
  the owner after a handover copies its decision. An entry whose event the restore
  removed, or whose Action the backup does not have, stops the import until an
  operator records a verdict in the ledger. The storage confirms that gap in
  the transaction that uses the verdict. While the backup has the event, an open
  send also needs its decision, and the import installs the decision or Step
  for whichever release registers the processing ID.

- **Delivery**. Views, Actions and relays run across shards. Each subscriber
  advances by acknowledging a grant or its completed prefix. The Cell reads the
  current generation, failure and skips in the transaction that grants the work.
  HTTP workers require the server to advertise support for parked streams. A
  crash before Ack can repeat the entire grant.
- **Parked streams**. A failed event parks its stream on that shard. The Ack
  that moves the checkpoint past the event also records the first unread
  version of the stream, in one transaction. Grants of the shard leave the
  stream out. A separate grant holds its unread events up to the checkpoint, together
  with those of other streams that are due, and is due after a backoff. The two kinds of grant take turns and never
  overlap on a shard, so each stream is handled in order. Once the stream has
  no unread event, it rejoins the shard. At most `WithMaxParked` streams are
  parked per shard. Streams that wait for a process of a later release do not
  count, unless the bound is 0. At the bound the checkpoint stops before the next failed
  event of another stream. A pause and resume, or another handler version,
  makes every parked stream due.
- **State in an Action**. A handler can take the stream's state as of the
  event. It is folded from the events up to that version, so later events are
  never in it and a redelivery gets the same state while the handlers' code
  is the same. The state comes from the stream, not from a read model.
- **Action steps**. The key combines the event position, processing ID,
  step name and optional item. A live grant authorizes the first write.
  Retries reuse that result and must ask for the same protobuf type. Asking for
  another one fails and runs nothing. The event then waits for a release that asks
  for the recorded type. These failures end no retries and do not count for giving
  up on the event, whatever the handler returns.
  A worker cannot compute a missing result for an event from a past epoch.
  The owner can collect the result once it has passed the event.
  Concurrent attempts can run an effect twice, and the first recorded result
  wins. A worker can record a step or change a timer because of an event only
  while its grant is valid and holds the event. The same transaction checks both,
  also for a timer on another shard. Step cleanup follows Ack, for a handled event
  and for a skipped one. The Cell does not store a step of an event that is
  already deleted.
- **Commands from an Action**. The command ID derives from the event position,
  the processing ID, the effect and the optional item. A command of the same Cell
  runs under it, and its recorded outcome answers every later attempt. The Cell
  keeps that outcome under the ID alone. So a release that sends another request
  or another command for the effect, also to another stream, gets the first
  outcome, and the effect happens once. The outcome stays until the Action has
  passed the event and then for the retention, so a stream that is parked or an
  Action that is paused for longer repeats nothing.
- **Pausing**. A pause stops new grants on every shard. Work already granted
  may still finish and acknowledge. A pause or resume advances the failure
  generation, records the operator and updates the grant rows together.
  Skips of failed events are refused while paused.
- **Skipping**. An operator, or `WithGiveUpAfter`, skips a failed event. In an
  Action every handler of the event's case has to be optional. The
  mark, the operator record and the retry commit together. The mark holds in
  every generation and handler version until the subscriber has passed the
  event, and then goes. An optional handler that returns `urdr.Skip` finishes the
  event as a success does: nothing is stored for it, and a crash before Ack
  repeats the handler.
- **Handler versions**. The version of a View or an Action is part of its
  contract. The version of a relay is zero until a
  release raises it with `WithHandlerVersion`. Only workers at that version
  receive grants. Raising it revokes outstanding grants in the same
  transaction, so an older worker cannot acknowledge, give up on an event or
  record a failure afterwards. The lease of a revoked grant still delays its
  redelivery. An old relay that ignores its context can overlap the new
  one, as after any lost lease. Seeding never lowers the version. An
  operator can, and the change is recorded. Relays that change without a
  new version share the position with no such protection.
- **Awaiting**: `Await(ctx, token)` of a View, an Action or a relay returns once
  it has handled every event of the token on this database, whether its
  handler succeeded or the event was skipped. An event of a parked stream
  is not handled, even though the checkpoint has passed it. It is a wait, not a
  guarantee of success: a failing or paused subscriber keeps it waiting until
  the context ends. A subscriber that started after any event of the command
  returns `OutOfRange`, except for events of parked streams it took over. A
  command without events needs no wait. A deleted stream returns
  `FailedPrecondition`.
- **New subscribers** start at the beginning of each shard. `WithStart` can
  choose the ends captured by migration or the first Run, or, for a relay, the
  positions another relay has acknowledged. Copied positions come from one
  snapshot. Copying fails if a shard has events and the other relay has not
  started. A subscriber cannot start at an arbitrary event or time. A pause before
  the first start survives seeding and leaves the starting positions undecided
  until then.
- **Process managers and timers**. Actions send deduplicated commands
  and change named timers before Ack. A command that was not decided, such as
  one with a conflict over a unique value, is tried again.
  The name of a timer is its owner, the command and an ID. The owner is
  the processing ID of an Action's handler, which other handlers of
  the Action can share. Only the events of one stream change a timer, in the
  order of their versions. A cancellation counts also when it is stored before
  the event that schedules. The same event with other content is refused.
  When a timer is due, the Cell commits its firing in the transaction that
  checks the timer. Only a process that can run the command asks for it: one that
  has the command registered. Other processes leave it alone and read on
  behind it. What one poll of a shard reads is limited, so neither such commands
  nor a shard that fails keep the timers of other shards from firing.
  A cancellation before the firing stops the command. A later one
  neither stops the firing nor harms the timer that replaced it. A firing is
  tried under one command ID until it has a recorded decision or can never run,
  and its outcome does not expire. The release that runs it chooses its
  streams, whichever release scheduled it. If that release chooses others than
  the schedule or an earlier attempt, the outcome on those records that the
  command moved, unless it was decided there. So it is decided on the streams of
  one release only. The last change of a timer stays after
  a cancellation and a firing, without the command.
- **Reservations**: outside a handler, a caller schedules a command under a
  reservation ID that it saves first. The Cell changes the name only from the
  generation that the caller expects. Repeating a call returns what became of
  the reservation. A cancellation names one reservation and never affects
  another one of the same name. Every call is authorized. The ID is never used
  again, and calls about a reservation from before a restore only look it up.
- **Ledger of scheduled commands**: optional, outside every backup of the Cell.
  The Cell commits no reservation or cancellation, and runs no command, that the
  ledger does not know. Only a command that the ledger shows to be neither fired
  nor canceled can be rebooked after a restore, under a new ID. An ID from an
  earlier epoch never runs again.
- **Subscriptions**: other services follow events over `EventService.Subscribe`
  using an opaque shard-vector `cursor`, optionally filtering by stream
  types, event cases, or specific `shards` for parallel downstream
  consumption.
- **Relays**: publish events to Kafka (`publish/kafka`) or Redis Streams
  (`publish/redis`) per shard via `publish.Publisher`, at least once and
  in per-stream order. With parking disabled a relay offers one message
  at a time in shard order. A failed send blocks the remaining messages
  on that shard until the failure is resolved or skipped. This orders
  attempts within a grant. It cannot recall a send after a grant expires.

- **Destination failures**. A relay, View or Action with `WithDestination`
  shares its attempt budget with all users of the same `Destination` in
  that process. Connection failures and overload pause pulls and reduce
  concurrency. A worker returns untouched work or commits the finished
  prefix. The Cell rejects a release after expiry or replacement. A
  release alone cannot advance progress or exhaust a stream's retries.
  A `RemoteCommand.Send` with an unknown outcome first looks up the command.
  An unanswered lookup stops the send. A decision supplies the result and only
  a successful lookup without a decision allows a retry under the same ID.
  The stricter lookup-only rules for restores and reconciliation still apply.
  Individual input failures still use the parking rules. A restart clears
  the budget. Delivery and deduplication must tolerate a repeated attempt.

## 7. Snapshots

Opt-in per stream type, stored co-located by `shard` with a `state_version`
tag; old snapshots are ignored when the state version or the version of the
upcaster changes.

## 8. Telemetry and Operations

- OpenTelemetry spans and metrics via the `otel` extension (trace context
  propagates from commands into Actions, timers, and
  subscriptions).
- The in-app and standalone consoles use the Cell registry for stream
  types, event unions, groups and commands. The registry and
  the record of what operators did use versioned state. They read failures through
  `ReadFailure` and `ListParked`.
- Progress reads use shard counters, subscriber checkpoints and parked
  streams. The oldest unread event determines lag. What an operator
  does (pause, resume, skip, handler version, cancellation) is recorded in
  the same transaction.

## 9. Multi-node delivery

Each App runs one Pull loop per subscriber by default. `WithWorkers(n)`
sets the number of concurrent loops in that App. Multiple processes may
pull from the same Cell using the same subscriber name. The Cell grants
a shard to one worker at a time. Conditional renewal and acknowledgement
prevent a stale grant from advancing another worker's checkpoint.
Workers can overlap after expiry. Applications deduplicate external
effects with durable receipts.

A busy shard limits the rate of its subscriber. Other shards can proceed
when workers are available. More application processes add Pull loops and
load on the same Cell. Adding FoundationDB capacity can redistribute
ranges inside the cluster. A PostgreSQL Cell shares the resources of one
database. Loss of a Cell interrupts all work on that log.

## 10. Failures and Backups

Back up the event database and each application destination. Reconcile
them using replay and receipts.

Restoring an event database is a separate operation with the
[`recovery`](../recovery/recovery.go) package. It fences every process from
before the restore, reads included, starts a new epoch, revokes grants, tokens
and cursors, and holds the scheduled commands and committed firings until an operator
cancels, rebooks or gives up on each. Rebooking needs the ledger. Kept events keep their positions. The database
opens only after an inspection without problems and an operator's answers about
what the backup cannot show. If it has a ledger of its scheduled commands, it opens
only after a comparison without contradictions, or after the operator gives the
ledger up for good. No subscriber gets an event or sends anything until
an operator resumes it by name. This holds for every later registration too,
whether the name is in the backup, new, renamed or a copy.

An external epoch registry reserves each new name once and allows one opening
attempt, even across restores of an isolated copy. All operators must use
the same durable registry. Loss of the registry or using an independent copy
breaks this guarantee. urdr cannot tell that a database was restored before
the operator says so or that an answer is wrong. With a ledger of the
[erasures](API.md#erasing-a-stream), the isolated database erases again what was
erased after the backup, and does not open while the end of one is unknown. Each
tracked View does the same before it registers. Deletions that nobody recorded
come back. See
[OPERATIONS.md](OPERATIONS.md#restoring-an-earlier-state).

## Not in scope

- An automatic deployment/control plane (process discovery and partition
  migration).
- Exactly-once publishing to an external broker (two-phase commit with the
  broker).
- Durable multi-event workflow coroutines (use events, Actions, steps, and
  timers).
- Full-text search, ranges of values and totals in lists (use a View). A list
  answers one value in one order, which every Cell can do at the same cost.
- Decisions on events found by arbitrary tags. A command decides on the state of
  one or two streams and on the rows of lists under values (`RowsBy`). A list
  has the current rows only, so the cost of a decision does not grow with the
  number of events, and each stream keeps its typed state.
- Archiving tiers and crypto-shredding.
- Moving a log between databases (export and import it offline, outside
  urdr).
- Adapters for an application's own database, except for the receipts and the
  evidence of `receipts/postgres`.

## Connected storage

The application owns the typed decision and projection.
[`cluster.Handler`](API.md#independent-storage-service) exposes one
`urdr.Cell` to trusted Apps over HTTP. The server initializes storage.
PostgreSQL and FoundationDB keep the source and shard count fixed.
Only `urdr.NewStream`, or the generated function calling it, registers
stream types. Adding a type leaves existing
data in place and requires no change to the Cell or its configuration.
A command ID identifies a decision on one logical stream, including its
type and ID. For an ordered pair the first stream
owns the command ID. The outcome includes the second stream and both
versions. The ID of an effect identifies one decision in the Cell, on whatever
streams it was made. A command checks a stream even if it emits no events for it.
PostgreSQL stores each subscriber's
grant and checkpoint in the event database. Pull locks only a candidate
lane, and a successful Ack advances it only for a current unexpired grant.
An expired grant allows redelivery. An application can expose either Cell
with `cluster.Handler` and connect to it with `urdr.Connect`. Closing a Cell
releases the resources it owns.
Clients fetch the source identity, the epochs and the shard
count at connection time. They name the epoch in every call. A server that
opened the database after a restore refuses the older clients, and every server
refuses a call without an epoch. They can compare positions within a shard and
identify the shard of an event without contacting the server.
The App can reuse an immutable prefix of the stream. A current read always
contacts the owner to discover the head and fetch missing events.
The owner can include the first history page in a command lookup miss.
Saved outcomes take precedence over current history.
The owner checks the stream version when recording every decision.
A retried command returns its original result at the recorded version.
Delivery is at least once per original source and shard. An App
can run concurrent Pull loops per subscriber. Only one unexpired grant
can advance a given subscriber on a given source and shard. A successful wait
confirms the named subscriber acknowledged through that position. There
is no total order across sources and no transaction spanning the read
model and the acknowledgement.

On a Cell, a subscriber starts once at the beginning or at the current ends
of all shards. A pause applies to every shard. It prevents new grants and
preserves the right to acknowledge an outstanding grant until it expires.
Every grant uses one Ack, which also parks the streams that failed in it.
Near the renewal deadline, or when no more streams can be parked, a worker
acknowledges the completed prefix. This releases the rest
for the next grant in shard order. A stale grant cannot advance progress. A
skipped event is marked in the grant, and the worker leaves it out. A step
result or timer change commits before Ack under a deterministic key. The standalone console discovers stream, command and
group descriptions through the Cell registry on shard zero.
The operator can inspect a log even when a FoundationDB audit has stopped
delivery. A watch reads a bounded initial selection and continues after
the same shard cuts. External subscribers go through the replay audit
gate. Stream listings use storage order, which can group IDs by shard.

The experimental [stamped layout](FDB_DELIVERY.md) assumes the writer
preserves all committed events. Its wait checks the target and subscriber
checkpoint. Damage to an earlier event can go undetected until audit.
This layout is opt-in and does not change PostgreSQL delivery.

## Independent cells

Each Cell is authoritative for its own log. Events
are the source of truth; events and uniqueness share the local transaction.
Remote commands run from Actions, with named effects, a command id the
destination binds to the request's payload, destination deduplication, and a
record of the request before it is sent and of its decision. The recorded request
names the destination's source, epoch and target rules, and the retries of a
restored or changed destination are refused. Delivery is at least
once. A rejection counts only with its recorded decision. Business rejections require explicit transitions/compensation; transport
failures remain pending and retry. There is no atomic cross-cell commit.

Applications route requests between independent shops. Tokens and
subscription cursors identify their source database and reject a different source.
Application storage is independent of the Cell. An application
can consume committed events without accepting a database transaction.
`Observe` delivers typed events at least once on a View. The application
owns its writes and deduplicates by source-scoped position. `Stream.Replay`
can reconstruct an index without rewinding live consumers.

### Explicit RPC error contracts

A typed forwarding helper lets an application explicitly adopt a trusted
remote service's Connect code, message and details. This does not automatically
expose every downstream error or supply retries. Effects of an Action continue to
use durable remote commands.
