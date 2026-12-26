# Scaling order processing within one Cell

**Design proposal, third edition · 2026-12-24**

This is the English edition of the design finalized after six review rounds.
It takes [`d29a237b`](https://github.com/mashiro/urdr/tree/d29a237befa330d84bd9f40eff7429c4afa46108)
as its baseline. The proposal describes the target behavior. For the
guarantees and API available today, see the [specification](../SPEC.md)
and [API guide](../API.md).

[Evidence and acceptance tests](EVIDENCE.md) ·
[Implementation status](IMPLEMENTATION.md) · [Review record](REVIEW.md) ·
[Quint models](../../proofs/README.md)

[Go example](#usage) · [Writes](#writes) · [Delivery](#delivery) ·
[Deployment](#deploy) · [Effects and timers](#effects) ·
[Views and erasure](#views) · [Restore](#restore) · [Implementation order](#cost)

**Implementation status on 2026-12-24**

The implementation already supports fixed Views and Actions, stable effect
keys and signed command tokens covering the events written to each stream.
A successful wait reports subscriber progress. It cannot establish that
an external database committed a change or that a recipient accepted a
request. A fixed group rejects changes to its registered contract.

The examples below also use proposed features. In particular, tracked
Views with `Applied`, changing a contract with `Replace` or `Split`, and
restoring a Cell under a new epoch are design goals. Each Quint model
checks specific rules under its own assumptions. The acceptance tests
describe what an implementation still needs to demonstrate.

## 1. Decisions in this version

**Confirm an order without checking the status of every read model and
notification worker on each write.** The Cell commits the order. The
application updates its order list in its own database. The destination's
contract determines how to verify the outcome of a send. Each system can
identify the same piece of work and determine where to resume after a failure.

A small shop needs to start only one Go application and PostgreSQL. A large
shop adds Apps and workers within one FoundationDB cluster. The business
functions stay the same, and moving data from PostgreSQL is a separate task.
Each shop owns its events, outcomes and progress. The design does not assume
atomicity across shops, a mandatory broker or a resident deployment server.

| What a developer needs | Feature to choose | Added cost |
| --- | --- | --- |
| Add to a cart and read its contents right away | A Command and a query of stream state | The command's outcome and history. No subscription is needed |
| Build totals by SKU | A View. Process in batches and deduplicate in the application database | For additions, store a record of application together with the update |
| Confirm that a list reflects a change to an order | A View whose records of application can be queried, and `Applied` | Checking every matching event, and reading from the same database |
| Send mail to the address as of order confirmation | An Action that uses the event or the state at its version | Destination idempotency or tracking of delivery state. No dependency on the list |
| Notify only after confirming that the list is public and has applied the change | An explicit View dependency and a check of the public generation | Keeping generations, waiting, and handing over at a switch |
| Issue payment receipts that an old release cannot skip | Register required processing in the emission contract | An incompatible deployment can stop emission of the matching events |

### Decisions changed from version 2

- **Command IDs are scoped to the first stream again.** Different carts can use
  the same ID. For business uniqueness across all orders, use `Unique` or a
  dedicated business stream.
- **Switching View generations is optional.** A simple subscription needs no
  management rows for deployment operations and no send records. Types require
  the necessary capabilities from the destination store only when an
  application uses the API that reports application, skips or online switching.
- **Ordinary remote commands gain no uniform write before sending.** The design
  separates paths where the same destination can safely accept the same request
  again from paths that must record an unknown delivery.
- **Timers are limited to commands in the same Cell.** The design distinguishes
  an old registration after cancellation, redelivery after firing, and reuse of
  an ID after a restore.
- **Existing delivery is the baseline.** Parallelism within a grant is treated
  as an experiment. Isolating a local failure and limiting load during a total
  failure are designed separately.

### When one order arrives

As an example, one command writes two events to order A. Version 7 fixes the
address and version 8 confirms the order.

1. The buyer receives a token for version 8 and the range [7, 8]. The order
   details can be read immediately. The order can commit without waiting for a
   response from the notification destination.
2. If the list needs both events, a receipt for version 8 alone does not make
   `Applied` succeed. Even when versions 7 and 8 are applied in one
   transaction, two pieces of evidence of application remain.
3. The confirmation mail goes to the address as of version 8. If its delivery
   is unknown, notifications for order A are parked and another order B can
   proceed. Skipping required processing such as billing is not a way to clear
   the problem.
4. Rebuilding the list does not issue the notification again. Moving
   notifications to another process does not change the identifier or
   destination of a mail that is still unsettled.

The design separates the two uses of the Reactor at the baseline commit.
A `View` updates a read model and an `Action` can send a request. Each has
its own `Group` as the unit of delivery. A simple subscription uses existing
progress. The application opts in to additional evidence of application or
generation switching.

<a id="usage"></a>

## 2. What the application writes

Declare stream types, events, commands, queries and their target fields in
`.proto`, then connect the generated types to Go functions. The following code
shows the proposed API in use. It starts in the same style as the existing
[cart](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/examples/cart/cart.go#L118-L148).

```go
func register(app *urdr.App, index *SKUIndex) {
    carts := cartv1.NewCartStream[Cart](app)
    add := cartv1.NewCartServiceAddItemCommand(carts, Cart.AddItem)
    get := cartv1.NewCartServiceGetCartQuery(carts, Cart.Get)
    bindCartRPC(add, get)

    totals := urdr.NewView(app, "sku-totals")
    urdr.ObserveBatch(totals, carts, index.Apply)
}
```

`bindCartRPC` abbreviates the application code that passes functions to the
generated `Bind…` and `Serve…`. Other RPCs and startup code are omitted here.
When a single process keeps the index in memory, it rebuilds an empty index
from history on restart and uses the same deduplication for replay and ordinary
delivery. When several processes share the totals, the application provides the
connection and tables. Processing equivalent to `ApplyOnce` adds only the
events not yet applied, in the same transaction. The unit of deduplication is a
single event, even if a batch is split or sent again.

```go
func registerOrders(app *urdr.App, db *OrderDB) {
    orders := shopv1.NewOrderStream[Order](app)
    list := urdr.NewTrackedView(app, "order-list", "v2", db)
    urdr.ProjectBatch(list, orders, updateList)

    notify := urdr.NewAction(app, "notifications")
    urdr.On(notify, orders, (*shopv1.OrderEvent).GetConfirmed,
        "confirmation", sendConfirmation)
}

func sendConfirmation(ctx context.Context, a urdr.ActionContext,
    e *shopv1.Confirmed) error {
    return mail.Deliver(ctx, a.Effect("receipt-mail"), e.GetOrderId(), e.GetEmail())
}
```

- A `NewView` handler receives only typed deliveries. `NewTrackedView` also
  keeps the transaction type of the application database and commits the needed
  updates together with the records of application. The function passed to
  `ProjectBatch` uses only that transaction. A View receives no context for
  sending. External I/O performed directly from Go is outside the guarantee.
- `NewAction` creates a set of handlers. `"confirmation"` is a processing ID
  that stays the same when the handler moves. `Confirmed` includes the
  destination as of confirmation, so a later address change does not change
  where the mail goes. `mail.Deliver` is an application adapter that implements
  the contract in section 6. Handlers registered in the same Group share order
  and failure. Separate Groups have independent starting positions and retries.
- Generation and registration detect duplicates and invalid combinations of
  types, fields and processing IDs. `Only` and `Except` select what a process
  runs. The API and workers can share a process or be deployed separately. A
  process that only runs workers is not required to have an HTTP listener.
- The existing `urdr.Run`, driver selection by import and the CLI that needs no
  cgo remain. Adding a business type does not require every client to reopen
  storage and register its list of types again.

### Choosing which completion to wait for

| Operation | Fact it confirms | What it cannot confirm |
| --- | --- | --- |
| The committed outcome of `Execute` | The decision for the target and any state transition are committed. A business rejection can also be a decision | Completion of read models or notifications |
| `Passed(group, token)` | Progress has reached the target positions and none of the specified events remains parked. This includes events outside the filter and permitted skips | Application to the read destination |
| `Applied(view, token)` | Evidence of application exists for every event the specified generation needs | That the rows still exist, or that the data is from the same point in time as another database |
| `Accepted` | The destination accepted the operation | Later business results, such as arrival of the mail |

The way a query waits on `after` is declared at generation time. State queries,
waits for passage and queries that verify application before reading are
registered as separate types. A query that needs application never falls back to
`Passed` automatically. When a query reads the public View, it confirms the public
generation, checks application and fetches the data in the same snapshot of the
same database. Even if a later cancellation has removed a row, its past
application remains a fact. If the existence of a row or the state of an order
is also a condition, check that business condition separately in the same read.
Release the transaction while waiting and check again on resuming.

<a id="writes"></a>

## 3. The Cell contract and writes

```text
Connect / Go → App authorizes, restores state and decides
                      │
             direct call or HTTP
                      │
                  one Cell
       ┌──────────────┴──────────────┐
   history, heads,              grants and progress
   outcomes, Unique             by shard
                                     │
                      ┌──────────────┴──────────────┐
          View → application DB          Action → destination
          Ack after the update           Ack after the result
          commits                        is confirmed
```

### 3.1 The unit of a decision

The design distinguishes `source`, which represents a logical shop, `epoch`,
which is newly issued at each restore, and `fence`, which represents a Group's
right to process. An ordinary process restart or change of placement changes
neither source nor epoch. A Cell owns one log and its processing state. Direct
connections, HTTP and memory implement the same contract for errors, retries
and consistency.

1. Authorize first. Lookups of an outcome are authorized too. Look up the
   outcome by `(source, first stream type, first stream ID, command ID)`.
   Compare the operation name, semantic input, expected versions and second
   target with the existing record. Different content returns
   `InvalidArgument`. A change of caller does not commit the same request
   again. When different users share IDs on the same target, the issuer chooses
   IDs that do not collide.
2. If no outcome is committed, the App reads history and any needed snapshots
   and decides with a typed function. Loaders for external input are read-only.
   The time and input stay fixed when one execution decides again. The Cell
   does not verify values from external services.
3. In one transaction, the Cell verifies the outcome, whether streams are
   deleted, the expected versions of all streams read, the emission conditions
   and Unique. It then commits events, indexes, heads, the outcome and claims.
   It also verifies versions for targets with no changes and for business
   rejections. After a conflict, the App decides again up to a limit. An
   expected version that the user specified is never reinterpreted. When the
   outcome is unknown, look it up or resend with the same ID and input.
4. What is stored is the **decision result**, such as the original ID,
   versions, the information that restores positions, and a structured
   rejection. A resend restores state at the recorded versions and `Respond`
   builds the response. Identical response bytes after a code change are not
   guaranteed. Record facts that must stay fixed in events, such as the amount
   on a payment receipt.

**A resend never confuses its targets.** Ordinary calls can be resent too, so
the generated client fixes the source, first epoch, command ID, operation
identifier, version of the target rules and input in one resend record before
sending. The rules include the target fields and rules such as `WithNewID` that
derive a type and ID from an empty field. The server confirms that the same
rules reproduce both targets in the same order before it looks up or decides.
An old request that cannot be reproduced is rejected and never routed to
another target by the current rules. The same applies to direct connections.
The ID scope of an independent request that deliberately names another cart
does not change.

**The caller learns whether a decision was made.** Go return values, generated
Connect success responses and error details carry a common decision record,
created only from a committed outcome of the target Cell. It contains the
source, first epoch, first target, request ID, information for matching the
operation and input, whether the request was accepted or rejected, and the
committed versions. Authorized outcome lookups return a record with the same
content. An arbitrary remote error is not forwarded as this record. The
receiver adopts only a genuine record whose destination and request match.

For example, a business rejection by `WithNewStream` and a `Unique` conflict
can both be `AlreadyExists`. The latter is not recorded and can succeed later.
If the record cannot be confirmed, do not treat the Connect code alone as a
committed rejection. Reconcile with the same key. An ordinary authorization
failure, a failure to load input and an expired deadline do not prove a
rejection either. Timers and Actions use the same test. The retention
conditions, including those for late resends, follow section 6.

| Example operation | Result |
| --- | --- |
| Carts A and B both use `once` | They can commit independently |
| The same ID is used on A for an addition and a removal | Only the first to commit takes effect. The other operation is rejected |
| After a transfer A→B, the same ID is used for A→C | The change of the second target is rejected. B→A is independent |
| The target ID is empty at creation | The rules of `WithNewID` reproduce the same target from the explicit command ID |

Outcomes for explicit IDs are retained by default. When a retention period is
set, a resend after it can become a new execution, so such IDs cannot be used
unconditionally for the safe automatic resend described later. For a call
without an ID, the internal ID is a temporary record for that same call. An ID
must not be reused after its stream is deleted. `Unique` can serve to acquire a
business order number once. It cannot replay a past rejection or keep treating
a number as processed forever after its release.

`NewCommand2` commits both targets in one Cell or commits neither. When stock
for many items must be reserved at once and cannot form a single aggregate,
represent reservation, expiry and compensation as business state. An exact
remaining count for a popular SKU contends in one place. Adding another App
cannot advance one version twice at the same time. For contention within one
process, use a queue of limited length per target and return overload early
when it is full. Acquire two targets in a fixed order. Correct commits through
the Cell's verification are required even without this limit.

### 3.2 Positions and evidence of application

**A token at the baseline commit holds only final positions and does not
identify every event to be applied.** For example, if one decision writes A1,
which the list needs, and A2, which it does not, the position of A2 alone
cannot prove the update for A1.

- The immutable ID of an event is `(source, epoch at recording, shard,
  ordering key)`. Callers receive it as one opaque `Delivery.Position`.
  Shared code and HTTP clients compare the keys byte by byte. One limit for the
  length of a key and one for the number of shards hold for every store.
  Within them, both belong to the adapter, which alone knows the bytes of a key
  and refuses keys it could not have issued. Compare positions only within
  the same shard of the same history. Do not treat the difference between
  positions as a number of events. A restore must be able to start new writes
  at positions greater than the retained end of each shard. A store that cannot
  confirm this is not opened as the same history. Do not use the order of epoch
  values as time order. A restore invalidates read cursors, tokens and grants.
  Only the IDs of existing events keep their stored values.
- The proposed token holds the source, the epoch at commit, and the type, ID,
  **first version, last version and final position** for each stream written.
  It has at most two ranges and holds no copy of all the events. The outcome
  also keeps each block length and last version to reproduce the same ranges. A
  decision that writes nothing has an empty range. The token has an opaque
  format that lets the Cell verify what it issued. Direct and HTTP connections
  both authorize it and check it for tampering. A request that drops one of the
  ranges is rejected.
- `Passed` and `Applied` both reject a token with another source, an old epoch
  or an expired query period, a token for a deleted stream, and an invalid
  token. If all ranges are empty, they report that nothing was written. If a
  range includes an event outside the subscription, they report that it is out
  of range. The scope follows section 5.1 and is never inferred from progress.
  `Passed` also checks that progress has reached the end of every range
  written. While the first unhandled version of a specified stream covers the
  target, the target has not passed. A parked event on another stream does not
  block it.
- Only a request for `Applied` resolves the actual events and immutable IDs
  from the stream index for the ranges and selects targets with the View's
  fixed contract. The generation also fixes the version of the `Upcast`
  conversion rules. Ordinary delivery, rebuilding and checks of application use
  the same converted types. The stored type alone does not decide that an event
  is outside the target set. An empty target set, missing history and a
  committed prohibition of the update each end the wait with their reason.
  Waiting for application is distinguished from a failure to obtain evidence,
  and neither counts as success. If the public generation changes, evaluate
  again. Resolve a large range page by page and pass the settled target set to
  the application side, which reads in one snapshot.

**Each path converts an event once.** A conversion depends only on the stored
bytes and the fixed conversion version. State restoration, `Unique`, delivery
and checks of application each decode their own input and convert it exactly
once. An `Upcast` that destroys its input is allowed, and a pointer that has
already been converted is never passed to another conversion. The contract at
commit includes the command side's conversion version and claim rules. A change
invalidates caches and snapshots that do not match. For a change that affects
existing claims, stop emission for its targets and use of the claims. Do not
activate the change until rebuilding and the conflict check have finished.

### 3.3 Keeping the ordinary path

| Boundary | Behavior to keep | Check added in version 3 |
| --- | --- | --- |
| App → Cell | The generated ordinary Connect call `AddItem` → `LookupDecision` → history if needed → `CommitDecision`. Keep the existing cache and speculation for pure decisions | Read the contract and epoch at startup and attach the expected values to requests. Do not fetch the list of subscriptions for each event |
| Single and grouped writes | On FoundationDB, start from the current settings of at most 8 different streams and a target wait of 250 µs. Each decision stays independent even when a conflict splits the group | Every path checks permission to emit at commit. A conflict with a contract change causes a new read |
| Two targets and Unique | One transaction outside the packet of independent requests. Store both results on the first target. Keep the forward index, reverse index and generations of Unique | Verify the conditions of both targets. Never let only one of them take the ordinary path |
| Delivery | One valid grant and one Ack. Do not scan the failure list in normal operation | Check the version, owner and upper bound in the lane already selected. Resolve races between a state change and a revoke in the same transaction |

**Storing permission to emit.** Storage does not fix a list of business types.
Targets are identified by the immutable type identifier and event case that the
generated code produces. The Cell runs no business decisions or Go handlers. It
manages only the targets of required processing, stops on emission during a
change, and the matching contract version. The proposal places the epoch,
contract version and stop state in a small control record per shard. The
matching type information is shared as an immutable definition per version, and
an executor that lacks that version reads it again. If the valid contract
responsible for each required processing and its type mapping are not unique,
the whole decision that contains a target event is rejected. A temporary stop
of the responsible process does not remove its contract. An old client that
cannot interpret the definition refuses to write. Over HTTP the server checks
too.

Each write transaction verifies the control record once for each shard of the
streams it touches. On FoundationDB, issue an ordinary conflicting read in
parallel with the head read. An old read-version hint or a snapshot read alone
never grants permission. On PostgreSQL, take shared locks in shard order and
take them exclusively for a change. Prepare a large definition first, then
atomically change only the reference to the active version on all target
shards. Reject the change if it does not fit within the limit. Ordinary writes
do not update the control records. Caches and snapshots can be discarded. Even
when a pure computation runs ahead, no response or send leaves the App before
the commit on the authoritative store.

**Event cases as stored and after conversion.** Emission control uses the type
ID and `oneof` number of the stored form. The contract includes the forms the
App can newly write and how those events map to processing obligations and
dependencies. If an `Upcast` turns an old form X into a required Y, the same
control applies to emission of X. Required ownership, emission stops,
dependencies and permission to skip use the strictest condition among all cases
that a stored form can become. When a conversion depends on content and its
range cannot be narrowed, protect the whole stream type and reject a
registration that cannot show compatibility. Do not allow an unregistered case
on a target stream or a request whose case and body disagree. Changes to the
conversion version or the mapping also use the boundary in section 5.3 and
never remove obligations for events already emitted. This requires generated
code that follows the contract and trusted Apps.

**Stops by an audit.** On FoundationDB, when damage to the whole Cell is
detected, the audit's stop mark and the stop bits of all shards are updated in
the same transaction. Only configurations where all shards fit within the limit
are allowed. A write that used an old hint also conflicts and sees the stop
when it retries. The same stop condition applies to acquiring and changing
grants, Ack, Step and timers. Extending the audit deadline does not touch these
bits, and neither a contract change nor a new deployment clears them. Damage to
a single lane stays confined to that lane.

**Limits on old read versions.** Use a FoundationDB hint only for the first
attempt of a write that includes a conflict check. If an attempt writes nothing
and passes no conflict check, for example because every request replays a
stored decision, do not return its result directly. On every path, including
splits and failures, make a new read without the hint. Check again the stop
state, the epoch, deletion of both targets, the match between request and
decision, and the expiry of the outcome. In a mixed packet, reconcile the
replayed part again unless the conflict check of the same transaction protects
it.

This design adds **one read per shard involved** to the ordinary command commit
transaction. The expectation that it adds no round trips to ordinary RPCs or
transactions is unverified. An empty contract is protected by a version too, so
that an old writer cannot slip through when the first required contract is
added later. Do not substitute the existing audit for this. Measure the
additional reads, contention on control records and retries during deployment
independently.

<a id="delivery"></a>

## 4. Delivery, failures and skips

### 4.1 The default unit of delivery

A Group is the unit that shares order, starting position and failure. It can be
chosen independently of the number of Apps, the number of workers and how
storage is partitioned. Each View generation that runs at the same time has its
own Group ID. There is one persistent progress record per `(Group, shard)`.
That row is called a lane. A grant is the right to deliver from that lane for a
limited time. An Ack commits the range that was handled, and a handler can be
called more than once.

| Order | A1, B1 and A2 are on one shard and A1 fails | Suitable processing |
| --- | --- | --- |
| Stream order (default) | A2 stops. B1 can proceed if A1 can be parked | Independent orders and commutative aggregates |
| Shard order | Neither B1 nor A2 is sent until A1 is resolved. Parallel sends, overtaking and passing an unresolved event are forbidden | Relays whose destination requires order |

There is no guaranteed total order across shards. A send whose grant is no
longer valid can arrive late. If the order observed by the receiver matters
too, choose a destination that can deduplicate and verify order.

**Normal operation.** Stream order keeps the existing batch delivery. Never
commit only some of the updates of one stream out of order. A batch update in
the application database either commits as a whole or preserves the order of
each stream. Examine a batch that contains an individual input error one event
at a time and exclude the later events of the failed stream. When the whole
destination fails, do not split the batch into single events and increase the
number of attempts. A relay in shard order confirms acceptance one event at a
time from the front. When the deadline approaches, acknowledge only the
contiguous range already handled. The only ordinary way to move past an
unfinished event is to park it, which commits its first unhandled version and
the progress in the same transaction. The default parking limit starts from the
current 16 per shard. When it is full, delivery stops just before the failure.
Parked work uses the stream index, takes turns with ordinary work, and rejoins
after it catches up with progress.

**Local and total failures.** Invalid input in one order isolates that stream.
The adapter distinguishes connection failures and overload of a destination,
and limits concurrent attempts and the attempt rate per destination within the
process. During consecutive failures, it reduces new acquisitions, probes for
recovery with a few requests spread over time, and returns to normal in stages
after a success. Never resend a payment with an unknown result as a probe.
While waiting, release connections and execution slots, and commit progress or
return the grant before it expires. A strict limit on the total across all Apps
needs a limit at the destination or an allocation based on the number of
processes. Correctness must not depend on an attempt limit that a restart
erases.

**Experiment.** Running the FIFOs of different streams in parallel within one
grant is not the default. Parallelism within one grant is confined to the
process that holds it and does not let several machines share a shard. When the
front stalls, later successes can be redelivered too. Compare it only with
handlers that support concurrent use. Evaluate capacity, cost in normal
operation and the number of events committed during failures separately.

### 4.2 What a View stores

| Update on the application side | Minimum record | Available operations |
| --- | --- | --- |
| Full replacement with the latest state | The last version per stream. Keep the version after a cancellation too | Rejects old write-backs. Provides no evidence of application for individual events |
| Aggregates of independent increments and decrements | A unique `ApplyOnce` receipt in the same transaction as the update | Deduplication. If the transaction fails, both are rolled back |
| A View with evidence | The processing result, with `(view ID, internal generation, eventID)` as its primary key | `Applied`. Skips and public switching too, where the destination store supports them |

One receipt proves all the updates needed for its event. Updates that commit
separately belong in separate Views. The contract of a generation is immutable.
To add processing, create a new empty generation. The application owns the
schema, connections and migration. SQL additions can select only the
unprocessed events from a batch, group them by SKU and update in a fixed order.
Using the version comparison meant for full replacement on arbitrary updates
loses additions along the way.

### 4.3 Blocking old work after a skip commits first

**A View does not skip by default.** Only a View whose events may be discarded
can enable operator skips, and only on a destination store that implements the
operations below. Skips are rejected for required processing, for a View being
rebuilt and for an event on which an unfinished Action depends. This holds even
if the dependent Action is optional and has not acquired the event yet. A
successful return from a handler alone must not be presented as application.

```text
Unique key in the application DB (view, generation, eventID)
    no record ── same transaction as the update ──────→ Applied   never applied again
        └─────── same transaction as the prohibition ─→ Omitted   later writes rejected
There is no transition between the two final states
```

1. In the Cell, pin the failed position and an operation ID. Stop the target
   from being acquired again, new deliveries and Acks of later events on the
   same stream, and conflicting contract changes. A transaction that has
   already started can commit A1 and A2 together. In that case the application
   of A1 is committed too.
2. An operation worker on the application side conditionally inserts `Omitted`
   under the same unique key as the ordinary update. The ordinary update also
   claims this key first in its transaction. The first result to commit wins.
   If it is already `Applied`, do not remove it. When the result is unknown,
   read the key again. While the application database remains down, later
   events are not released.
3. Return the committed result and operation ID to the Cell, which reflects
   them in progress only when the conditions match. History keeps `Applied` as
   recovery of an update already applied and `Omitted` as an operator skip.
   After an interruption, resume with the same ID. Once the application side
   has committed the prohibition, it cannot be cancelled.

Suppose the registration of an order in A1 times out, the cancellation in A2 is
processed after a skip, and the old A1 returns. The order does not reappear. If
A1 had committed first, the cancellation applies as usual. `Passed` can succeed
in both cases. `Applied` succeeds only when an `Applied` row exists for every
needed event.

**Additional condition when restores are allowed.** For operator skips only,
after step 1 and before step 2 starts, record `(source, epoch, operation ID,
View, internal generation, eventID, preparing)` in a ledger that never rolls
back. Confirm the result of the transaction in step 2 and commit `Applied` or
`Omitted` to the ledger entry of the same operation before going to step 3.
Never change a committed result. If the ledger's response is unknown, do not go
further, and reconcile the same operation. Ordinary View updates do not have
this additional write.

**Retention.** The Cell keeps a skip mark until the event is passed or deleted.
Do not create a permanent list that is always consulted or a `Retry` queue. The
prohibition record on the application side defends against late workers and
replay. Keep it for the lifetime of the View generation, as for records of
application. Expiry of the token's query period alone does not remove it.
Section 7 defines how rebuilding treats it.

**Skips in an Action.** Skips are rejected for a required handler. If the same
Group has even one required handler for the same event, operator skips and
passing the whole event with `WithGiveUpAfter` are forbidden too. `urdr.Skip`
returned by an optional handler counts as success of that handler, which can
run again after another handler fails or an Ack is lost. For operator skips and
an explicitly permitted `WithGiveUpAfter`, the Cell keeps the mark, the
operation history and progress consistent. A process can call the operator
API even if registration failed. Before writing intent, check the ledger
identity and the current owner. Bind the Cell decision to both in the
transaction that revokes the grant. Keep that binding for confirmation
after a handover.

While a delivery result is unresolved, the Cell rejects operations that treat
its processing as successful, skips, automatic give-up, and a completion Ack
that moves past the target. Other streams proceed through parking as described
in section 4.1. An operator skip or automatic give-up checks for undecided
work, revokes any grant that contains the target and commits the mark in the
same transaction. That transaction is serialized with Step, timer changes and
reservations of effects. A worker that has already lost its right cannot make
even a first reservation. Paths that do not write before sending also need the
check in section 6.1.

A skip does not roll back communication already sent or timer changes already
committed. Existing reservations remain even if they have not fired, and can
fire later. The result of the operation shows the IDs of the affected
reservations and their state when checked. If firing must be prevented, confirm
that the owner's cancellation preceded the right to fire. Where an action
cannot be cancelled, an ordinary skip must not carry that meaning. Process an
event again through a separate business command. Repair a read model by
rebuilding it as a new generation.

<a id="deploy"></a>

## 5. Adding, moving and rolling back processing

### 5.1 Separate startup from deployment

The deployment contract is extracted from the registration. It consists of the
Group's persistent ID, the kind of processing, the target events, the ordered
processing IDs, the ordering rule, the dependencies, the effect namespace, the
version of the destination settings and an explicit code revision. During
development, the first start can create everything at once. When a worker starts
with a contract that differs from the existing one, the Cell issues no grant of
that Group to that worker. Workers that match can keep running. Differences in
registration are detected. The developer declares a change of meaning inside a
function with the revision number. A hash of the whole source code is not used
as proof of compatibility.

| Goal | Operation to choose | Meaning |
| --- | --- | --- |
| Process past orders too | A new Group from Beginning | Starts at the head of the retained history. Erased events do not come back |
| Process only future orders | A new Group from Tail | Starts after each shard's end as of the first consistent read. A restart does not move it |
| Start different processing based on existing progress | FromRelay | Only for relays. Copies the progress, parked streams and unconsumed skip marks once |
| Share the same order and failures | Replace | Does not go back over what has already passed. Unfinished work can run on the new version |
| Make some of the processing independent | Split | Carries the progress over and changes the owner. Mutual ordering and failure propagation are lost after the split |
| Add, remove or separate processes | Change what each process starts under the same contract | Does not recreate progress or permanent IDs |

Ambiguous names, a missing source to take over from, circular references and
multiple ownership of one processing ID are rejected. An unconsumed skip mark
belongs to the scope of the original processing. A new obligation is not
consumed by that mark, and a copy is rejected if its target cannot accept the
omission. Copying only the progress onto the empty index of a new View is also
not allowed. Pause stops new acquisition, and grants already held can still be
acknowledged. It is distinct from the freeze used for deployment.

**What a wait can cover.** Beginning covers everything from the retained head.
Tail covers what follows each fixed end and excludes the end itself.
`FromRelay` records, for each shard at one consistent point, the committed
progress P of the source and the first unhandled version of each parked stream.
The new relay covers only what follows P and, for each parked stream, the
section of that stream from its first unhandled version through P. This starting
information remains after the park is resolved. An event B1 at or before P that
the source has already finished is out of range. For a parked A1 that was taken
over, `Passed` succeeds once the park is resolved. When there are exceptions
before P, the check covers the whole of every range in the token.

**Baseline data and the range of a wait.** When an aggregate is inherited and
delivery starts after position K, the standard range covers only what follows K.
Including K and earlier requires verifying the range the owner has passed. In a
generation that offers application evidence, the receipts and prohibition
records of every target in that range must also be verified or rebuilt under the
same contract. This holds even when no Action depends on the View. When the
range shrinks, the change is stated before publication, and an earlier token
that falls outside the range gets an immediate answer. If a record is missing
for a position that has already passed and will produce no further evidence, the
call returns a failure and stops waiting for application.

Processing that first arises from this copy gets a different processing ID. A
copy is rejected if stronger ordering would contradict a history in which the
source overtook a parked stream. Replace and Split, which continue the same
responsibility, keep the starting information and the range of obligations of
each processing ID.

### 5.2 Common rules for a switch

Every stage changes state only after comparing
`(epoch, operation ID, target ID and generation, expected stage, fence)` with
the current values in each store **in the same transaction**. Only one operation
at a time proceeds on each target. When an operation starts, each target is
assigned a monotonically increasing operation number, and the last number
remains after the operation ends. The same stage of the same operation only
returns its result. An old operation is not executed again even after its result
has been discarded. A retry never takes a new number on its own.

The same rules apply to setting and releasing the acquisition limit in the Cell
and to resuming. They also apply to freezing, publishing and aborting in the
application database. Suppose the response to operation A's release is lost, the
next operation B sets a limit, and then A arrives. B's limit does not change.
Several databases are not committed at the same time. An operation reads the
record on the other side and then moves to the next stage. While the state of an
operation is unknown, the affected acquisition and publication stay stopped.

### 5.3 Required processing and rollback

Processing that the business cannot omit registers its target event types, a
stable owner ID and the start and end boundaries of the obligation. An ordinary
Tail is the point read by the registration transaction. The exact boundary for
making processing required uses the following procedure.

1. **Prepare.** Keep the new version on standby. If required targets are added
   or removed, or the compatibility of unfinished work cannot be confirmed,
   close emission of the target types with the transaction in section 3.3. After
   the closure commits, take the end C of every shard in one snapshot. A slow
   old writer is either included in C or its transaction conflicts. Unrelated
   types are not stopped.
2. **Drain or hand over.** Let the current owner acquire work through C. Check
   work that is not yet acquired, running, parked or waiting on a dependency,
   along with unresolved effects, Steps and timers. Required work must be
   resolved or moved to an owner that continues equivalent processing. If
   completion needs emission that is closed, prepare a compatible owner or
   abort. New obligations start after C as a rule. Removing a requirement needs
   a business decision that explicitly ends the obligation for those targets. A
   deployment in which the handler merely disappeared does not remove the
   obligation. Retroactive work starts separately, after reconciling the history
   and existing effects.
3. **Freeze.** Stop new grants and renewals, and wait for acknowledgements of
   existing grants until they expire. Advance the fence so that late
   acknowledgements, failure records, Steps, timer changes and effect
   reservations are rejected. Check again, including whatever committed just
   before. Only a compatible change that keeps the range of obligations and can
   take over all unfinished work may start from this stage without stopping
   emission.
4. **Activate.** In one Cell transaction, change the active contract, owner and
   range, and allow emission only of types that can be handled. If this has not
   committed, abort and issue a new fence to the safe old owner. If it has
   committed, resume with the new owner. The same rules apply when going back to
   the old version.

For example, suppose v1 cannot read OrderPaid events emitted by v2. Those
events, including the ones not yet acquired, must be finished by v2 or left with
a compatible owner. With v1 alone, no further OrderPaid can be emitted. Passing
a target event as out of scope because of a failure to decode it is also
forbidden.

### 5.4 Split and revoked workers

A processing ID is movable and unique within a source. Different independent
processing gets different IDs. A move freezes the Group and copies the progress,
the heads of the parked streams and the unconsumed skip marks into a private
area. A dependency wait moves only to the side that takes over the processing
ID, and the unneeded wait is removed from the other side. Unprocessed work
before the progress position is not discarded until the side that must execute
it has resolved the park. Each page leaves a point to resume from. If an erasure
or another operation conflicts during the copy, the state is checked again.
Steps, effects and timers are referenced by stable processing ID, which avoids
copying the entire history. Both contracts and the references are switched at
once. The old state is collected after the new owner is confirmed to have
passed.

Processing that requires mutual ordering is not separated. The move is also
rejected for an unresolved effect whose original destination or request cannot
be kept, and for only one side of a timer that several processing IDs share.
Communication that a revoked worker has already sent cannot be cancelled.

A change inside the Cell that a worker makes because of a delivered event
carries `(epoch, Group, original shard, grant ID, fence, processing ID)`. **Even
when the change targets another shard**, one transaction checks that the target
eventID is in that grant, that the event is neither passed nor skipped for that
processing ID, and that the delivering side still holds unexpired authority and
ownership. The generation given to the current `ApplyState` is not enough. Both
direct implementations and HTTP get dedicated conditional operations, so that an
old protocol cannot leave out the check. These are additional reads for
processing that uses Steps, timers and similar features. This transaction does
not extend to an application database or an external API.

<a id="effects"></a>

## 6. External effects and timers

### 6.1 Identify the same send

An effect key is
`(original eventID, persistent processing ID, effect name, item ID if needed)`.
It does not include the Group name, the number of attempts, the send order or
the deployment version. Even if the registration order changes, only the
processing that is meant to be the same has the same key. Two independent
processing IDs keep their effects apart even when the effects have the same
name.

**When the destination is urdr, the first target is fixed too.** The logical
source, the target epoch of the first attempt, the target type and ID, the
operation, the authorized namespace and the full request content are compared.
Two transfers with different first targets are independent even with the same
command ID. The sender therefore has to prevent a change of target before the
destination can compare anything. If the credentials after a move cannot use the
original contract, nothing is sent automatically.

| Applies to | How it is fixed from the first attempt | What the sender stores |
| --- | --- | --- |
| The same request can be reproduced, and the destination deduplicates it and returns the original decision | Reproduce the request from the immutable event and the destination settings fixed for the range of processing. Do not use mutable database values, the current time or routing that changes on each call | The ordinary path that succeeds and finishes processing keeps zero Step writes for the request and response at the sender |
| The computed target must be fixed, or delivery to an external API should be tracked | The adapter persists the first destination, namespace, request, key and deadline | The design commits the first request and attempt in one transaction and the outcome in another. Queries and retries after a failure are extra |

The first form is limited to registrations that can guarantee the same request
on re-execution. Choose the second form when the destination's retention period
is too short or a change in processing prevents reproducing the same content. In
a deployment that changes the destination, work already delivered is resolved
under the old contract or migrated explicitly. Even on the ordinary path, the
request and response are reused when other processing fails after the response,
or when the record of a skip does not commit. A stop before they are saved is
resolved with the same destination. Static checks cannot guarantee that an
arbitrary Go function is deterministic.

urdr implements the second form, `RemoteCommand.Send`. The first form stays a
possible design, with the conditions below.

**Conditions for not writing before a send.** The set of effects that might be
sent and their requests must be reproducible from the fixed processing contract,
so that every redelivery yields the same ones. The destination must fix both
acceptance and rejection and allow the outcome to be fetched again. The range
that was delivered without an acknowledgement may already have been sent, even
with no record at the sender. For example, a revoked worker that stopped just
before the send can still make the first send later. The lane keeps the upper
bound of what was delivered, and the unconfirmed range is never underestimated
across parking, a partial acknowledgement, a revocation or a Split. Work is
executed again under the same conditions. Until every decision is known, a skip,
removal of the owner, a change to a different destination or an erasure does not
discard this range. A query that finds no acceptance cannot rule out delayed
communication by itself. A value rebuilt by `Respond` can differ between
versions. Branches for later effects or timers use only the facts of the
decision that the destination fixed. If a dynamic branch is needed, the choice
is committed conditionally before the branch to a Step keyed by
`(eventID, processing ID, branch name)`, and on a conflict the winning value is
followed. The tracked path is used after the branch. Processing that needs to
abort before a send is also tracked.

**Reconciling across an erasure at the destination.** Automatic sends between
urdr applications, tracked or not, need a destination contract under which the
original decision can be reconciled even after either target is erased. The
destination leaves a minimal proof used only for reconciliation, in the
transaction that records the decision. The proof is limited to information for
checking a match with the target, operation, first epoch and exact request, the
acceptance or final rejection, and the identifiers needed to reconcile. It
contains neither target's history nor the response body. Only an authorized
dedicated query uses it, and it is not used to restore business state or to
execute again. When the erasure also forbids future acceptance of requests not
yet accepted, non-acceptance is confirmed only if complete records can show that
the request was never accepted in the past.

If later decisions need more information than this, or the proof cannot be kept,
the destination refuses the related erasures until it obtains a durable
confirmation of resolution from the sender. This method needs a confirmation
write at the sender, so it cannot be used on the path that omits writes. A
destination that can maintain neither the proof nor the confirmation is not
registered as a safe automatic destination. When the destination itself is
rolled back, old requests are not executed again until the continuity of the
evidence is restored.

### 6.2 States of an external send

```text
Not started → InFlight ── confirmed acceptance or business rejection → Accepted / Rejected
                 └── no response or a stop → Unknown ── reconcile → confirmed outcome
                                                └── safety conditions hold → new attempt
```

- A tracked send uses one Cell transaction to check the delivery grant, confirm
  that the effect key has not started, and save the request and attempt ID. Only
  the call that won that attempt performs the first communication. If the
  response to the save is lost, the send is not assumed to be unsent. A retry
  keeps the original key and changes only the attempt ID. Recording the outcome
  requires the current attempt ID and authority, and an acceptance that arrives
  after revocation goes to reconciliation. A remaining `InFlight` is treated as
  `Unknown`, even if the worker may have stopped before the send. An old
  response never overwrites a confirmed outcome.
- An automatic resend happens only when double acceptance can be prevented for
  the same destination and request, including old attempts. Examples are
  permanent deduplication, or deduplication until a deadline shared by all
  attempts combined with **refusal by the destination to accept anything after
  the deadline**. The sender's clock, a plain TTL or finding nothing in a query
  is not sufficient.
- `Rejected` is returned only when the destination has confirmed that no attempt
  under that key was accepted and none will be. This needs a contract that also
  binds a rejection to the key, or a complete query of outcomes after the
  acceptance deadline. While a delayed attempt 1 could still be accepted after
  attempt 2 was rejected, the state is `Unknown`. An expired deadline, a
  permission error or a communication error alone does not confirm a business
  rejection.
- Once the destination confirms expiry and the clock allowance has elapsed,
  an identified operator may consult an independent archive of its decisions.
  The original request identity and input digest must match. The archive
  must be trusted and a missing entry leaves the outcome unknown.
- If the only response is "duplicate" and the original outcome is unknown, the
  state stays `Unknown`. Compensation such as a refund does not start before a
  business rejection is confirmed. If reconciliation is impossible, automatic
  sends stop. A manual resend that allows duplicates is a separate business
  decision that records its outcome and operator.
- `Step` lets a retry reuse a computed result. A crash before the record, or
  concurrent execution, can repeat the work. The key is
  `(eventID, persistent processing ID, Step name, item ID if needed)`. The
  operation name and result type are fixed, and a type mismatch stops
  processing. A value that promises reuse is committed first under a unique key,
  and the loser uses the winner's value. The key does not change across a Split,
  and the record is collected after the owner that took over the processing ID
  is confirmed to have passed. An unresolved effect is not collected. Even after
  it is resolved, the evidence is kept while reprocessing or delayed requests
  can remain, and reuse of the key after compaction is rejected.

**Authority to resolve an unknown delivery.** Normally the current owner that
acquired the original event again reconciles the outcome. During a freeze or a
restore, a separate administrative operation is available only to record the
outcome of a query. In addition to the conditions in section 5.2, it checks the
original processing ID and effect key, the request, the tracked attempt ID and
the unresolved state. It matches them to the decision reconciled at the
destination and records the result in one transaction. On the path that does not
write before a send, it reconciles the delivered range not yet passed, the
request reproduced from the fixed processing contract and the destination's
final decision. It then records them under the effect key only if nothing is
registered. An identical existing record is reused, and a contradiction is
isolated. Section 8.1 applies when a restore lost the record. This authority
allows no new send, no ordinary acknowledgement and no overwriting of an
outcome. After resuming, the owner reads the confirmed outcome, processes the
rest and then acknowledges.

### 6.3 One name, one order and one firing for each timer

- A name is `(persistent processing owner, command type to send, timer ID)`.
  Several event types that schedule and cancel the timer can use the same owner.
  The name does not depend on the number of workers or the Group name.
- **One logical stream is the only origin of changes from reactions to one
  timer.** The owning origin and the last changed version are saved even when a
  cancellation arrives first. Changes within one event collapse into the last
  one declared, and only a newer version is adopted. A resend of the same
  version does not advance the generation, and different content is an error.
  The due time is not recomputed from the current time on each resend. It is an
  absolute time based on the event or the due time recorded the first time. A
  change to the same name from another stream is rejected. If a shared due time
  is needed, send the change commands to one owning stream, such as the order.
- This is an intentional restriction that ends the current comparison of
  recorded times between different shards. Uses that change one timer from
  different streams need migration even within one shard. The **destination** of
  the send can be another stream in the same Cell. Direct reservations live in a
  separate namespace.
- The timer, the identity of its last change and the due index change in the
  same transaction. After a firing or cancellation, the payload is removed, and
  the last version and the information for matching the change remain. A late
  old schedule does not revive the timer. Checking the generation and committing
  the right to fire happen in the same transaction. If a cancellation commits
  before that, nothing is sent. A later cancellation does not withdraw a
  committed firing, even before communication. Cleaning up an old attempt does
  not erase the reservation that replaced it. Committing the right to fire
  leaves an independent request waiting to fire, so that reusing the name later
  does not lose the committed firing. The outcome of a firing does not expire
  before the period in which it can be resent has ended.
- Check that the process can run the command, by its type and by whether it can
  choose streams for the request, before committing the right to fire.
  The due index holds the type, so that a scheduler passes over the
  others without reading their requests. One round reads a limited number of
  entries of a shard, and the next one goes on there up to the time at which the
  first began. Workers share a poll lease only if they can run the same commands,
  and one that refuses a command gives the lease up. Otherwise an old release
  could keep the shard from the new one.
- The release that runs a scheduled command chooses its streams. Its handler was
  written for these, and would decide on the wrong state if it got the ones that
  another release chose, such as the two accounts of a transfer in the other
  order. The outcome under the operation ID on the scheduled streams keeps two
  releases from deciding the command both. A release that chooses others first
  records there that the command moved, with the new streams and a new command ID.
  Every attempt follows these records from the start. The Cell keeps them as long
  as the outcome of a firing, whatever the retention of outcomes is. The claim of
  an attempt adds its streams to the index that a deletion of a stream looks at,
  so that no record on the way disappears before the command has ended.
  [MovedCommand](../../proofs/protocol/MovedCommand.qnt) checks it.
- A firing uses an immutable operation ID made from the `eventID` at the time of
  the reservation and the timer name, together with the target, the request and
  the first target epoch. A direct reservation stores an ID that is never
  reused, one for each reservation. Reconciling the original reservation uses
  the original ID even after a restore. A new reservation after a restore
  follows section 8.1 and uses a different ID. If something must be sent
  externally after a local firing, an Action handles the committed event. A
  direct timer to another Cell is outside this scope.

**Direct reservations.** The design changes the current API, which cancels by
name alone. Before the first send, the caller fixes
`(source, first epoch, command type, name, reservation ID)`. A new reservation
uses a new ID. `ScheduleAt` takes this tuple, the expected generation of the
name, an absolute due time, the target and the request. `Unschedule` uses the
same tuple and cancels **only that reservation**. Each request is authorized,
and only queries are allowed for an old epoch.

- Each name keeps a generation even while it is free. One transaction checks
  that the reservation ID is unused, the expected generation matches and the
  name is free. The generation advances whenever a schedule, a cancellation or a
  committed firing changes the state of the name. Another reservation is never
  overwritten.
- The operation outcome is recorded, with schedules and cancellations told
  apart, and commits together with the state change. A resend of a committed
  operation returns the original outcome, and a changed schedule under the same
  ID is rejected. If a cancellation arrives before the schedule, that
  reservation ID becomes cancelled and the late schedule is rejected. Other
  reservations do not change. A cancellation after a committed firing reports
  that the firing is already committed.
- The information needed to refuse reuse remains after a reservation ends.
  However many times the cancellation of an old reservation A is resent, its
  successor B remains. Resending the schedule of A does not fire it again.

<a id="views"></a>

## 7. Switching, depending on and erasing Views

### 7.1 Where generations are required

A View that is switched online uses an independent subscription, data and
receipts for each generation. The application database holds the public pointer,
write authority, recovery generation, deletion records and operation stages. An
ordinary update serializes with an erasure or an authority change of its target
in the same database transaction. For example, it checks the management row
under a shared lock, while a freeze or an erasure locks it exclusively. The
management row is not updated on every write. Revoked processing is forbidden
from obtaining authority for a new generation.

This feature is the application's choice, and the standard Cell takes no
connection or SQL of the application database. Switching separate databases all
at once is not offered. For a destination without support, the application
handles deployment and restore itself, and the API offers no guarantee that it
cannot verify.

### 7.2 When an Action waits for a View

If the state at the time the order was confirmed is enough, use an API
equivalent to `ReactToWithState`. If the condition is that the list has actually
been updated, the Action declares its range of targets and the View generation
it depends on. **Application and publication are separate conditions.** When
publication is required, the application database is checked for evidence that
the generation was public and the needed application held at the same time.
Nothing guarantees that the publication lasts until after the send.

If the event has not been applied, the dependency, the eventID and the time of
the next check are recorded as a parked head or an unprocessed head. The
processing slot, database connection and grant are released. The View must be
able to make progress even with one free slot, and rechecks stay fair even when
a notification is lost. **Conditions for accepting a dependency.** The following
checks run at first registration, a retroactive addition, Replace, Split, a
switch and a restore. A skip in progress is settled first. From the check until
activation, conflicting skips, erasures, generation changes and other added
dependencies are excluded.

- A wait covers only the application of the same event. For each processing ID
  and range of targets, the targets after conversion must all fall in the View's
  processing range. Position 99 cannot be requested from a View with Tail=100. A
  dependency that includes history needs an existing record of application, or
  history that can still be delivered along with its unprocessed position. A
  mere baseline aggregate is not evidence for an individual event.
- Cycles, types out of scope, stores that cannot produce evidence and targets
  that are already `Omitted` are rejected. A publication condition needs a
  generation that is actually public and cannot be added to an old generation
  after its retirement. A new dependency on the generation being switched to is
  activated after its publication is committed as in section 7.3. If the
  registration conditions cannot be guaranteed, the needed range is rebuilt
  first.

**Strengthening a condition later.** Adding a wait for publication, a wait for
application or a different precondition for a past effect does not apply
retroactively to the range that could run under the old contract. Emission and
acquisition are closed, the old authority is revoked, and the new condition
covers what follows the committed end. Among events already emitted, it can
apply only to the range for which it can be shown that no executable grant for
that processing was ever handed out under the old contract. The upper bound of
what was delivered is not underestimated across a copy, a Split or a restore,
and retroactive use is rejected if it is unknown. Finding nothing at the
destination does not prove that nothing was delivered. Work added from the start
as separate business processing gets a new processing ID. Changing the
processing ID of the same effect must not be used to get around this condition.

### 7.3 Two boundaries in a switch

The following procedure moves a healthy public v1 to v2. For a first
publication, or when the safe old version is lost, use the standalone rebuild in
section 8.1.

**C is the position at which both generations are verified, and D is the last
emitted position that depends on the old generation.** Both are sets of
positions, one for each shard. Positions are compared only within the same
shard. Merely keeping the v1 tables does not add evidence that was never
created.

1. Let v2 catch up in a new area, from the head or from verified baseline data.
   Skips are forbidden while v2 is being built. Decide in advance whether to
   repair the events that v1 omitted in the past or to include the intentional
   exclusion in the new contract. Do not migrate a prohibition record as a
   receipt of success.
2. **Close the old dependencies.** Pause only the emission that depends on v1.
   Settle the order against transactions that are emitting, and save D. Stop new
   grants of v1 and v2, let existing ones finish or expire, and then fix the end
   C of every shard in one snapshot. Require D ≤ C on every shard. Writes of
   types without the dependency can continue.
3. **Catch up to C.** Resume only grants at or below C on both sides. Resolve
   work not yet acquired, parked streams and unconfirmed updates up to C. For
   Actions that need the public v1, confirm before changing the public pointer
   that every target through D has passed and its park is resolved. Losing an
   acknowledgement right after confirming the publication means that the
   re-execution needs v1 to be public. Having confirmed the publication once is
   therefore not enough to switch. If application is the only condition, the
   switch can proceed while the needed evidence is kept. Dependencies count even
   before a waiting row exists. Abort if this cannot be confirmed.
4. **Freeze and verify.** Revoke the write authority of both generations in the
   application database and wait for running transactions. Fix the generations,
   C, the deletion generation and the operation ID, and compare counts, business
   keys and totals at the same position. Define the expected conversion
   beforehand for values that differ because the specification changed. Prepare
   privately the processing contracts and dependencies needed after publication.
   Check under section 7.2 that the new generation can apply the targets that
   will continue to be emitted. Abort if any activation condition other than
   publication is not met.
5. **Publish and resume.** In the application database, check again the old
   public pointer, the operation stage, the freeze, the deletion generation and
   whether publication is possible. Update the public pointer and the operation
   outcome together. After reading the commit, register the range owned by v2 in
   the Cell and release the limit with the new authority. Point dependencies
   after D to v2, and then resume emission. A v2 that has been published is
   never treated as aborted.
6. **Failure and retirement.** On a verification mismatch, a timeout or a
   conflicting erasure before publication, persist the abort and resume
   acquisition and emission on the safe v1. If the response was lost, query the
   facts with the same operation ID. Keep the evidence of v1 until its
   unacquired, parked, running and dependency-waiting work has finished or been
   explicitly migrated to equivalent evidence, and its old writes are rejected.
   Let a rollback candidate catch up again, and follow the same procedure when
   going back.

For example, a plan that stops v1 at C=100 does not emit 101 while it still
depends on v1. If 101 already depends on v1, run v1 at least through 101 and
take C again. An application that cannot stop emitting the target types keeps
acquisition and writes on v1, and postpones the switch until it can fix a
boundary after which no old dependency is added.

### 7.4 Start an erasure after the work it depends on has finished

**Accepting an erasure request is separate from the point at which reinsertion
starts to be rejected.** This section distinguishes the business event of
cancelling an order from the erasure of the stream history itself.

1. **Prepare.** In the Cell, close new business updates, retroactive additions
   of processing obligations and conflicting switches for the target ID. Reads
   continue, as do the delivery of events already committed and the creation of
   evidence. Examine the subscriptions of other Apps too. List every generation
   that a participant holds, including old generations that only keep evidence,
   generations under construction, those being retired and those kept for
   rollback. Serialize the authority to acquire, register and erase on the same
   target, so that a dependency's transaction or a new reservation of a delayed
   effect cannot slip past the decision.
2. **Drain.** Check required processing, the Views it depends on, parked
   streams, work not yet acquired, running authority, unresolved external
   deliveries and remaining timers. If a dependency has no receipt yet, let its
   writes continue. A subscription with unprocessed work stops the erasure by
   default. Explicitly excluding an optional subscription does not remove a
   required dependency. If completion needs a new business update, **abort
   here** and finish the necessary business processing first.

   **When an aggregate is rebuilt.** Another order B may depend on a list that
   closes for the erasure of A. For every affected generation, close the
   emission, registration and deployment that would add old dependencies, and
   examine the unacquired, parked and re-executed work of all streams. Finish at
   this stage any dependency that only the old public pointer can satisfy. For a
   dependency that can move, confirm that the data after the erasure can satisfy
   the same evidence and publication conditions, and fix the migration plan and
   the history it needs. Verify with a trial rebuild without the erased target
   if necessary. Freeze the affected processing and check the last changes
   again. If the conditions are not met, abort before the decision and resume
   the original processing.
3. **Decide the erasure.** Fix the target and all participants. In a
   configuration that restores from old backups, first leave
   `(source, epoch, operation ID, target, participants, preparing)` in an
   external ledger that is never rolled back. Then, in one Cell transaction,
   check again that the participants are fixed, the erased target itself has
   zero unresolved obligations, and the dependencies of other streams are
   finished or ready to migrate. The same transaction closes new processing
   authority and commits the irrevocable start of the erasure. Advance the same
   operation to confirmed erasure in the external ledger before executing the
   erasure. It cannot be aborted after the commit. An abort is decided in the
   Cell exclusively with the start of the erasure. If there is an external
   ledger, record the abort there before releasing the preparation. If the state
   is unknown, stop and query the same operation.
4. **Erase on the application side.** Advance the deletion generation in the
   same management row that publication uses. Forbid reinsertion, and erase the
   target's data and processing records from every generation. Keep the evidence
   of other orders. If an aggregate must be recalculated, stop reads and
   publication and run the standalone rebuild in section 8.1 based on the mark
   of the committed erasure. Merely making it unavailable to the public does not
   report the erasure as complete. Publication based on an old verification and
   writes from old workers are rejected.
5. **Erase on the Cell side.** After confirming that the participants have
   finished, proceed with the permanent reservation of the ID, the invalidation
   of claims, the prohibition on reusing outcomes and the erasure of history in
   parts. FoundationDB leaves tombstones that can be told apart from missing
   data and resumes where it left off after an interruption. Take care also with
   past decisions of commands on two streams whose first target is the other
   stream. A replay checks whether the targets it refers to were erased. If so,
   it does not restore the earlier response and also refuses to execute the same
   request anew. The proof in section 6.1 that serves only reconciliation is
   kept separate from ordinary outcomes. After the erasure it is used only to
   reconcile the original decision and to prevent another acceptance. A target
   whose erasure is committed is out of scope during replay, and no new receipt
   is created. `Applied` reports that it was erased.

Registration checks the same deletion records. A target whose erasure is not yet
committed is isolated. If it is committed, processing and publication are not
allowed until the erasure has been taken in. A participant cannot leave while
processing is under way. A configuration that erases without an external ledger
states in advance that an old backup cannot be published as is.

A plain erasure in the Cell can have zero participating application databases.
Operational displays distinguish an erasure in the Cell from one that includes
the registered external stores. The erasure of unregistered copies, data already
read or email already sent is not guaranteed.

<a id="restore"></a>

## 8. What to keep through a failure and what to stop on a restore

### 8.1 Restarting and restoring to the past

After an ordinary crash, work resumes from the same history. If a response is
lost during processing, the same ID is used to find the outcome, and an
unconfirmed grant is redelivered after it expires. While waiting for a database
to recover, concurrency and queues are limited so that new requests can be
refused as overload. A response lost after a commit is never turned into a
business rejection.

**Restoring an old backup is a different operation.** If a log is restored twice
from sequence number 10, each copy can have its own, different 11. Events of the
original history keep their original eventID, and only events first committed
after the restore get the new epoch. Two histories that claim the same source
never run at the same time.

1. **Isolate.** Stop writes, delivery, sends, publication, Query and `Applied`.
   Stop the processes and also revoke old connections and credentials. Issue a
   new epoch that rolling back a backup cannot reuse, and set it in both the
   Cell and the participating application databases. Do not publish until the
   rejection of old authority is confirmed.
2. **Check consistency.** Reconcile with a deletion ledger that covers the time
   from the restore point to the completed isolation without gaps. Reapply
   confirmed erasures to all participants. For an erasure still in preparation,
   keep the target and the affected aggregates private and closed to updates
   until external evidence decides between abort and erasure. The absence of a
   record in the restored Cell is not evidence of an abort. If no record covers
   the period, do not resume the affected scope. Inspect the log, outcomes,
   subscriptions, unfinished deployments, authority and timers. On FoundationDB,
   confirm that the binding outside the domain and the source match, isolate the
   old audit deadline and `audit_cut`, and audit the entire history again. The
   current `Audit` skips lanes that are already `Halted`. Reconcile isolated
   lanes individually and do not resume them until they are repaired or rebuilt.
3. **Rebuild reads.** Reuse only a generation whose history, processing range,
   progress, parked streams and deletion state match and that has been
   reconciled with the View skip ledger described below. For the others, carry
   the standalone rebuild described below through verification, and commit the
   public pointer after the next step reconciles external deliveries. Attaching
   a different eventID does not remove past aggregate values. The rebuild gets
   only dedicated acquisition and write authority that cannot send externally.
   Ordinary queries, delivery and sends stay stopped.
4. **Reconcile external deliveries.** Examine also what was recorded before the
   restore point and first sent after it. Search the destination and records
   that are never rolled back for sends from events that the restore removed.
   The absence of a Step in the Cell is not grounds for treating something as
   unsent. An individual operation that cannot be reconciled is `Unknown`, and a
   range that cannot even be enumerated stops sending. Reservations that may
   already have fired are treated the same way.

   All reservations of the old epoch stop firing, and one that was accepted is
   linked to its outcome. Use history that is never rolled back to confirm the
   original obligation, including cancellations, replacements, commits of the
   right to fire and new reservations made after the restore point. A
   reservation that was cancelled or replaced before its firing committed stays
   void. One whose firing committed is reconciled as the independent firing
   request it was at that time. Isolate it if this is unknown. For an obligation
   that survives, a rebooking operation assigns the new epoch and a new ID only
   if it can be proved that the reservation did not fire or was not accepted,
   and future acceptance of the old attempts can also be refused. One
   transaction saves the invalidation of the old ID, the mapping from old to new
   and the new reservation. Redelivery of the original event does not revive an
   invalidated reservation. A reservation that a person makes as a new business
   decision is distinguished from one carried over by the restore.
5. **Resume.** Check the roles, emission conditions and dependencies again, and
   give new processing authority only to the proven range. Do not resend an old
   operation with its epoch replaced. Carry it over as a new recovery operation
   built from the reconciled records. Where history is insufficient, show the
   unknown IDs and the missing evidence so that a person can decide what to do.

**Recovering the prohibition records of a View.** Even when the Cell and the
application database return to the same point in time, the generation resumes
only after the ledger in section 4.3 confirms the operator decisions made after
the restore point. A confirmed erasure takes top priority, and no record is
reinserted for an erased target. A rollback never reuses an internal generation
ID for another generation.

- An `Omitted` record whose original history and generation match is restored
  under the same key in the application database while ordinary updates stay
  closed. Then the needed unconsumed skip marks are restored in the Cell.
  Progress does not jump ahead, and the prohibition also remains for the range
  already passed. After an interruption, the same recovery operation resumes.
- An `Applied` entry in the ledger is not the update itself. If the restored
  database does not have both the update and its evidence, the entry is not
  copied to report success, and the data is rebuilt from history. For an entry
  in preparation, the original committed records show how it was settled. The
  generation does not resume when reconciliation is impossible, records
  contradict each other or it is unknown whether all decisions after the restore
  point are covered. Publication is considered again only after an empty new
  generation is verified under an explicit policy of exclusion or repair. A
  prohibition that cannot be confirmed is never lifted silently.

**Keeping a decision not to send after a rollback.** Operator skips and
automatic give-ups of an Action must remain recoverable after they have passed,
with the processing ID, the range of targets, the decision and the operation ID
of that time. A configuration that supports restore records the preparation in
the external ledger as it does for an erasure, records the decision in the Cell,
and then confirms it externally. On a restore, confirmed entries are taken in
before any new delivery, even if their marks are gone. An unrecorded `urdr.Skip`
from an optional handler can be evaluated again, as in ordinary redelivery. To
stop a send permanently, use an explicit decision that can be recovered. If the
reason for passing is unknown and an operational prohibition cannot be ruled
out, even the first send is not allowed for that range.

**Recovering sends and choices lost in a rollback.** For example, suppose a
rollback goes back to before the branch to an accepted effect Y was recorded.
Even if Y itself is reconciled, recomputation can choose a different effect Z.
During isolation, ordinary redelivery does not fill this gap.

- For each unit of processing that has returned to an unprocessed state,
  reconcile the original eventID, processing ID, contract and destination of
  that time, the committed branches and needed Steps, the request, reservations,
  attempts and outcomes. Everything except what the fixed contract determines
  uniquely needs confirmation from the destination or from records that are
  never rolled back. If the candidates for a dynamic destination or the
  processing that disappeared cannot be enumerated, the whole target range also
  stops.
- The reconciliation in section 6.2 is used for an unresolved record confirmed
  to have no gap through its last existing attempt. If records are missing,
  including attempts in the middle or at the end, a dedicated recovery operation
  checks the new epoch, the recovery operation ID, the external evidence and the
  original identity. It then restores the lost choice and delivery record under
  the original key. For a tracked send, the attempt ID is verified too. When
  nothing was written before the send, the fixed contract of that time and the
  destination's decision are used, and no attempt ID that never existed is
  assigned.
- An identical record is reused, and only missing ones are created
  conditionally. If there is a lot of data, it is prepared in a private area. It
  is used after one transaction confirms that there is no contradiction and
  everything is present. On redelivery, the recovered choices and outcomes take
  precedence, and the original processing is not recomputed to overwrite them.
  If the original event no longer exists, nothing runs automatically and the
  case goes to business reconciliation. For processing with an unknown delivery,
  insufficient evidence or a contradiction, re-execution and the issuing of
  alternative effects also stop.

**Standalone rebuild when there is no old public pointer.** This is used for a
first build, disaster recovery and recalculating aggregates after an erasure.
Even if unacquired Actions that need the old generation to be public remain, it
does not wait for the draining of the old generation in section 7.3.

1. Close the affected emission, dependency changes, ordinary processing and
   external publication, and fix the end C of the history after erasures are
   applied. Enumerate outstanding dependencies, including unacquired, parked and
   re-executed work. For a restore, prepare a new internal generation with the
   same contract and conversion rules as the old one. For a first build, use a
   new contract.
2. Build an empty area up to C. If baseline data is used, also verify the
   evidence for each event that dependencies need. Never treat a past skip
   silently as applied. Restore the needed exclusions or make an explicit
   repair. Compare the verification items in section 7.3 with expected values
   derived independently from the history after erasures. A range in which the
   evidence of all inherited dependencies, the grounds for exclusions or the
   state of external deliveries cannot be reconciled stays closed, and the
   reason is reported.
3. For a restore, finish the reconciliation of external deliveries above by this
   point. Prepare privately the mapping of dependencies from the old generation
   to the new one. If publication is a condition, this is limited to cases where
   republishing the same contract satisfies it. Following section 5.2, commit
   the public pointer and the operation outcome in the application database, and
   then activate the mapping in the Cell. After an interruption, reconcile
   whether publication happened and continue. The processing IDs, original
   eventIDs and effect keys do not change. For a first build or a restore, run
   this before ordinary processing resumes. During an erasure, run it as part of
   the erasure procedure. Ordinary processing, including external reads, stays
   closed until the respective conditions for resuming after the restore or the
   erasure are met. After resuming, the Action checks publication and
   application again.

**The contract between resends and restores.** The epoch is never added to the
outcome key in section 3.1 to allow a separate new execution. Generated clients
fix the first target epoch together with the request. A caller that retries
across calls saves the resend record in section 3.1. A request of an old epoch
is only for queries, and it returns only an outcome whose authorization, input
and recorded first epoch match. Old tokens are void and are not converted
automatically to new ones. If no record exists, the answer is "outcome unknown
because of recovery". The request is not executed again with the current epoch
attached. If an existing outcome has a first epoch that differs from the current
request, reconciliation is required.

Telling a new request apart from one that lost its first epoch and whose outcome
was rolled back requires a business record that a restore does not remove. For
important calls, the information for a resend must be saved before the first
send, and a resend without it is refused. Prevention of double execution cannot
be promised when a client that lost this information issues the request again as
a new operation.

### 8.2 The scope of a failure and the operator's decision

| Observation | Automatic response | Evidence needed to resume |
| --- | --- | --- |
| One order fails repeatedly | Park the stream. Stop the shard if the ordering contract requires it | Failed position, next attempt, parking slots, permitted resolving operations |
| A whole destination does not respond | Limit concurrency and the attempt rate. Set aside operations with unknown outcomes | Results of probe requests, number of unique acceptances after recovery |
| One lane is damaged | Stop that lane. Do not guess its progress | Reconciliation of history with external receipts, or a rebuild in a new generation |
| The FoundationDB audit is not fresh enough | Pause the affected delivery | A successful new audit. Show staleness and damage separately |
| The log or its reference indexes are damaged | Stop writes and delivery of the Cell | A consistent restore and a full audit. Merely clearing the stop mark is not allowed |
| The administrative process stops in the middle of a switch | Fetch the stage on both sides again for each operation ID | How far publication, the start of an erasure or a change of owner has committed |

In addition to the last position passed, monitoring shows the oldest unresolved
position and its age, the number of parked streams and how long parking has been
full, dependency waits, unknown deliveries, the age of the audit and the stage
of deployment operations. Stream IDs and error text are not used as metric
labels. Operation history is paged by target, time and operation ID. The number
of operator skips is counted over the range whose passing an acknowledgement has
committed. Logs and counters are not the authoritative source for
reconciliation.

<a id="cost"></a>

## 9. Cost and order of adoption

### 9.1 State that grows and where load concentrates

| Unit | What grows | Limits and measures in the design |
| --- | --- | --- |
| Log | Events, stream indexes, outcomes and claims. The head of a popular SKU is contended | Measure the number of new streams and concentrated updates separately. Do not silently split strict uniqueness |
| Number of shards S, number of running subscriptions G | Emission control O(S), and progress and the search for work O(G×S). Concurrent new generations count toward G | The number of shards is chosen at creation. Resharding without downtime is out of scope. Also measure empty reads, audits and the release of waits |
| Parking | By default at most 16×G×S parked heads. Stop positions, unconsumed skip marks and wait information add to this | Keeps no copy of later events. The amount of operation history grows separately |
| View | Keeping the latest version is proportional to the number of streams. Increments and evidence are proportional to the number of targets in each generation | Collect one generation at a time after resolving old authority and unacquired dependencies. Measure contention on the publication management row and on popular aggregate rows |
| Actions, timers and administration | Unfinished Steps, delivery records, last changes, tombstones and operation outcomes | Lifetimes differ. Do not delete unresolved or resendable items based on count alone. Keep the external ledger that supports restore while a backup that may be used or an unresolved operation remains. Monitor the cost of searching history separately from the amount stored permanently |

FoundationDB keeps a structure in which several streams of one shard can commit
independently. No shared counter that orders everything is added. Before adding
Apps, separate where time is spent waiting. The candidates are contention on
heads, reads of control records, the placement of logs, outcomes and the reverse
index of Unique, audits, aggregate rows in the external database and the
destination of sends. Adding capacity does not change the meaning of processing
authority or processing IDs.

### 9.2 What to build first

1. **Get the minimal configuration working.** Run the generated cart API,
   commands, state queries, a list owned by the application and independent
   notifications in one App. Make IDs, epochs, event ranges, conditional changes
   and contract differences part of a contract shared by direct connections and
   HTTP. Compare the cost of the ordinary path first.
2. **Get failures and deployment working.** Deploy the list and notifications
   separately, using processing IDs, redelivery, timers, emission control,
   compatibility checks, Replace and Split. Verify recovery from a total outage
   and an incompatible rollback. A registration that asks for an unimplemented
   guarantee is rejected.
3. **Strengthen only the Views that need it.** Add `Applied`, skips, switching
   of publication, tracking of external sends, erasure and restore. Try lost
   responses and restarts with a separate database, and pass the
   [counterexamples from both reviews](EVIDENCE.md#reviews). The corresponding
   operations are not enabled until all of these are in place.
4. **Choose by experiment.** Turn on parallelism within a grant, changes to the
   search for work and write optimizations one at a time. Do not decide on
   adoption from a run that fails the
   [measurement conditions](EVIDENCE.md#measurement).

Start with a new domain and no compatibility layer. To move existing data,
freeze processing and establish the mapping of outcomes, unresolved effects,
reservations and deletion records to new IDs. Never infer a missing mapping
from the order of retries or discard existing data automatically.

**Adoption depends on the cost of ordinary purchases and the business
outcomes during failures.** Before adopting the design, reproduce the
counterexamples against the implementation, verify the fixes, measure the
effect on load and test the restore procedure.
