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
- **Clients call commands and queries over Connect.**
- **Commands and events are types defined in `.proto`.**
- **The database sits behind an adapter**, so another database can be
  plugged in; supporting more than one is welcome but not required. The
  first adapter is **PostgreSQL**.
- **Each read-model table chooses when it is updated**: in the command's
  transaction (a client reads its own writes at once) or in the background
  (it may lag).
- **Everything else follows the rule above.**

## 2. What a developer writes

Commands, events and queries in `.proto`; state, handlers, appliers,
projections and queries in Go using the generated types.

```proto
service CartService {
  rpc AddItem(AddItem) returns (AddItemResponse);
}

message AddItem {
  string cart_id = 1;
  string sku = 2;
  int32 quantity = 3;
}

message ItemAdded {
  string sku = 1;
  int32 quantity = 2;
}
```

```go
type Cart struct {
	Lines map[string]int32
}

func (c Cart) AddItem(cmd *cartv1.AddItem) ([]urdr.Event, error) {
	if cmd.Quantity <= 0 {
		return nil, errors.New("quantity must be positive")
	}
	return urdr.Events(&cartv1.ItemAdded{Sku: cmd.Sku, Quantity: cmd.Quantity}), nil
}

func (c Cart) ApplyItemAdded(e *cartv1.ItemAdded) Cart {
	if c.Lines == nil {
		c.Lines = map[string]int32{}
	}
	c.Lines[e.Sku] += e.Quantity
	return c
}
```

Designed in the first milestone and shown to the owner:

- the exact API (method naming, registration);
- how the generated Connect service reaches the framework's
  load → decide → append (a `protoc` plugin, or a thin handler calling the
  framework);
- the response message of a command;
- the limit on re-decisions before a conflict error (§3).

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
- **Concurrent commands on one stream**: optimistic concurrency. The append
  checks the stream's version; a command that lost the race is decided
  again on the new state. After a limited number of lost races in a row it
  fails with a conflict error.
- **Repeated commands**: the client gives each command an id, recorded in
  the same transaction as the append. A command sent again with the same id
  is not run again and gets the first result, including a rejection. Ids
  are kept forever by default; an application may set a retention period.
- **Errors** map to Connect codes: a rejection by the handler →
  `FailedPrecondition` (or `InvalidArgument` for malformed input); a
  conflict → `Aborted`; a unique-value collision (§5) → `AlreadyExists`.
- **Authentication / authorization** is the application's, through Connect
  interceptors. Handlers receive the request context, so they can check
  who is calling.

## 4. Events

- Proto messages, stored in order per stream and overall.
- The stored event type is the message's full proto name.
- **Encoding**: binary protobuf. Proto's own evolution rules then apply —
  fields can be added, and renamed without touching stored events, since
  binary protobuf identifies fields by number. (protojson identifies fields
  by name, so a rename would break old events.)
- **Schema changes** beyond proto's rules (splitting a field, changing its
  meaning): an application registers an upcaster from the old message to
  the new one; old events are upcast when read.
- **Personal data** (a user asks to be forgotten, but their name is inside
  stored events): opt-in crypto-shredding — marked fields are encrypted
  with a per-subject key, and deleting the key makes them unreadable.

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
  and its position update are one transaction. On an event it cannot apply
  it stops and reports the error rather than skipping the event.
- **Queries** read the tables. A query may pass the global position from a
  command's response to wait until a background projection has reached it,
  so a client can read its own writes from a lagging table when it needs
  to.

## 6. Reacting to events

- **Reactors** run in the background like background projections, and do
  side effects (e.g. send a confirmation email when an order is placed).
  Delivery is at least once with retries, so a reactor must tolerate a
  repeat; its position is recorded only after it succeeds.
- **Process managers** react to events by issuing commands, possibly after
  a timer (e.g. after an order is placed, reduce the stock). The commands
  carry ids derived from the triggering event, so a retried reaction does
  not run a command twice.
- **Subscriptions**: other services follow the events over a Connect
  streaming RPC, from a position they keep. A relay to Kafka or similar can
  be built on it; the framework does not ship one.

## 7. Snapshots

Opt-in per stream type, for long streams. A snapshot stores the state with
a version of the state type; when the state type changes, old snapshots are
ignored and the state is rebuilt from events.

## 8. Keeping scale-out possible

Not built now; the design only keeps it open:

- Application processes hold no state that another process would need: a
  stream's state is rebuilt from the database (or a snapshot in it), and
  concurrency is decided by the database.
- Projections, reactors and process managers record their position in the
  database, so another process can take one over.

## 9. Milestones

1. Commands (§3), events with binary encoding (§4), projections and queries
   (§5), the PostgreSQL adapter, and the shopping-cart example application.
2. Reactors, process managers and subscriptions (§6).
3. Snapshots (§7), upcasters and crypto-shredding (§4).

## Not in scope (unless the owner adds it)

Multiple nodes, replication, partitioning, a control plane, a Kafka relay,
and any mechanism whose only purpose is to enforce how applications are
written.
