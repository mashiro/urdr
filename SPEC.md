# urdr — Specification (draft 1)

urdr is a Go framework for building CQRS + Event Sourcing applications
easily, without having to think about the machinery.

This draft states only what follows from the owner's requirements. Everything
else is listed under [Open decisions](#open-decisions) for the owner to choose;
nothing there is assumed.

## 1. Requirements (from the owner)

- **Easy**: an application developer writes domain logic and read models in
  plain Go; the framework does the rest.
- **Single node is enough**: one application process and one database is a
  complete deployment.
- **Scale-out stays possible**: nothing in the design may prevent running
  more application processes later. Multi-node operation is not built now.
- **Go**.
- **Clients call commands and queries over Connect.**
- **The database sits behind an adapter**, so another database can be
  plugged in; supporting more than one is welcome but not required.
- **Each read-model table chooses when it is updated**: in the command's
  transaction (a client reads its own writes at once) or in the background
  (it may lag).
- **Usual CQRS / Event Sourcing practice** decides command concurrency and
  repeated commands (§3).

## 2. What a developer writes

A command handler decides events from the current state; an event applier
builds the state; projections turn events into tables; queries read them.

```go
type Cart struct {
	Lines map[string]int
}

type AddItem struct {
	CartID   string
	SKU      string
	Quantity int
}

type ItemAdded struct {
	SKU      string
	Quantity int
}

func (c Cart) AddItem(cmd AddItem) ([]urdr.Event, error) {
	if cmd.Quantity <= 0 {
		return nil, errors.New("quantity must be positive")
	}
	return urdr.Events(ItemAdded{SKU: cmd.SKU, Quantity: cmd.Quantity}), nil
}

func (c Cart) ApplyItemAdded(e ItemAdded) Cart {
	c.Lines[e.SKU] += e.Quantity
	return c
}
```

The exact API (method naming, registration, how a command names its stream)
is designed in the first milestone and shown to the owner.

## 3. What the framework does

- **Commands**: loads the stream's state from its events, runs the handler,
  and appends the new events.
- **Concurrent commands on one stream** (optimistic concurrency, the usual
  practice): the append checks the stream's version; a command that lost
  the race is decided again on the new state, since its decision depends
  only on that state. After a few lost races in a row it fails with a
  conflict error.
- **Repeated commands** (the usual practice): the client gives each command
  an id; a command sent again with the same id is not run again and gets
  the first result.
- **Events** are Go structs, stored as JSON (the usual way in Go event
  sourcing), in order per stream and overall.
- **Projections** apply events to read-model tables, each table either in
  the command's transaction or in the background, remembering how far it
  got.
- **Queries** read the tables.

## 4. Keeping scale-out possible

Not built now; the design only keeps it open:

- Application processes hold no state that another process would need: a
  stream's state is rebuilt from the database (a cache is only a cache), and
  concurrency is decided by the database.
- Projections record their position in the database, so another process can
  take a projection over.

## Open decisions

For the owner. Each is a choice, not a requirement; the defaults in brackets
are only suggestions.

1. ~~Database~~: decided — behind an adapter (§1).
2. ~~How clients call~~: decided — Connect (§1).
3. ~~How events are stored~~: decided — Go structs as JSON (§3).
4. ~~When projections run~~: decided — chosen per table (§1).
5. **Process managers / sagas** (reacting to events with commands, timers):
   needed in the first version?
6. **Side effects** (calling external APIs from events, with retries):
   needed in the first version?
7. **Unique values across streams** (e.g. email addresses): needed?
8. **Event schema changes** (renaming fields, upcasting old events): needed
   in the first version?
9. **Other services reading the events** (a subscription API, a Kafka
   relay): needed?
10. **Authentication / authorization**: part of the framework, or left to the
    application?
11. **Deleting personal data**: needed?
12. **Snapshots** of long streams: needed in the first version?
13. **The example application**: keep the shopping cart?
14. ~~Concurrent commands~~: decided — decided again, then a conflict error (§3).
15. ~~Repeated commands~~: decided — command ids (§3).

## Not in scope (unless the owner adds it)

Multiple nodes, replication, partitioning, a control plane, and any
mechanism whose only purpose is to enforce how applications are written.
