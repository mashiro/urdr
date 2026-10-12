# urdr — Developer API (milestone 1, draft)

The Go API an application developer uses, designed from [SPEC.md](SPEC.md).
Shown to the owner before implementation.

Design rules, following SPEC.md's "choose the better implementation":

- **No reflection, no naming conventions**: everything is plain typed Go,
  checked by the compiler.
- **Each stream type's events are one closed union**: a proto message with
  a `oneof`, as typed event sourcing does in any language. A handler cannot
  return another stream's event and `Apply` cannot handle one (compile
  errors); a `switch` that misses an event is reported by the `exhaustive`
  linter.
- **Go's Opaque protobuf API** (`default_api_level=API_OPAQUE`, the
  recommended API for new Go code): builders and `Which…()` case constants,
  which the linter can check. Proto files stay plain `proto3`.
- **No extra code generator**: the standard `protoc-gen-go` and
  `protoc-gen-connect-go` output is used as is; the developer writes one
  line per RPC to hand it to urdr. (A `protoc` plugin that writes that line
  can come later if it proves repetitive.)
- **`database/sql`** for the developer's SQL, so read models work with any
  driver-level tool (`sqlc`, plain SQL) and do not depend on the adapter.
  This means adapters are for SQL databases.

## 1. Proto

Commands and events are the developer's messages; a stream type's events
are gathered in one message with a `oneof`. A command RPC usually returns
urdr's `CommandResult` — the command was accepted and where its events
landed; data is read through queries. A command that needs its own response
message can have one (§3).

```proto
syntax = "proto3";
package cart.v1;

import "urdr/v1/urdr.proto";

service CartService {
  rpc AddItem(AddItem) returns (urdr.v1.CommandResult);
  rpc RemoveItem(RemoveItem) returns (urdr.v1.CommandResult);
  rpc GetCart(GetCartRequest) returns (GetCartResponse);
}

message AddItem    { string cart_id = 1; string sku = 2; int32 quantity = 3; }
message RemoveItem { string cart_id = 1; string sku = 2; }

message CartEvent {
  oneof event {
    ItemAdded   item_added   = 1;
    ItemRemoved item_removed = 2;
  }
}
message ItemAdded   { string sku = 1; int32 quantity = 2; }
message ItemRemoved { string sku = 1; }

message GetCartRequest  { string cart_id = 1; }
message GetCartResponse { map<string, int32> lines = 1; }
```

urdr ships `urdr/v1/urdr.proto`:

```proto
message CommandResult {
  string stream_id = 1;  // "cart-42"
  uint64 version   = 2;  // the stream's version after the command
  uint64 position  = 3;  // global position of the command's last event
}
```

## 2. State, decisions, evolution

The state is a plain Go type. Its `Apply` builds the next state from an
event; command handlers are ordinary functions (here methods) that decide
events from the state.

```go
type Cart struct {
	Lines map[string]int32
}

func (c Cart) Apply(e *cartv1.CartEvent) Cart {
	if c.Lines == nil {
		c.Lines = map[string]int32{}
	}
	switch e.WhichEvent() {
	case cartv1.CartEvent_ItemAdded_case:
		ev := e.GetItemAdded()
		c.Lines[ev.GetSku()] += ev.GetQuantity()
	case cartv1.CartEvent_ItemRemoved_case:
		delete(c.Lines, e.GetItemRemoved().GetSku())
	}
	return c
}

func (c Cart) AddItem(ctx context.Context, cmd *cartv1.AddItem) ([]*cartv1.CartEvent, error) {
	if cmd.GetQuantity() <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("quantity must be positive"))
	}
	return urdr.Events(cartv1.CartEvent_builder{
		ItemAdded: cartv1.ItemAdded_builder{Sku: cmd.GetSku(), Quantity: cmd.GetQuantity()}.Build(),
	}.Build()), nil
}

func (c Cart) RemoveItem(ctx context.Context, cmd *cartv1.RemoveItem) ([]*cartv1.CartEvent, error) {
	if _, ok := c.Lines[cmd.GetSku()]; !ok {
		return nil, errors.New("item not in cart") // → FailedPrecondition
	}
	return urdr.Events(cartv1.CartEvent_builder{
		ItemRemoved: cartv1.ItemRemoved_builder{Sku: cmd.GetSku()}.Build(),
	}.Build()), nil
}
```

Contracts in the `urdr` package:

```go
// S is a stream's state; its zero value is the state of an empty stream.
// E is the stream type's event union.
type State[S any, E proto.Message] interface {
	Apply(event E) S
}

// Decide is a command handler: it decides events from the state and the
// command, and does not call external services (it may run more than once).
type Decide[S State[S, E], E, C proto.Message] func(state S, ctx context.Context, cmd C) ([]E, error)

// Events is a convenience for returning a slice of events.
func Events[E proto.Message](events ...E) []E
```

A method expression such as `Cart.AddItem` has exactly the `Decide` shape
(receiver first), so handlers are passed without wrappers, and every type
parameter is inferred.

Errors from a handler: a `*connect.Error` passes through with its code; any
other error becomes `FailedPrecondition`. Returning no events is a valid
no-op that still succeeds.

## 3. Wiring a command RPC

```go
type cartServer struct {
	carts *urdr.Stream[Cart, *cartv1.CartEvent]
	lines *urdr.Projection
	db    *sql.DB
}

func (s *cartServer) AddItem(ctx context.Context, req *connect.Request[cartv1.AddItem]) (*connect.Response[urdrv1.CommandResult], error) {
	return urdr.Handle(ctx, s.carts, req.Msg.GetCartId(), req, Cart.AddItem)
}

func (s *cartServer) RemoveItem(ctx context.Context, req *connect.Request[cartv1.RemoveItem]) (*connect.Response[urdrv1.CommandResult], error) {
	return urdr.Handle(ctx, s.carts, req.Msg.GetCartId(), req, Cart.RemoveItem)
}
```

`urdr.Handle` loads `cart-<id>`, runs the handler, appends with optimistic
concurrency (re-deciding on a lost race), runs inline projections in the
same transaction, and returns the `CommandResult`. Passing a handler of
another stream type (one returning `*orderv1.OrderEvent`) does not compile.

When a command needs its own response message, `urdr.Execute` does the same
work and returns the result for the developer to build the response from:

```go
func (s *orderServer) PlaceOrder(ctx context.Context, req *connect.Request[orderv1.PlaceOrder]) (*connect.Response[orderv1.PlaceOrderResponse], error) {
	res, err := urdr.Execute(ctx, s.orders, req.Msg.GetOrderId(), req, Order.Place)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(orderv1.PlaceOrderResponse_builder{Position: res.Position, Total: res.State.Total()}.Build()), nil
}
```

`urdr.Result[S]` holds `StreamID`, `Version`, `Position` and the new `State`.

**Command ids**: the client sends the standard `Idempotency-Key` header.
With it, a repeat returns the first result (or the first rejection). Without
it, the command is not deduplicated.

## 4. Projections

A projection is named and has a mode; it handles each stream type it reads
with a typed function.

```go
lines := app.Projection("cart_lines", urdr.Inline)

urdr.On(lines, carts, func(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*cartv1.CartEvent]) error {
	switch e.Event.WhichEvent() {
	case cartv1.CartEvent_ItemAdded_case:
		ev := e.Event.GetItemAdded()
		_, err := tx.ExecContext(ctx, `
			INSERT INTO cart_lines (cart_id, sku, quantity) VALUES ($1, $2, $3)
			ON CONFLICT (cart_id, sku) DO UPDATE SET quantity = cart_lines.quantity + $3`,
			e.ID, ev.GetSku(), ev.GetQuantity())
		return err
	case cartv1.CartEvent_ItemRemoved_case:
		_, err := tx.ExecContext(ctx, `DELETE FROM cart_lines WHERE cart_id = $1 AND sku = $2`,
			e.ID, e.Event.GetItemRemoved().GetSku())
		return err
	}
	return nil
})
```

- Mode: `urdr.Inline` (in the command's transaction) or `urdr.Background`.
- A projection reading several stream types calls `urdr.On` once per
  stream type; a background one still sees all its events in global order.
- A unique-constraint violation in an inline projection fails the command
  with `AlreadyExists`; that is how a value is kept unique across streams.
- The developer creates `cart_lines` with their own migrations; urdr only
  creates its own tables (`app.Migrate(ctx)`).
- `urdr.Envelope[E]`:

  ```go
  type Envelope[E proto.Message] struct {
  	Type       string    // stream type, "cart"
  	ID         string    // stream id, "42"
  	Version    uint64    // the event's version in its stream
  	Position   uint64    // the event's global position
  	RecordedAt time.Time
  	Event      E
  }
  ```

## 5. Queries

Plain Connect handlers reading the developer's tables. To read a background
projection after the client's own command, the client sends the command's
`position` in the `Urdr-Position` header and the handler waits for it:

```go
func (s *cartServer) GetCart(ctx context.Context, req *connect.Request[cartv1.GetCartRequest]) (*connect.Response[cartv1.GetCartResponse], error) {
	if err := s.lines.Await(ctx, req); err != nil { // req is a connect.AnyRequest; no-op without the header
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT sku, quantity FROM cart_lines WHERE cart_id = $1`, req.Msg.GetCartId())
	// ...
}
```

`Await` returns immediately for inline projections and when the header is
absent; it honours the context's deadline.

## 6. The application

```go
func main() {
	ctx := context.Background()
	db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	// ...
	app := urdr.New(postgres.New(db))
	carts := urdr.NewStream[Cart, *cartv1.CartEvent](app, "cart")
	lines := app.Projection("cart_lines", urdr.Inline)
	urdr.On(lines, carts, projectCartLines)

	if err := app.Migrate(ctx); err != nil { /* ... */ }
	go app.Run(ctx) // background projections; returns when ctx ends

	mux := http.NewServeMux()
	mux.Handle(cartv1connect.NewCartServiceHandler(&cartServer{carts: carts, lines: lines, db: db}))
	http.ListenAndServe(":8080", h2c.NewHandler(mux, &http2.Server{}))
}
```

Options on `urdr.New`, each with a default:

| Option | Default | Meaning |
| --- | --- | --- |
| `urdr.WithMaxAttempts(n)` | 5 | Decisions per command before `Aborted` |
| `urdr.WithCommandIDRetention(d)` | forever | How long `Idempotency-Key`s are kept |

## 7. Packages

| Package | Contents |
| --- | --- |
| `github.com/mashiro/urdr` | `App`, `Stream`, `Handle`, `Execute`, `Projection`, `On`, `Envelope` |
| `github.com/mashiro/urdr/postgres` | The PostgreSQL adapter |
| `github.com/mashiro/urdr/gen/urdr/v1` | Generated `CommandResult` |
| `github.com/mashiro/urdr/examples/cart` | The shopping-cart example |

## 8. The adapter contract

What a database adapter implements (not used by application developers):

- Load a stream's events in order.
- In one transaction: check the expected version, append events (assigning
  versions and global positions), record the command id and its result,
  and give the transaction to inline projections; a version mismatch is a
  distinct error so the command can be re-decided, and a unique violation
  is recognised so it maps to `AlreadyExists`.
- Look up a command id's recorded result.
- Read events after a global position without ever skipping one that
  commits late.
- Store a projection's position in the same transaction as its writes.
