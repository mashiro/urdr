# urdr — Developer API (milestone 1, draft)

The Go API an application developer uses, designed from [SPEC.md](SPEC.md).
Shown to the owner before implementation.

Design rules, following SPEC.md's "choose the better implementation":

- **No reflection, no naming conventions**: everything is plain typed Go —
  generics and type switches, checked by the compiler.
- **No extra code generator**: the standard `protoc-gen-go` and
  `protoc-gen-connect-go` output is used as is; the developer writes one
  line per RPC to hand it to urdr. (A `protoc` plugin that writes that line
  can come later if it proves repetitive.)
- **`database/sql`** for the developer's SQL, so read models work with any
  driver-level tool (`sqlc`, plain SQL) and do not depend on the adapter.
  This means adapters are for SQL databases.

## 1. Proto

Commands and events are the developer's messages. A command RPC usually
returns urdr's `CommandResult` — the command was accepted and where its
events landed; data is read through queries. A command that needs its own
response message can have one (§3).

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

func (c Cart) Apply(e proto.Message) Cart {
	if c.Lines == nil {
		c.Lines = map[string]int32{}
	}
	switch e := e.(type) {
	case *cartv1.ItemAdded:
		c.Lines[e.Sku] += e.Quantity
	case *cartv1.ItemRemoved:
		delete(c.Lines, e.Sku)
	}
	return c
}

func (c Cart) AddItem(ctx context.Context, cmd *cartv1.AddItem) ([]proto.Message, error) {
	if cmd.Quantity <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("quantity must be positive"))
	}
	return []proto.Message{&cartv1.ItemAdded{Sku: cmd.Sku, Quantity: cmd.Quantity}}, nil
}

func (c Cart) RemoveItem(ctx context.Context, cmd *cartv1.RemoveItem) ([]proto.Message, error) {
	if _, ok := c.Lines[cmd.Sku]; !ok {
		return nil, errors.New("item not in cart") // → FailedPrecondition
	}
	return []proto.Message{&cartv1.ItemRemoved{Sku: cmd.Sku}}, nil
}
```

Contracts in the `urdr` package:

```go
// S is a stream's state; its zero value is the state of an empty stream.
type State[S any] interface {
	Apply(event proto.Message) S
}

// Decide is a command handler: it decides events from the state and the
// command, and does not call external services (it may run more than once).
type Decide[S State[S], C proto.Message] func(state S, ctx context.Context, cmd C) ([]proto.Message, error)
```

A method expression such as `Cart.AddItem` has exactly the `Decide` shape
(receiver first), so handlers are passed without wrappers.

Errors from a handler: a `*connect.Error` passes through with its code; any
other error becomes `FailedPrecondition`. Returning no events is a valid
no-op that still succeeds.

## 3. Wiring a command RPC

```go
type cartServer struct {
	app   *urdr.App
	carts *urdr.Stream[Cart]
	db    *sql.DB
}

func (s *cartServer) AddItem(ctx context.Context, req *connect.Request[cartv1.AddItem]) (*connect.Response[urdrv1.CommandResult], error) {
	return urdr.Handle(ctx, s.carts, req.Msg.CartId, req, Cart.AddItem)
}

func (s *cartServer) RemoveItem(ctx context.Context, req *connect.Request[cartv1.RemoveItem]) (*connect.Response[urdrv1.CommandResult], error) {
	return urdr.Handle(ctx, s.carts, req.Msg.CartId, req, Cart.RemoveItem)
}
```

`urdr.Handle` loads `cart-<id>`, runs the handler, appends with optimistic
concurrency (re-deciding on a lost race), runs inline projections in the
same transaction, and returns the `CommandResult`.

When a command needs its own response message, `urdr.Execute` does the same
work and returns the result for the developer to build the response from:

```go
func (s *orderServer) PlaceOrder(ctx context.Context, req *connect.Request[orderv1.PlaceOrder]) (*connect.Response[orderv1.PlaceOrderResponse], error) {
	res, err := urdr.Execute(ctx, s.orders, req.Msg.OrderId, req, Order.Place)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&orderv1.PlaceOrderResponse{Position: res.Position, Total: res.State.Total()}), nil
}
```

`urdr.Result[S]` holds `StreamID`, `Version`, `Position` and the new `State`.

**Command ids**: the client sends the standard `Idempotency-Key` header.
With it, a repeat returns the first result (or the first rejection). Without
it, the command is not deduplicated.

## 4. Projections

```go
app.Projection("cart_lines", urdr.Inline, func(ctx context.Context, tx *sql.Tx, e urdr.Envelope) error {
	switch ev := e.Event.(type) {
	case *cartv1.ItemAdded:
		_, err := tx.ExecContext(ctx, `
			INSERT INTO cart_lines (cart_id, sku, quantity) VALUES ($1, $2, $3)
			ON CONFLICT (cart_id, sku) DO UPDATE SET quantity = cart_lines.quantity + $3`,
			e.ID, ev.Sku, ev.Quantity)
		return err
	case *cartv1.ItemRemoved:
		_, err := tx.ExecContext(ctx, `DELETE FROM cart_lines WHERE cart_id = $1 AND sku = $2`, e.ID, ev.Sku)
		return err
	}
	return nil
})
```

- Mode: `urdr.Inline` (in the command's transaction) or `urdr.Background`.
- A unique-constraint violation in an inline projection fails the command
  with `AlreadyExists`; that is how a value is kept unique across streams.
- The developer creates `cart_lines` with their own migrations; urdr only
  creates its own tables (`app.Migrate(ctx)`).
- `urdr.Envelope`:

  ```go
  type Envelope struct {
  	Type       string        // stream type, "cart"
  	ID         string        // stream id, "42"
  	Version    uint64        // the event's version in its stream
  	Position   uint64        // the event's global position
  	RecordedAt time.Time
  	Event      proto.Message
  }
  ```

## 5. Queries

Plain Connect handlers reading the developer's tables. To read a background
projection after the client's own command, the client sends the command's
`position` in the `Urdr-Position` header and the handler waits for it:

```go
func (s *cartServer) GetCart(ctx context.Context, req *connect.Request[cartv1.GetCartRequest]) (*connect.Response[cartv1.GetCartResponse], error) {
	if err := s.app.Await(ctx, "cart_lines", req); err != nil { // req is a connect.AnyRequest; no-op without the header
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT sku, quantity FROM cart_lines WHERE cart_id = $1`, req.Msg.CartId)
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
	carts := urdr.NewStream[Cart](app, "cart")
	app.Projection("cart_lines", urdr.Inline, projectCartLines)

	if err := app.Migrate(ctx); err != nil { /* ... */ }
	go app.Run(ctx) // background projections; returns when ctx ends

	mux := http.NewServeMux()
	mux.Handle(cartv1connect.NewCartServiceHandler(&cartServer{carts: carts, db: db, app: app}))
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
| `github.com/mashiro/urdr` | `App`, `Stream`, `Handle`, `Projection`, `Envelope`, `Await` |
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
