# urdr — Developer API

The Go API an application developer uses, designed from [SPEC.md](SPEC.md).
The example application in [examples/cart](../examples/cart) uses all of it.

**Starting an application**: `urdr new <dir>` (`go run
github.com/mashiro/urdr/cmd/urdr@latest new <dir>`) writes a Go module
(`--module`, the directory's name by default) with a service of tasks
that each belong to their user: commands with ids and expected versions,
a query from a task's state, a list from an inline projection a page at a
time, a reactor, a bearer-token check setting the actor, handler tests
and a test over HTTP on SQLite, and a server set up from environment
variables (the database, the users, CORS's origins, the admin server).
It writes the buf workspace that §3 describes, with urdr's protos in
`third_party/proto`, `mise.toml` pinning Go, buf and golangci-lint, a
`.golangci.yml` turning on the `exhaustive` linter (§11), a README saying
how to generate the code (`go get tool`, `buf generate`) and run it, and
an `AGENTS.md` for coding agents working on the application (with a
`CLAUDE.md` that has Claude Code read it): where things are, the commands,
and the rules of this document that a change must keep. Its go.mod
requires the urdr the command was built from, when that is a release.
[examples/starter](../examples/starter) is what it writes, with the
generated code.

Design rules, following SPEC.md's "choose the better implementation":

- **Types guard everything generics can carry**: no reflection, no naming
  conventions, no `proto.Message` or `any` in the developer's API. What
  mismatches are compile errors is listed in §7.
- **Each stream type's events are one closed union**: a proto message with
  a `oneof`, as typed event sourcing does in any language. A handler cannot
  return another stream's event and `Apply` cannot handle one (compile
  errors); a `switch` that misses an event is reported by the `exhaustive`
  linter.
- **Go's Opaque protobuf API** (`default_api_level=API_OPAQUE`, the
  recommended API for new Go code): builders and `Which…()` case constants,
  which the linter can check. Proto files stay plain `proto3`.
- **The standard generated code, plus one optional plugin**: the
  `protoc-gen-go` and `protoc-gen-connect-go` output is used as is; a
  command RPC is handed to urdr in one line, which `protoc-gen-urdr` writes
  from an option on the RPC (§3), or the developer writes by hand.
- **`database/sql`** for the developer's SQL, so read models work with any
  driver-level tool (`sqlc`, plain SQL) and do not depend on the adapter.
  This means adapters are for SQL databases.

## 1. Proto

Commands, their responses and events are the developer's messages; a stream
type's events are gathered in one message with a `oneof`. Every RPC has its
own request and response messages, as Buf's standard lint asks; urdr ships
no message for an application's RPCs, and reads nothing outside them: a
command's id and a query's position to wait for are fields the application
declares. A command's response usually carries
where its events landed, for queries to wait on (§5); data is read through
queries.

```proto
syntax = "proto3";
package cart.v1;

import "urdr/v1/options.proto";

service CartService {
  rpc AddItem(AddItemRequest) returns (AddItemResponse);
  rpc RemoveItem(RemoveItemRequest) returns (RemoveItemResponse);
  rpc GetCart(GetCartRequest) returns (GetCartResponse);
  rpc GetTotals(GetTotalsRequest) returns (GetTotalsResponse);
}

message AddItemRequest    { string cart_id = 1; string sku = 2; int32 quantity = 3; string command_id = 4; }
message RemoveItemRequest { string cart_id = 1; string sku = 2; string command_id = 3; }
message AddItemResponse    { uint64 version = 1; uint64 position = 2; }
message RemoveItemResponse { uint64 version = 1; uint64 position = 2; }

message CartEvent {
  option (urdr.v1.events) = true; // optional: protoc-gen-urdr writes ItemAdded_builder{...}.CartEvent() (§2)
  oneof event {
    ItemAdded   item_added   = 1;
    ItemRemoved item_removed = 2;
  }
}
message ItemAdded   { string sku = 1; int32 quantity = 2; }
message ItemRemoved { string sku = 1; int32 quantity = 2; }

message GetCartRequest  { string cart_id = 1; }
message GetCartResponse { map<string, int32> lines = 1; }
message GetTotalsRequest  { string cart_id = 1; uint64 after = 2; }
message GetTotalsResponse { int32 items = 1; }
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

func (c Cart) AddItem(ctx context.Context, cmd *cartv1.AddItemRequest) ([]*cartv1.CartEvent, error) {
	if len(c.Lines) >= 100 {
		return nil, connect.Errorf(connect.CodeResourceExhausted, "a cart holds at most 100 lines")
	}
	return urdr.Events(cartv1.ItemAdded_builder{Sku: cmd.GetSku(), Quantity: cmd.GetQuantity()}.CartEvent()), nil
}

func (c Cart) RemoveItem(ctx context.Context, cmd *cartv1.RemoveItemRequest) ([]*cartv1.CartEvent, error) {
	quantity, ok := c.Lines[cmd.GetSku()]
	if !ok {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "item not in cart")
	}
	return urdr.Events(cartv1.ItemRemoved_builder{Sku: cmd.GetSku(), Quantity: quantity}.CartEvent()), nil
}
```

`ItemAdded_builder{...}.CartEvent()` builds the event and wraps it in the
union; `protoc-gen-urdr` (§3) writes it, on each event's builder and on the
event itself (`(*ItemAdded).CartEvent()`), for a union marked
`option (urdr.v1.events) = true`. Without the plugin, the union's own
builder does the same: `cartv1.CartEvent_builder{ItemAdded: ...}.Build()`.
The method is named after the union (`Outer_CartEvent()` for a union nested
in `Outer`); an event whose message is in another Go package gets none (Go
adds methods only in a type's own package), and wrapping a nil event
panics. A wrapping method that would collide with the event's generated
fields or methods is rejected during generation.
A request's shape (a positive quantity) is checked by its proto's rules
before the handler runs (§3).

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

Errors from a handler: a rejection is a `*connect.Error`, which passes
through with its code and message, and is the command's decision, recorded
under its id (§3) unless its code says otherwise (`Internal`, `Unknown`,
`Aborted`, `Unavailable`, `Canceled`, `DeadlineExceeded`). Any other error
is not a decision: it reaches the client as `Internal` without its text,
which stays the error's cause for logs and traces, nothing is recorded, and
the command may be sent again. So an outage a handler runs into (which
belongs in a `Load`, below) is never stored as a rejection. Failures urdr
hits itself (the database) reach the client as `Internal` too. Returning no
events is a valid no-op that still succeeds.

**A decision that needs something from outside the stream** (a coupon
from a table, a limit from another service, a row of a projection's table,
another stream's `StateAt`) loads it with a `Load`, which runs once per run
of the command, before the handler, and the handler takes what it loaded
as its last argument:

```go
// Load loads a handler's input, once per run of the command, before it is
// decided. It reads only: a write that must happen belongs in a reactor.
type Load[C proto.Message, I any] func(ctx context.Context, cmd C) (I, error)

// DecideWith is a handler that also takes what its Load loaded.
type DecideWith[S State[S, E], E, C proto.Message, I any] func(state S, ctx context.Context, cmd C, in I) ([]E, error)
```

```go
type Coupon struct{ PercentOff int32 }

func loadCoupon(coupons *sql.DB) urdr.Load[*cartv1.ApplyCouponRequest, Coupon] {
	return func(ctx context.Context, cmd *cartv1.ApplyCouponRequest) (Coupon, error) {
		var c Coupon
		err := coupons.QueryRowContext(ctx, `SELECT percent_off FROM coupons WHERE code = $1`, cmd.GetCode()).Scan(&c.PercentOff)
		if errors.Is(err, sql.ErrNoRows) {
			return c, connect.NewError(connect.CodeNotFound, "no such coupon")
		}
		return c, err
	}
}

func (c Cart) ApplyCoupon(ctx context.Context, cmd *cartv1.ApplyCouponRequest, coupon Coupon) ([]*cartv1.CartEvent, error) {
	// decide from c, cmd and coupon; coupon is the same on every re-decision
}
```

The handler may run more than once (§3), on the same input; the `Load`
does not, and it is skipped when a repeated command replays its outcome.
Its errors: a `*connect.Error` keeps its code and, when it is a decision
(`NotFound` here), is recorded under the command id like a rejection; any
other error is `Unavailable`, with the error kept as its cause and not sent,
and is not recorded, since an input that could not be loaded is an outage,
not a decision, and the client may send the command again. Dependencies
(the coupons' `*sql.DB`, an HTTP client) reach a `Load`, like a handler
or a reaction, as a closure's variables: urdr has no container for them.

## 3. Wiring a command RPC

A command is bound once: its stream, how to get the stream id from the
command message, and its handler. `urdr.Respond` makes it an RPC by building
the RPC's response from what the command did. Every type parameter is
inferred, and the binding fixes the request and response types, so an RPC
method cannot pass the wrong handler, the wrong id field or the wrong
response. Messages are named by their pointer type (`*cartv1.AddItemRequest`)
everywhere, as Connect v2's generated interfaces take them.

```go
type cartServer struct {
	addItem    urdr.Handler[*cartv1.AddItemRequest, *cartv1.AddItemResponse]
	removeItem urdr.Handler[*cartv1.RemoveItemRequest, *cartv1.RemoveItemResponse]
	totals     *urdr.Background
	db         *sql.DB
}

func newCartServer(carts *urdr.Stream[Cart, *cartv1.CartEvent], totals *urdr.Background, db *sql.DB) *cartServer {
	return &cartServer{
		addItem: urdr.Respond(
			urdr.NewCommand(carts, (*cartv1.AddItemRequest).GetCartId, Cart.AddItem,
				urdr.WithCommandID((*cartv1.AddItemRequest).GetCommandId)),
			func(r urdr.Result[Cart]) *cartv1.AddItemResponse {
				return cartv1.AddItemResponse_builder{Version: r.Version, Position: r.Position}.Build()
			}),
		removeItem: urdr.Respond(
			urdr.NewCommand(carts, (*cartv1.RemoveItemRequest).GetCartId, Cart.RemoveItem,
				urdr.WithCommandID((*cartv1.RemoveItemRequest).GetCommandId)),
			func(r urdr.Result[Cart]) *cartv1.RemoveItemResponse {
				return cartv1.RemoveItemResponse_builder{Version: r.Version, Position: r.Position}.Build()
			}),
		totals: totals,
		db:     db,
	}
}

func (s *cartServer) AddItem(ctx context.Context, req *cartv1.AddItemRequest) (*cartv1.AddItemResponse, error) {
	return s.addItem(ctx, req)
}

func (s *cartServer) RemoveItem(ctx context.Context, req *cartv1.RemoveItemRequest) (*cartv1.RemoveItemResponse, error) {
	return s.removeItem(ctx, req)
}
```

The command loads `cart-<id>` (from the events the App keeps in memory
when it has them, `WithStateCache`), runs the handler, appends with
optimistic concurrency (re-deciding on a lost race), runs inline
projections in the same transaction, and the response is built from its
`urdr.Result[S]`:
`Type` and `ID` (the stream, named as in `Envelope`), `Version`, `Position`
and the new `State`.

**A command on two streams**, when one decision needs two streams to
agree (moving stock between two warehouses, a transfer between two
accounts), decides on both states and appends to both in one transaction,
or to neither:

```go
func transfer(s urdr.Both[Account, Account], ctx context.Context, cmd *bankv1.TransferRequest) ([]*bankv1.AccountEvent, []*bankv1.AccountEvent, error) {
	if cmd.GetAmount() > s.A.Balance {
		return nil, nil, connect.Errorf(connect.CodeFailedPrecondition, "insufficient balance")
	}
	return urdr.Events(withdrawn(cmd.GetAmount())), urdr.Events(deposited(cmd.GetAmount())), nil
}

move := urdr.NewCommand2(accounts, (*bankv1.TransferRequest).GetFromId,
	accounts, (*bankv1.TransferRequest).GetToId, transfer)
```

It is an ordinary `*urdr.Command` (its state is `urdr.Both[A, B]`), so
`Respond`, `Send`, `Schedule` and `CommandID` work as for any command; its
`Result` names the first stream, with both streams' ids and versions in
`IDs` and `Versions` (in the command's order). The handler's `Both` also holds the streams'
ids (`AID`, `BID`), so that one stream's events can name the other, also
when `WithNewID` (below) made its id: a checkout placing an order from a
cart records the new order's id in the cart's event.
The two streams may be of different types. For what may lag, a reactor
sending a command to each stream is still the simpler choice.

A handler with an input (`DecideWith`, §2) is bound with
`urdr.NewCommandWith(carts, (*cartv1.ApplyCouponRequest).GetCartId, loadCoupon(db), Cart.ApplyCoupon)`,
and one on two streams with `urdr.NewCommand2With`; they take the same
options, and the plugin writes `New<Service><RPC>CommandWith` for them (below).

**A command that creates a stream** names its id itself when the request
names none: `urdr.WithNewID(newID)` makes the command use `newID()` (such
as `urdr.NewID`, a UUIDv7) for an empty stream id, and `Result.ID` reports
it. With a command id, a request sent again gets the stream it created the
first time; without one, each run creates a stream, so give creates a
command id. The option's type parameter cannot be inferred from `newID`, so
by hand it is `urdr.WithNewID[*cartv1.CreateCartRequest](urdr.NewID)`; the
plugin writes it from the option's `new_id` (below). A request naming an
empty id without the option is `InvalidArgument`.

**Authorization on every attempt.** `Load` does not run on a recorded
outcome, and what `Decide` decides on one is discarded (below). Use an
interceptor or
`urdr.WithAuthorization(func(ctx context.Context, cmd *cartv1.AddItemRequest) *connect.Error { ... })`
for permissions that must be checked on retries too. The check returns nil
to allow the command, or the error to return: its code tells a denial
(`PermissionDenied`) from an outage (`Unavailable`), so a check cannot
leave the difference to urdr. It reads only; a rule depending on the state
being changed still belongs in the decision. For `Execute` it runs
before loading input or replaying an outcome, and its error is not stored
as the command's outcome. `ScheduleAt` checks it before scheduling, and
the scheduled command is checked again when it runs, with the original
actor, so the policy can check whether that actor is still allowed to
act. For `Send` and a scheduled execution it runs once, where `Load`
runs: a denial is recorded like a rejection, so a retried reaction, or
the same id scheduled again, gets the same outcome.

A command without an RPC (one only a reactor sends, §6) needs no
`Respond`; `Command.Execute` runs a command and returns its `Result`. A
message type is bound to one command; binding it again panics.

`Command.ExecuteWith(ctx, cmd, also)` runs it the same way and also runs
`also(ctx, tx, result)` in the transaction that appends its events, after
the inline projections and before the commit, for the caller's own
writes that must commit with the command or not at all (a web
framework's model saved beside it). `also`'s error rolls the transaction
back and is returned as it is, recording no outcome under the command id.
It runs once (with `Result.Position` 0 for a command that decides no
event), and not at all for a rejection or a replayed outcome. Another
command appending to the same streams waits for it; a command that
decides no event holds nothing, so its result may be stale by then. Its
append waits for each statement's answer before the next, as a command
with an inline projection's `OnTx` handler does (§4).

```go
res, err := createOrder.ExecuteWith(ctx, req, func(ctx context.Context, tx *sql.Tx, res urdr.Result[Order]) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO receipts (order_id, position) VALUES ($1, $2)`, res.ID, int64(res.Position))
	return err
})
```

**Command ids**: `urdr.WithCommandID` names the request field holding the
command's id. A request sent again with the same id returns the first result
(or the first rejection, including its structured error details). A command
without the option, or a request with the field empty, is not deduplicated.
Only decisions are recorded: an outage, a lost race or a cancellation (`Internal`, `Unavailable`,
`Aborted`, `Canceled`, `DeadlineExceeded`) is not, so the client can retry
with the same id. Ids an application gives and ids urdr derives for
reactions (§6) are kept apart, so neither can take the other's. Ids are
one namespace for every caller: a request carrying an id another request
already used gets that request's outcome, or `InvalidArgument` when it is
another command or on other streams. Clients therefore make ids that
cannot be guessed, such as UUIDs (`string.uuid` in protovalidate), so that
no one can take a client's id before it is sent.

A command with an id is decided and appended as one without: the append
reserves the id (§13), so that a new id costs the command no round trip
of its own, and a rejection is recorded with one statement. Each app keeps a bounded table of hashes of recently recorded ids.
On a match it reads the outcome before deciding. If the record expired,
the command proceeds. On a miss, the append or rejection still detects a
recorded id and the command reads its outcome then. A repeat therefore
gets the recorded result or rejection
even when deciding on the stream's state now would give another (an
accepted command that would now be rejected returns its acceptance). A
command with a `Load`, or one a reaction sends or a timer runs with a
`WithAuthorization` check (which runs once, as `Load` does), reads the
outcome before it loads or checks instead, so that a repeat does neither.
A command that ends in what is not a decision (its handler's error that
is not a `*connect.Error`, its stream not at the version it expects)
reads the outcome then, and returns it when there is one.

**Expected versions**: `urdr.WithExpectedVersion` names the request field
holding the stream version the client expects, typically the version it
read (`GetCart`'s, §5) or that a command returned. When the stream is at
another version, someone else changed it since the client looked, and the
command is `Aborted` without being decided (its `Load` and authorization
check still run), so an edit form does not overwrite a change its user
has not seen; the client reads the stream again and decides. A version of
0 sets no expectation, so the field is optional. For a command on two
streams it is the first stream's version. `Aborted` is not recorded under
the command id, so the request can be sent again with the version the
client then reads; a request sent again while the first one with its id
runs gets that one's outcome. A command a reaction sends (§6) or a
scheduled one cannot change its message, so for them the stale version is
a decision: `FailedPrecondition`, recorded under the id, and `rejected`
for `Send`.

```go
urdr.NewCommand(carts, (*cartv1.RemoveItemRequest).GetCartId, Cart.RemoveItem,
	urdr.WithCommandID((*cartv1.RemoveItemRequest).GetCommandId),
	urdr.WithExpectedVersion((*cartv1.RemoveItemRequest).GetExpectedVersion))
```

### Validating requests

A request's shape (a required id, a positive quantity) is checked by
protovalidate, from rules in the proto, before the command runs; what
depends on the state (removing an item that is not in the cart) is the
handler's decision. `app.Serve` and `app.Handler` (§10) check every
request against its rules, inside the interceptors (so a rejected request
is still traced); `urdr.WithoutValidation()` turns it off.

```proto
import "buf/validate/validate.proto";

message AddItemRequest {
  string cart_id = 1 [(buf.validate.field).string.min_len = 1];
  int32 quantity = 3 [(buf.validate.field).int32.gt = 0];
}
```

`connectrpc.com/validate` answers a request breaking a rule with
`InvalidArgument` and the violations as error details. `urdr proto`
writes the rules' proto with urdr's own (below). A command a reactor sends or
schedules does not pass through RPC interceptors, so a rule it must keep
belongs in the handler too; a call from another framework's handler is
checked only through `httpjson`'s `Handle` and `HandleQuery` (§10).

### Generating the wiring

`protoc-gen-urdr` writes the lines above from the proto. Mark each command
RPC with the field holding its stream id, and its command id field if it has
one:

```proto
import "urdr/v1/options.proto";

service CartService {
  rpc CreateCart(CreateCartRequest) returns (CreateCartResponse) {
    option (urdr.v1.command) = {stream_id: "cart_id", command_id: "command_id", new_id: true};
  }
  rpc AddItem(AddItemRequest) returns (AddItemResponse) {
    option (urdr.v1.command) = {stream_id: "cart_id", command_id: "command_id"};
  }
  rpc RemoveItem(RemoveItemRequest) returns (RemoveItemResponse) {
    option (urdr.v1.command) = {stream_id: "cart_id", command_id: "command_id", expected_version: "expected_version"};
  }
  rpc GetCart(GetCartRequest) returns (GetCartResponse) {
    option (urdr.v1.query) = {stream_id: "cart_id"}; // from the cart's state
  }
  rpc GetTotals(GetTotalsRequest) returns (GetTotalsResponse) {
    option (urdr.v1.query) = {after: "after"}; // from a background projection, after a command
  }
  rpc ListCarts(ListCartsRequest) returns (ListCartsResponse); // written by hand
}
```

Helper names include the service name, matching the service scope of RPCs in
Proto; different services may use the same RPC name. Use distinct request
and response types for each RPC, such as `UserServiceCreateRequest` and
`OrderServiceCreateRequest`, as Buf STANDARD permits. Generated field
accessors and builder fields follow protoc-gen-go's Opaque naming rules.

It writes `New<Service><RPC>Command(stream, handler, opts...)` and
`New<Service><RPC>CommandWith(stream, load, handler, opts...)` (for a handler with
an input, §2), with `WithCommandID` from the option's `command_id`,
`WithExpectedVersion` from its `expected_version` (a `uint64` field of the
request) and, when the option says `new_id`, `WithNewID(urdr.NewID)`, so a
request naming no stream id creates a stream; `opts` are the command's
other options. It writes `Respond<Service><RPC>(command)`,
answering with the stream's version and the command's position, when the
response has `uint64` fields for them (named `version` and `position`, or
as the option's `version` and `position` say), and with the stream's id
when the response has a `string` field named as the request's stream id
field (`cart_id` here, or as the option's `id` says); and `<Service>Commands`,
whose methods serve the command RPCs, with `Bind<Service>Commands` filling
it from the commands when every one has a `Respond<Service><RPC>`. For every
service, with commands or not, it also writes `Serve<Service>(impl)` in the
service's Connect package (`cartv1connect.ServeCartService`), which
`app.Serve` takes (§10).

For a query RPC (§5), the option names either the request's field naming
the stream whose state answers it (`stream_id`), or the request's
`uint64` field with the position to wait for (`after`). It writes
`New<Service><RPC>Query(stream, read)`, a `urdr.StateQuery` setting the
stream's version in the response's `uint64` field `version` when it has
one (or the field the option's `version` names), or
`New<Service><RPC>Query(projection, query)`, a `urdr.AwaitQuery`; and
`<Service>Queries`, whose methods serve the query RPCs, with
`Bind<Service>Queries` filling it from the queries. The service embeds
both structs and implements only the RPCs left:

```go
type cartServer struct {
	cartv1.CartServiceCommands
	cartv1.CartServiceQueries
	db *sql.DB
}

server := &cartServer{
	CartServiceCommands: cartv1.BindCartServiceCommands(
		cartv1.NewCartServiceCreateCartCommand(carts, Cart.Create),
		cartv1.NewCartServiceAddItemCommand(carts, Cart.AddItem),
		cartv1.NewCartServiceApplyCouponCommandWith(carts, loadCoupon(db), Cart.ApplyCoupon),
		cartv1.NewCartServiceRemoveItemCommand(carts, Cart.RemoveItem),
	),
	CartServiceQueries: cartv1.BindCartServiceQueries(
		cartv1.NewCartServiceGetCartQuery(carts, Cart.Get),
		cartv1.NewCartServiceGetTotalsQuery(totals, getTotals(db)),
	),
	db: db,
}

func (s *cartServer) ListCarts(ctx context.Context, req *cartv1.ListCartsRequest) (*cartv1.ListCartsResponse, error) {
	// urdr.Paginate over cart_lines (§5)
}
```

Each argument is typed by its request, so two cannot be swapped. A command
a reactor also sends (§6) is kept in a variable and passed here too. When
one RPC's response has another shape, fill the struct instead, that RPC's
handler from `urdr.Respond` with a function, as above:

```go
cartv1.CartServiceCommands{
	AddItemHandler:    cartv1.RespondCartServiceAddItem(addItem),
	RemoveItemHandler: urdr.Respond(removeItem, removedResponse),
}
```

The generated response must hold both coordinates: `version` and `position`
must name distinct fields and cannot belong to the same `oneof`. Proto3
`optional` fields are supported. Invalid mappings fail generation instead
of silently overwriting one coordinate with the other.

A command on two streams names the request's field for the second
stream's id in `second_stream_id`; the plugin then writes
`New<Service><RPC>Command(streamA, streamB, handler, opts...)` (and
`CommandWith`), binding it with `NewCommand2` (or `NewCommand2With`) and
the other options as above: `new_id` makes the id of each stream the
request names none for, and `expected_version` and the response's
version and id are the first stream's. A response string field named as
the second stream's request field (`cart_id` below) gets the second
stream's id (`Result.IDs[1]`), so a client learns an id `new_id` made.
The two request fields cannot belong to the same `oneof`.

```proto
rpc Checkout(CheckoutRequest) returns (CheckoutResponse) {
  option (urdr.v1.command) = {stream_id: "order_id", second_stream_id: "cart_id", command_id: "command_id", new_id: true};
}
```

**Generating without the Buf Schema Registry**: the plugins and the `urdr`
command are `tool`s of the application's `go.mod`, so they are the
versions its code runs with, and `urdr proto <dir>` writes the protos the
application imports (`urdr/v1/*.proto` and protovalidate's
`buf/validate/validate.proto`, with its licence) into a directory buf
lists as a module. Neither buf nor the plugins fetch anything then.

```sh
go get -tool google.golang.org/protobuf/cmd/protoc-gen-go connectrpc.com/connect/v2/cmd/protoc-gen-connect-go \
  github.com/mashiro/urdr/cmd/protoc-gen-urdr github.com/mashiro/urdr/cmd/urdr
go tool urdr proto third_party/proto  # again after upgrading urdr; commit what it writes
buf generate
```

```yaml
# buf.yaml
version: v2
modules:
  - path: proto
  - path: third_party/proto # written by urdr proto
    lint:
      ignore: [third_party/proto]
    breaking:
      ignore: [third_party/proto]
lint:
  use: [STANDARD]
breaking:
  use: [FILE]
```

```yaml
# buf.gen.yaml
version: v2
inputs:
  - directory: proto
plugins:
  - local: [go, tool, protoc-gen-go]
    out: .
    opt: [module=example.com/app, default_api_level=API_OPAQUE]
  - local: [go, tool, protoc-gen-connect-go]
    out: .
    opt: [module=example.com/app]
  - local: [go, tool, protoc-gen-urdr]
    out: .
    opt: [module=example.com/app, default_api_level=API_OPAQUE] # it writes Opaque API code, and refuses the open API
```

The application's protos name their `go_package`
(`example.com/app/gen/cart/v1;cartv1`); urdr's name
`github.com/mashiro/urdr/gen/urdr/v1` and protovalidate's
`buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go/buf/validate`,
so buf's managed mode, if the application turns it on, must leave the
`go_package` of `urdr` and `buf/validate` alone (`disable` with their
`path`). `urdr proto` replaces the files it writes and removes other
`.proto` files from `urdr/v1`. Commit the directory: `buf breaking`
against git builds the committed protos, which import it.

## 4. Projections

A projection is created as inline (`urdr.NewInline`, in the command's
transaction) or background (`urdr.NewBackground`); the two are distinct
types. It handles each stream type it reads with a function typed by that
stream's event union, which queues the statements that apply an event on
`*urdr.Writes` (`w.Exec(query, args...)`, in the application's SQL
dialect, with arguments as `database/sql` takes them):

```go
lines := urdr.NewInline(app, "cart_lines")

urdr.On(lines, carts, func(_ context.Context, w *urdr.Writes, e urdr.Envelope[*cartv1.CartEvent]) error {
	switch e.Event.WhichEvent() {
	case cartv1.CartEvent_ItemAdded_case:
		ev := e.Event.GetItemAdded()
		w.Exec(`
			INSERT INTO cart_lines (cart_id, sku, quantity) VALUES ($1, $2, $3)
			ON CONFLICT (cart_id, sku) DO UPDATE SET quantity = cart_lines.quantity + $3`,
			e.ID, ev.GetSku(), ev.GetQuantity())
	case cartv1.CartEvent_ItemRemoved_case:
		w.Exec(`DELETE FROM cart_lines WHERE cart_id = $1 AND sku = $2`, e.ID, e.Event.GetItemRemoved().GetSku())
	case cartv1.CartEvent_Created_case:
	}
	return nil
})
```

The statements run once the handler has returned, in the order queued,
in the transaction that applies the event: a statement that fails fails
the handler, as its error would. Since a queued handler reads nothing,
a command does not wait for its statements one at a time: on PostgreSQL
the command's events and its inline projections' statements are sent
together, one pipeline in one transaction, and answered together, so
storing a command with its inline projections' rows is one round trip
(§13). A background projection whose handlers all queue their
statements has the statements of its whole round (up to 100 events)
sent together with the statement that records its position, and
answered together, also one round trip on PostgreSQL; one with an
`OnTx` handler runs each run's statements once its handlers have
returned, one after another. The envelope a handler gets is complete,
with the event's position and time.

A handler that must read in the transaction, or run its statements
itself, is registered with `urdr.OnTx` (`OnBatchTx`, `OnEventTx`) and
gets the `*sql.Tx` instead:

```go
urdr.OnTx(lines, carts, func(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*cartv1.CartEvent]) error {
	var n int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM cart_lines WHERE cart_id = $1`, e.ID).Scan(&n); err != nil {
		return err
	}
	...
})
```

A command on a stream type that an inline projection has an `OnTx`
handler for, and one run with `ExecuteWith` (§3), sends its statements
one at a time in a transaction, each waiting for the one before: on
PostgreSQL a round trip for each, `BEGIN` and `COMMIT` too. So does a
round of a background projection with an `OnTx` handler of any stream
type. Handlers of both kinds run in the order they were registered, so
an `OnTx` handler reads what the handlers before it queued.

- A handler for one event of the union takes it from the union's getter,
  and the stream's other events pass it by, so it needs no `switch`:

  ```go
  urdr.OnEvent(lines, carts, (*cartv1.CartEvent).GetItemRemoved,
  	func(_ context.Context, w *urdr.Writes, e urdr.Envelope[*cartv1.CartEvent], ev *cartv1.ItemRemoved) error {
  		w.Exec(`DELETE FROM cart_lines WHERE cart_id = $1 AND sku = $2`, e.ID, ev.GetSku())
  		return nil
  	})
  ```

  A projection's handlers for a stream type run in the order they were
  registered. `On` is for a handler that should see every event (and so
  have the `exhaustive` linter check it).
- `urdr.OnBatch` takes the events several at a time: each run of them
  the projection applies at once (a background projection's batch of up
  to 100, a command's events, a rebuild's batch), in order, up to an event
  of another stream type the projection handles. A projection that writes
  them with one statement keeps up with many concurrent commands, where
  one writing a row per event falls behind: the database runs each
  statement of a background projection's round on the projection's one
  connection, one after another, even when they are sent together (and
  on PostgreSQL each is a round trip of its own for a projection with an
  `OnTx` handler).

  ```go
  urdr.OnBatch(totals, carts, func(_ context.Context, w *urdr.Writes, es []urdr.Envelope[*cartv1.CartEvent]) error {
  	// One row per cart, since one statement cannot change a row twice.
  	...
  	w.Exec(`INSERT INTO cart_totals (cart_id, items) VALUES ($1, $2), ($3, $4), ...
  		ON CONFLICT (cart_id) DO UPDATE SET items = cart_totals.items + excluded.items`, args...)
  	return nil
  })
  ```

  A projection's handlers for a stream type are either `OnBatch`'s and
  `OnBatchTx`'s or those of `On`, `OnTx`, `OnEvent` and `OnEventTx`;
  mixing them panics. When the function fails, a
  background projection applies the events before the run, then, if it
  is to stop, the run's events one at a time, so that it stops on the
  event the function fails on (which `SkipFailed` skips); one it retries
  (below) retries the whole run, named by its first event.
- A projection reading several stream types calls `urdr.On` (or
  `OnBatch`) once per stream type; a background one still sees all its
  events in one order (the order in which their transactions began, §7).
  Inline projections are applied one after another, in the order they
  were registered.
- A unique-constraint violation in an inline projection fails the command
  with `AlreadyExists`; that is how a value is kept unique across streams.
  Any other failure of a handler or of its statement fails the command
  with `Internal`, its cause naming the projection and the event.
- A projection creates its tables with `urdr.WithSchema`, which takes the
  SQL and the names of the tables it creates, and says what version of
  the tables the projection writes with `urdr.WithVersion` (0 by default):

  ```go
  lines := urdr.NewInline(app, "cart_lines", urdr.WithSchema(`
  CREATE TABLE cart_lines (
      cart_id text NOT NULL, sku text NOT NULL, quantity integer NOT NULL,
      PRIMARY KEY (cart_id, sku)
  )`, "cart_lines"), urdr.WithVersion(2))
  ```

  `app.Migrate(ctx)` creates urdr's own tables, then builds each
  projection's tables when the projection is new or its version is higher
  than the one the database recorded: it drops the tables named (in the
  reverse of their order, so that a table referring to another is named
  after it), runs the SQL, and applies every event to them, an inline
  projection's in `Migrate` (commands wait, and on PostgreSQL so do
  queries of its tables), a background one's from the first event once
  `Run` runs it (queries see the tables fill up, and `Await` waits for
  them). So the SQL runs on empty ground (`CREATE
  TABLE`, no `IF NOT EXISTS`), and may hold several statements, such as
  indexes. Otherwise `Migrate` leaves the tables as they are. Raise the
  version whenever the SQL or what the handlers write changes; changing
  the SQL without it makes `Migrate` fail, as does a version lower than
  the database's (to go back to earlier code, give it a higher version).
  An inline projection added to an application with events gets them all
  this way too.

  A projection whose tables the developer's own migrations create has no
  `WithSchema`; with `WithReset` (below), `WithVersion` empties its tables
  and applies every event again the same way, so those migrations run
  before `app.Migrate`.

  While a deploy runs an older process beside a newer one, the older
  process leaves a background projection whose tables the newer one
  built to the processes running that version (logging why), refuses to
  rebuild it or retry its skipped events, and leaves operators' requests
  to do so (§9) to those processes; its inline projections keep writing with its code until
  it stops, as any code does during a change of schema. To serve the old
  tables until the new ones have caught up, register the new version
  under another name instead (below).
- `urdr.Envelope[E]`:

  ```go
  type Envelope[E proto.Message] struct {
  	Type       string    // stream type, "cart"
  	ID         string    // stream id, "42"
  	Version    uint64    // the event's version in its stream
  	Position   uint64    // the event's global position
  	RecordedAt time.Time
  	Metadata   Metadata  // where the event came from, below
  	Event      E
  }
  ```

- `urdr.Metadata` is where an event came from, recorded with every event:

  | Field | Meaning |
  | --- | --- |
  | `Command` | The full name of the command message that appended it |
  | `RunID` | The run of that command (a UUIDv7); events appended together share it |
  | `CausedBy` | The position of the event whose reaction sent or scheduled the command; 0 for a request |
  | `CorrelationID` | Shared by a request and everything that follows from it |
  | `Actor` | Who acted, as the application names them |

  The application names the actor, and may give a correlation id, through
  the request's context, usually in an interceptor:

  ```go
  ctx = urdr.WithActor(ctx, "user:"+userID)        // e.g. from the authenticated caller
  ctx = urdr.WithCorrelationID(ctx, req.Header().Get("X-Request-Id")) // optional
  ```

  Without a correlation id, a request's command uses its run id. A command
  a reaction sends or schedules carries on the event's correlation id and
  actor, with `CausedBy` naming the event, so following `CausedBy` back
  leads to the request that started it all. `urdr.ActorFrom(ctx)` reads the
  actor back, e.g. in a handler.

### Operating projections

A background projection stops on an event its handler fails on, until
`Resume`, `SkipFailed` or `Rebuild`. A failure that is the database's for a
while (a lost connection, a deadlock, a serialization failure), or that the
handler returns as `Unavailable` (`connect.NewError(connect.CodeUnavailable,
...)`, for something else it needs being down), is retried with backoff
instead, from 100 ms doubling up to a minute, after the events before it
are applied; it goes on by itself once the cause is gone. The failure is
recorded in the database, as is a reactor's while it retries an event, and
forgotten once the event is passed: `Status` shows it in every process, and
`Resume`, `SkipFailed` or `Rebuild` called in any process resumes the
projection in every process that stopped on it. `SkipFailed` also gives up
on an event the projection keeps retrying.

A projection with `WithSchema` can be rebuilt, which drops and creates its
tables again. One whose tables the developer's migrations create says how
to empty them (on MySQL with `DELETE`, since `TRUNCATE` commits there:
§13):

```go
totals := urdr.NewBackground(app, "cart_totals", urdr.WithReset(func(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, `TRUNCATE cart_totals`)
	return err
}))
```

| Call | What it does |
| --- | --- |
| `Background.Rebuild(ctx)` | Empties the tables and starts over from the first event; `Await` waits for the tables to fill again. `FailedPrecondition` in a process running another version than the database's |
| `Inline.Rebuild(ctx)` | Empties the tables and applies every event again in one step, while commands wait (and on PostgreSQL, queries of its tables; on MySQL the tables are built aside and put in place at once, §13) |
| `Background.Resume(ctx)` | Restarts a projection that stopped on an event, e.g. after fixing what it needed; `FailedPrecondition` when it has not stopped. The requests (§9) list it |
| `Background.SkipFailed(ctx)` | Gives up on the event it fails on, stopped on it or retrying it, records it as skipped, and goes on; `FailedPrecondition` when it does not fail on an event. The requests (§9) list it |
| `Background.Skipped(ctx)`, `Background.Retry(ctx, position)` | Lists skipped events; applies one again later |

To keep serving the old tables while a projection's new version catches
up, register the new version under another name with its own tables, and
switch the queries to it once `app.Status` shows it caught up (§9); then
drop the old one. `AdminService` (§9) exposes these calls over Connect;
there, rebuilding and retrying are requests that a process running the
projection runs (§9).

**A projection into something else** than the store's database (another
database, a search index, a cache) is a reactor (§6) writing to it with an
idempotent write (an upsert keyed by stream and version), since the
transaction a projection gets is the store's; from another process, it is
a subscriber (§7) keeping its checkpoint in that other store. Neither has
`Await`; a query that must see such a projection's state reads what it
recorded.

## 5. Queries

Queries are Connect handlers. urdr makes the usual ones from a function,
and `protoc-gen-urdr` writes their wiring (below).

**From a stream's state**: a query about one stream (a cart's page) needs
no projection. `urdr.StateQuery` answers from the stream's state, read
from its events (or its snapshot) as a command reads it, so it includes
every command that returned; the answer is a method of the state type
taking the request, as a command's handler is:

```go
func (c Cart) Get(_ context.Context, req *cartv1.GetCartRequest) (*cartv1.GetCartResponse, error) {
	return cartv1.GetCartResponse_builder{Lines: c.Lines}.Build(), nil
}

getCart := urdr.StateQuery(carts, (*cartv1.GetCartRequest).GetCartId, Cart.Get,
	urdr.WithResponseVersion((*cartv1.GetCartResponse).SetVersion)) // optional: the version read
```

A request naming no stream is `InvalidArgument`, and a stream with no
events (or deleted) `NotFound`, without calling the method; the method
returns an error of its own for what the state says (`NotFound` for a
closed cart, `PermissionDenied` for another user's); answering no response is `Internal`.

**From a projection's tables**: a query reads the developer's tables
through `app.DB()`. An inline projection's table is current as soon as the
command returns. To read a background projection after the client's own
command, the client passes the command's position (from its response) in
a field of the query's request, and `urdr.AwaitQuery` waits until the
projection has applied that event before running the query (`0` waits for
nothing):

```go
getTotals := urdr.AwaitQuery(totals, (*cartv1.GetTotalsRequest).GetAfter,
	func(ctx context.Context, req *cartv1.GetTotalsRequest) (*cartv1.GetTotalsResponse, error) {
		row := db.QueryRowContext(ctx, `SELECT items FROM cart_totals WHERE cart_id = $1`, req.GetCartId())
		// ...
	})
```

It is `totals.Await(ctx, req.GetAfter())` before the query, which a
handler written by hand calls itself. `Await` exists only on
`*urdr.Background`, so waiting on an inline projection does not compile;
it honours the context's deadline, and a position with no event is
`InvalidArgument`. For both kinds of query, an error that is not a
`*connect.Error` is `Internal`, as for a command.

`Await` looks at the projection's position in the database, then waits
and looks again when a notice says a projection advanced. When the
process that waits also runs the projection, and a round of it there
reads the event meanwhile, `Await` waits for that round to end instead.
A round that recorded its events has passed them, and `Await` returns
without another look; after a round that failed, or that another
process got ahead of, it looks at the database again. A projection
another process advances is found by the looks, as before.

**Lists, a page at a time**: `urdr.Paginate` reads one page of a list
ordered by a key that tells its items apart (keyset pagination), from the
request's page token and page size (`page_token`, `page_size` and
`next_page_token`, as Google's AIP-158 names them). The function given
reads up to `limit` items after a key (nil for the first page); the next
page's token holds the last item's key, encoded as JSON:

```go
page, err := urdr.Paginate(ctx, req.GetPageToken(), req.GetPageSize(),
	func(ctx context.Context, after *string, limit int) ([]*cartv1.CartSummary, error) {
		var from string
		if after != nil {
			from = *after
		}
		rows, err := db.QueryContext(ctx, `
			SELECT cart_id, count(*), sum(quantity) FROM cart_lines WHERE cart_id > $1
			GROUP BY cart_id ORDER BY cart_id LIMIT $2`, from, limit)
		// ... scan the rows
	},
	(*cartv1.CartSummary).GetCartId)
// page.Items, and page.Next for next_page_token ("" after the last page)
```

For an order by several columns (newest first, then by id), the key is a
struct of them, with exported fields; a key type that JSON would not carry
whole (an unexported or omitted field, two fields of one JSON name, a
pointer, a map, a type encoding itself that does not decode itself)
panics, and a key holding a string that is not valid UTF-8 is `Internal`. A page
size of 0 is the default, 50, and a size above 1000 is 1000
(`urdr.WithPageSize(size, most)` sets both); a negative size, or a token
that is not a key of the key's type, is `InvalidArgument`. Items added
or removed between pages do not shift the pages after them.

**Reading a stream itself**, for an audit view, support or debugging,
needs no projection:

```go
page, err := carts.History(ctx, "42", 0, 50)  // events after version 0, at most 50 (0 or less: all), upcast
older, err := carts.HistoryBefore(ctx, "42", 0, 50) // newest first, database-limited
state, version, err := carts.StateAt(ctx, "42", 7) // the state at version 7 (0: now); NotFound past the end
```

Both return a `HistoryPage`: its `Events` are `Envelope`s, with their
metadata and upcast event; `More` says whether the stream had events past
the page, and `Next` is the version to pass to the same method for the
next page (the last event's version, or the version given when the page is
empty). urdr reads one event past the limit to tell `More`.

`History` reads in ascending version order; its `Next` also finds the
events appended since, after a page with `More` false. `HistoryBefore`
reads in descending version order, strictly before its cursor (`0` starts
at the newest event); concurrent appends do not shift its pages. Read
older pages until `More` is false: an empty stream's `Next` is `0`, which
starts at the newest event again. Its limit
must be positive and its cursor must fit in a signed 64-bit integer,
otherwise it returns `InvalidArgument`. The adapters apply the limit in
SQL instead of loading the whole stream.

**Deleting a stream** for good (to drop what is no longer needed, or to
forget a person): first have a command append the event that makes the
projections remove the stream's rows, then

```go
err := carts.Delete(ctx, "42")
```

deletes its events and snapshots, and the steps reactions recorded for
its events (§6). Commands on it are refused from then on
(`FailedPrecondition`), so the id is not reused. `Delete` refuses, deleting
nothing, until every background projection and reactor has passed the
stream's last event; subscribers are not waited for. To archive a stream
instead, read its `History` into cold storage, then delete it.

Commands take no lock that `Delete` waits for. On PostgreSQL `Delete`
records the stream deleted first, so that every command that appends
from then on is refused, then waits for the transactions of the
database that were running, and then deletes the events. When one of
those commands appended to the stream, a projection or reactor may not
have passed its event: `Delete` is then `FailedPrecondition` with the
stream already refusing commands and its events kept, and called again
once they have passed it, deletes them. A `Delete` that fails or stops
in the middle leaves the same (OPERATIONS.md §1). The other adapters
hold appends back while they delete.

## 6. Reacting to events

A reactor runs in the background like a background projection, but for
side effects and commands rather than tables: calling an external service,
writing to another database, sending a command to another stream. It
handles each event at least
once: a failing reaction is retried (from 100 ms, doubling up to a minute),
and the reactor moves past an event only after its reaction succeeds, so a
reaction must tolerate a repeat. What a reaction needs (a mail client, a
`*sql.DB`) it takes from the variables its closure captures.

```go
fulfilment := urdr.NewReactor(app, "fulfilment")

urdr.React(fulfilment, orders, func(ctx context.Context, r urdr.Reaction[*orderv1.OrderEvent]) error {
	switch r.Event.WhichEvent() {
	case orderv1.OrderEvent_Placed_case:
		// A side effect, as a step: retried until it succeeds, and not
		// done again once it has, whatever fails after it.
		if err := urdr.Step(ctx, r, "confirmation-mail", func(ctx context.Context) error {
			return mailer.SendConfirmation(ctx, r.ID, r.IdempotencyKey("confirmation-mail"))
		}); err != nil {
			return err
		}
		// A process manager: a command on another stream...
		_, rejected, err := s.reserveStock.Send(ctx, r, stockv1.ReserveRequest_builder{OrderId: r.ID}.Build())
		if err != nil {
			return err // an outage: retried
		}
		if rejected != nil {
			// a decision, e.g. out of stock: compensate rather than retry
			_, _, err := s.cancelOrder.Send(ctx, r, orderv1.CancelOrderRequest_builder{OrderId: r.ID}.Build())
			return err
		}
		// ...and one after a timer, named after the order...
		return s.cancelUnpaid.Schedule(ctx, r, "unpaid/"+r.ID, r.RecordedAt.Add(30*time.Minute),
			orderv1.CancelUnpaidRequest_builder{OrderId: r.ID}.Build())
	case orderv1.OrderEvent_Paid_case:
		// ...which paying cancels.
		return s.cancelUnpaid.Cancel(ctx, r, "unpaid/"+r.ID)
	case orderv1.OrderEvent_Cancelled_case:
	}
	return nil
})
```

- `urdr.ReactTo(fulfilment, orders, (*orderv1.OrderEvent).GetPlaced, fn)`
  reacts to one event of the union, as `OnEvent` does for projections (§4);
  `fn` gets the reaction and the event (`*orderv1.Placed`). A reactor's
  handlers for a stream type run in the order they were registered, so the
  commands they send keep their order across retries.
- **A side effect outside the database** can happen again for the same
  event: after a retry, or a process stopping before the reaction's
  progress is stored. `r.IdempotencyKey("confirmation-mail")` gives the
  effect a key to pass to a service that drops repeats (an
  `Idempotency-Key` header): the same whenever the event is handled, and
  different for another event or another effect name. It is derived from
  the event's run, stream and version, not its position, which a restored
  database gives to new events. [OPERATIONS.md](OPERATIONS.md) §3 lists
  when an effect can repeat.
- **A step** records that a side effect is done, with what it returned,
  so that the reaction goes on after it when it runs again for the
  event. A reaction is retried whole: without steps, the mail sent
  before the payment failed is sent again, and the receipt of a payment
  made before the mail failed is gone. `urdr.Step(ctx, r, name, fn)`
  runs `fn` the first time the reaction calls the step for its event
  and, when `fn` returns no error, records the step in the database at
  once, in a write of its own, not with the reaction's progress.
  `urdr.StepResult` does the same for an `fn` that returns a message,
  which it records in binary protobuf and returns:

  ```go
  urdr.ReactTo(fulfilment, orders, (*orderv1.OrderEvent).GetPlaced,
  	func(ctx context.Context, r urdr.Reaction[*orderv1.OrderEvent], placed *orderv1.Placed) error {
  		// Charged once: when the reaction runs again, it gets the
  		// receipt recorded.
  		receipt, err := urdr.StepResult(ctx, r, "charge", func(ctx context.Context) (*paymentv1.Receipt, error) {
  			return payments.Charge(ctx, r.IdempotencyKey("charge"), placed.GetTotal())
  		})
  		if err != nil {
  			return err
  		}
  		if err := urdr.Step(ctx, r, "confirmation-mail", func(ctx context.Context) error {
  			return mailer.SendConfirmation(ctx, r.ID, r.IdempotencyKey("confirmation-mail"))
  		}); err != nil {
  			return err // retried: the charge is not made again
  		}
  		// Commands are sent after the steps, with their results.
  		_, _, err = s.recordPayment.Send(ctx, r, orderv1.RecordPaymentRequest_builder{
  			OrderId: r.ID, ReceiptId: receipt.GetId(),
  		}.Build())
  		return err
  	})
  ```

  - When the reaction runs again for the event (a retry after a later
    step or command failed, a process that stopped before the reactor's
    position was recorded, a `Retry` of a skipped event, another process
    taking the reactor over), a step that is recorded does not call
    `fn`: `Step` returns nil, and `StepResult` the result recorded. An
    error from `fn` is returned as it is and nothing is recorded, so the
    reaction fails, or skips the event, as it does without steps, and
    the step runs again on the next try.
  - A step is recorded under the reactor's name, the event's position
    and the step's name, which is not empty and has at most 500
    characters (`InvalidArgument`, before `fn` runs). The reactor's
    name is the same whatever its partitions, so changing
    `WithPartitions` keeps the steps. A name called again in one
    reaction is the same step: once a call's `fn` has succeeded,
    another call returns what it did without running `fn`, so a loop
    names its steps (`"ship/"+id`). A call made while `fn` runs in
    another goroutine waits for it (or for its own context to end), and
    runs `fn` itself when that call failed (its `fn`, or the step's
    write). A step called with its own name inside its `fn`, which
    would wait for itself, is `FailedPrecondition`.
    Steps are not numbered as commands are: a reaction may call them in
    another order on another try, or at the same time from goroutines
    it waits for.
  - Commands stay outside the steps: `Send`, `Schedule` and `Cancel`
    fail when they are called with the context `fn` is passed
    (`FailedPrecondition`, which fails the reaction, to be retried like
    any other error, until the code is fixed or the event skipped). Their
    ids count the commands the reaction issues, and a step that is not
    run again would issue none. A command uses a step's result after
    the step, as above.
  - **A step is still done at least once.** A process that stops after
    `fn`'s effect and before the step is recorded does it again, and so
    does a reaction whose write of the step failed; two processes that
    react to the event at once (OPERATIONS.md §3) may both run `fn`,
    and both go on with the step that was recorded first. The write is
    made even when the reaction's context has ended, as the process
    stops. `r.IdempotencyKey` is still what makes the effect itself
    safe to repeat; a step spares the calls, and keeps a result the
    service would not return again.
  - Once a reaction that called a step has succeeded, the event's
    steps are deleted in the transaction that records the reactor's
    position past it; a reaction with steps is therefore recorded right
    away, as one that changes a timer is, rather than with those begun
    within 100 ms. A reaction that calls no step deletes none: when the
    version of the application that succeeds on the event no longer
    calls the steps an earlier try recorded, they stay, harmless, until
    the stream is deleted or the rows by hand (OPERATIONS.md §3). The
    steps of an event the reactor gave up on (`urdr.Skip`, `SkipFailed`,
    `WithGiveUpAfter`) stay recorded (`urdr_steps`), so that `Retry`
    goes on after them, and are deleted when the retry succeeds.
    Deleting a stream (`Delete`, §5) deletes the steps of its events.
  - A result is recorded with its message's full name. A step recorded
    with another message, or by `Step` with none, or whose result
    cannot be decoded, fails the reaction without running `fn`: the
    type changed between two versions of the application while the
    event was retried or skipped. The effect is done, so it is not
    silently done again; a version that reads the recorded type lets
    the reaction go on, and a step under a new name does the effect
    again.
  - A reaction that calls no step costs no statement more. The first
    step a reaction calls reads the event's steps, in one statement;
    each step that runs is one write; and forgetting them is one
    statement in the transaction of the position. The read and the
    writes each take a connection of the pool for their statement.
- `Send` and `Schedule` take the reaction as their `urdr.Cause`: the
  commands get ids derived from the event (reactor, position, and their
  order in the reaction), so a retried reaction does not run them twice.
  Issue them in the same order on every try. `Cancel` takes it too, to
  store the cancellation with the reaction.
- `Send` returns a rejection as a value (`rejected`, with `err` nil): it is
  the command's decision, which retrying would not change, so the reaction
  decides what it means. Returning it as an error would retry the event
  forever and hold up the reactor's later events. An error from the
  command's handler that is not a `*connect.Error` is not a decision: it
  comes back as `err` (`Internal`), so the reaction is retried until the
  handler is fixed or the event is skipped (`SkipFailed`), and a timer's
  command is put off as for an outage.
- `Schedule` sets one of the reactor's timers, named by the application's
  id (`"unpaid/"+r.ID`), to send the command at a time; `Run` sends it
  when it is due. A decision (accepted or rejected) clears it; an outage,
  a lost race or a command not bound in this process puts it off, from a
  second doubling up to an hour, without holding up the commands due after
  it. The handler decides at that time whether the command still applies
  (an order paid meanwhile rejects the cancellation).
- **A timer is set, moved and canceled by its id.** It belongs to the
  reactor (whatever its partitions) and the command's message type: the
  same id is another timer for another reactor or command. `Schedule`
  under an id whose command has not been sent replaces it (a new time, a
  new message), and `Cancel(ctx, r, id)` cancels it; canceling a timer
  that is not set does nothing. Both are stored with the reactor's
  progress once the reaction ends (not when it fails), and within one
  reaction the last change to a timer wins. The command a timer sends
  carries an id derived from the event that set it, not the timer's id, so
  a later event can set a timer again after it sent its command or was
  canceled. Each change is recorded with its event's place in the order
  reactors read events (its position; on PostgreSQL, its transaction id
  and then its position): a change from an event read before the one of
  the timer's last change, or
  from that event again (a retried skipped event, a reactor going back
  over events after its partitions change), is ignored, so reacting again
  does not bring back a canceled timer or undo a later one. The reaction
  is not told: of two events that change one timer, the one at the later
  position wins, whichever the reactor reacts to last (events of streams
  in different partitions, or on PostgreSQL appended at the same time).
  A command that
  started to be sent when its timer is replaced or canceled still
  finishes, and what it did is not undone, but it is not tried again if it
  fails; finishing does not touch the timer's new command. The last change
  to each timer stays recorded (`urdr_timers`, a row per timer name).
- **A request schedules a command too**, with an id of its own instead of
  a reaction's `Cause` (a namespace apart from reactors' timers): `cancelUnpaid.ScheduleAt(ctx, "cancel-"+orderID, due, req)`
  stores the timer at once (not in a reaction's transaction), and
  `cancelUnpaid.Unschedule(ctx, "cancel-"+orderID)` cancels it while it has
  not run. The id is a command id (`WithCommandID`'s namespace): the same id
  scheduled again keeps the first schedule, and the command runs under it,
  so an id whose command already ran replays its outcome instead of running
  again. A run that started before `Unschedule` still finishes, and a
  failing one is not tried again; when the id is scheduled again meanwhile,
  the old run ending, failing or not, leaves the new schedule as it is.
  The events carry ctx's actor and correlation id, with no
  `CausedBy`. A recurring job is a command that schedules its next run.
- `urdr.Skip(err)` gives up on an event for that handler: the reactor
  records it in `urdr_skipped`, runs the event's other handlers, and moves
  on. `Err()` returns the error being retried. `Skipped(ctx)` lists what
  the reactor gave up on, and `Retry(ctx, position)` reacts to one again
  once the cause is fixed (commands it sent before keep their ids, and
  the steps it recorded are not done again).
- `SkipFailed(ctx, position)` is the operator's way to give up on an event
  a reaction keeps failing on (one the handler did not `Skip`): it records
  it as skipped, as `urdr.Skip` does, and the partition goes on after it at
  once, in every process. What the failed reaction scheduled is not
  stored; the commands it sent stay sent, and its steps recorded. With
  position 0 it skips the
  event the reactor fails on when one partition does. AdminService's
  `SkipFailedEvent` does it for a partition by its name (§9).
- `urdr.NewReactor(app, "mail", urdr.WithGiveUpAfter(time.Hour))` gives
  up by itself on an event its reactions have failed on for an hour, as
  `SkipFailed` does, at the first failure after the hour (counted from
  when the database recorded the partition first failing on it, by the
  database's clock, so a restart does not start over). The request is recorded as done by the
  actor `urdr`. Choose the time above the outages the reactions should
  outlast: an event given up on is reacted to again only by `Retry`.
  Without it, a reactor retries until the reaction succeeds or an
  operator skips the event.
- `fulfilment.Pause(ctx)` makes the reactor begin no more reactions, in
  every process running it, until `fulfilment.Resume(ctx)`: for while
  what its reactions call is down and retrying only adds to it, or while
  a handler is being fixed. The pause is recorded in the database under
  the reactor's name, for all its partitions, so it holds across restarts
  and deploys, and any process that registers the reactor can call
  either, whether its `Run` runs the reactor or not (AdminService's
  `PauseReactor` and `ResumeReactor`, the console and `urdr pause` do it
  too, §9). A reaction in progress finishes and is recorded as usual. A
  partition that has read a batch of events (up to 100) records its
  position after the reactions begun within 100 ms, or after the one in
  progress when that takes longer, and what stops the rest of the batch
  depends on the adapter (§13):
  - `store/postgres` and `store/sqlite` learn of the pause in the
    statement that records the position: no further reaction begins
    once the partition has next recorded it.
  - On the default adapter (`store/sql`, so MySQL) that statement does
    not tell. No further reaction begins once the partition has
    recorded its position after its process heard of the pause: at once
    when that process paused it, and otherwise from the notice or from
    the adapter's look at the database every 100 ms. A process that
    hears of it later than its batch takes goes on to the batch's end.

  A round that begins after the pause reads nothing on any adapter. The
  events are stored meanwhile as ever and wait for the reactor: it falls
  behind with no error (`Err()` is nil, and nothing is retried or
  logged), and when resumed goes on from where it was, as soon as its
  processes learn of it: at once from a notice, and otherwise when the
  adapter next looks at the database (§13). `Status` shows it `Paused`
  (§9). Pausing forgets the failures recorded for the reactor, and none
  is recorded while it is paused: a reaction in progress that fails
  after the pause is not recorded, and is tried again only after the
  resume. The partition learns of the pause as it goes to record that
  failure, and then logs nothing and reports no error. There is one
  case in which it does not go to record it: a partition records its
  failure on the same event at most once a minute, so one that was
  already retrying the event, and recorded that less than a minute
  before, takes the attempt that was in progress when the reactor was
  paused for one more that failed. It logs it once (`a reaction failed;
  retrying`), `Err()` keeps the error, and it waits as before a retry
  (a `urdr.backoff` span) until its process learns of the pause, which
  is at once when the notice has already come; its next round then
  finds the pause, and `Err()` is nil. Nothing is recorded for it in
  the database, and no reaction begins. The event the reactor was
  failing on is tried again after the resume, and `WithGiveUpAfter`
  counts from the first failure after it. `Pause` on a paused reactor
  and `Resume` on one that is not are `FailedPrecondition`; both are
  recorded among the requests (§9) as done at once, by ctx's actor. A
  pause stops reactions from beginning, and nothing else:
  - The commands the reactor's timers have already scheduled run when
    they are due: `Run` sends them, not a reaction.
    `urdr unschedule` (AdminService's `CancelScheduledCommand`) cancels
    one.
  - `Retry` of a skipped event still reacts: it is an operator's own
    request.
  - A stream cannot be deleted (`Delete`, §5) until the reactor has
    passed its events, which a paused one does not.
- `urdr.NewReactor(app, "mail", urdr.WithNewEventsOnly())` starts a new
  reactor at the events stored from then on, instead of from the first
  event: for a reactor added to an application with a history that its
  side effects should not go through (a mail for every order ever
  placed). A reactor is new when nothing is recorded under its name: no
  position of it or of a partition, and no partition names. Each
  partition is then recorded at the last event that could be read at
  that moment; an event whose transaction had not committed by then, or
  that was still held back from readers, is reacted to. The moment is
  `app.Migrate`'s, which records where each registered reactor that is
  new starts once urdr's tables are there (and leaves any other as it
  is): an application that migrates before it serves or runs (§10)
  reacts to every event stored after `Migrate` returned, whenever its
  `Run` starts the reactor. In a process that runs without migrating,
  the moment is when `Run` first runs the reactor, and an event stored
  before that, by this process too, is not reacted to. For a reactor
  that has run before the option does nothing,
  whatever its partitions are now: it goes on from where it was, and
  removing the option later changes nothing either. Where a new reactor
  starts is decided once, by the first process to migrate with it or to
  run it: while processes with and without the option start side by
  side (a rolling deploy), the first one decides. To have a reactor that
  has already run start over, give it a new name.
- A reaction holds a database connection while it runs, and the commands
  it sends and the steps it records take another: size the pool for it
  (§10). Nothing is written in that connection until the reaction ends,
  and a step's write is a statement by itself, so a slow external call
  holds no lock and does not hold back other followers' events.
- `urdr.NewReactor(app, "mail", urdr.WithPartitions(8))` runs a reactor in
  partitions by stream: a stream's events stay in order, partitions react
  at the same time, and a failing reaction holds up only its partition.
  Each partition records its position as `mail#<i>/8` and takes the
  connections of a reactor; a `#` is therefore not allowed in the name
  of a projection, a reactor or a relay, and registering one panics.
  Changing the count goes on from the earliest position of the old
  partitions, so some events are reacted to again. The new partitions
  are recorded there by the first `Run` that runs the reactor with the
  new count, not by `app.Migrate`: it leaves a reactor that something
  is recorded for as it is, so a deploy's migration that runs while the
  old processes still react moves nothing, and forgets no failure of
  theirs. `urdr_reactors` records the names in use, so going back to an
  earlier count goes on from where the reactor is, not from where that
  count was left. While processes with the old and the new count run
  side by side (a rolling deploy), both react, each from where it was:
  what the old ones react to after the first process with the new count
  ran the reactor, the new ones react to again.

## 7. Other services following the events

`urdr.NewEventService` serves `urdr.v1.EventService`, a Connect streaming RPC
sending the events of the stream types it exposes, in the order background
projections see them. A subscriber keeps the position of the last event it
handled and subscribes after it to resume; each event's union (or its
translation, below) arrives as a `google.protobuf.Any`.

That order is the order in which the events' transactions began, so
positions are not increasing in it: with concurrent commands, position 7
can arrive before 6. Resume from the last position delivered, and do not
drop an event for having a lower position than the one before.

```go
app.Serve(ctx, ":8080", /* ... */, urdr.ServeEvents(carts)) // §10
```

```go
stream, err := client.Subscribe(ctx, urdrv1.SubscribeRequest_builder{After: last}.Build())
for {
	msg, err := stream.Receive()
	if err != nil { /* io.EOF, or a failure: subscribe again after last */ }
	e := msg.GetEvent()
	var event cartv1.CartEvent
	if err := e.GetEvent().UnmarshalTo(&event); err != nil { /* ... */ }
	// handle, then remember e.GetPosition()
}
```

A subscription can ask for only some stream types (`stream_types`, e.g.
`"cart"`) or some events (`events`, as `"<stream type>.<case>"` after
upcasting, or of the translation, e.g. `"cart.item_added"`). After passing a hundred events in a
row that it leaves out, it sends a `checkpoint` (a position, with no event)
to resume after, so a subscriber of rare events does not pass over the same
ones again. Each event carries its metadata (§4), less what a translation
leaves out (below). A subscriber can resume
after an event whose stream was deleted since.

From Go, the `subscriber` package does the bookkeeping: it loads and saves
the position, resubscribes after a failure, and retries a failing handler
(each event is handled at least once):

```go
err := subscriber.Run(ctx, client, checkpoint, subscriber.Of(func(ctx context.Context, e *urdrv1.Event, event *cartv1.CartEvent) error {
	// handle, tolerating a repeat
	return nil
}), subscriber.Events("cart.item_added"))
```

`subscriber.Of` decodes each event of its stream type's union and passes
the others by; a handler of several stream types takes the
`*urdrv1.Event` itself and decodes it with `subscriber.Decode`.

`checkpoint` is the subscriber's own `subscriber.Checkpoint` (`Load` and
`Save` a position), e.g. a row in its database. `Run` returns when ctx ends,
or when the server refuses the subscription as invalid, as it does when
the position is unknown (on PostgreSQL, no event has it; on SQLite, it is
past the last one handed out), after a restore from an earlier backup
([OPERATIONS.md](OPERATIONS.md) §4). `subscriber.IdempotencyKey(e,
"effect")` gives a handler's side effect the key the application's own
reactions get for the event (§6).

**Exposing a translation** keeps the stream type's own union inside the
application: `urdr.Expose` sends each event translated into another union,
the events other services may rely on, so a case added, split or upcast in
the domain's union reaches them only as the translation decides.

```proto
// What other services get of a cart.
message PublicCartEvent {
  oneof event {
    LineAdded line_added = 1;
    LineRemoved line_removed = 2;
  }
}
message LineAdded   { string sku = 1; int32 quantity = 2; }
message LineRemoved { string sku = 1; }
```

```go
func publicCart(e urdr.Envelope[*cartv1.CartEvent]) (*cartv1.PublicCartEvent, bool) {
	switch e.Event.WhichEvent() {
	case cartv1.CartEvent_ItemAdded_case:
		ev := e.Event.GetItemAdded()
		return cartv1.PublicCartEvent_builder{
			LineAdded: cartv1.LineAdded_builder{Sku: ev.GetSku(), Quantity: ev.GetQuantity()}.Build(),
		}.Build(), true
	case cartv1.CartEvent_ItemRemoved_case:
		return cartv1.PublicCartEvent_builder{
			LineRemoved: cartv1.LineRemoved_builder{Sku: e.Event.GetItemRemoved().GetSku()}.Build(),
		}.Build(), true
	case cartv1.CartEvent_Created_case: // not for other services
	}
	return nil, false
}

app.Serve(ctx, ":8080", /* ... */, urdr.ServeEvents(urdr.Expose(carts, publicCart)))
```

Subscribers then get a `PublicCartEvent` (`subscriber.Of(func(ctx
context.Context, e *urdrv1.Event, event *cartv1.PublicCartEvent) error
{...})`) and ask for its cases (`"cart.line_added"`); the stream type's own
cases are not theirs to name. The translation takes the event after
upcasting, with its envelope, and returns `false` to leave an event out:
the event is not sent and counts towards a checkpoint, and a stream's
versions have gaps where events are left out. Each event sent keeps its
stream, version, position, run, correlation id and the position that
caused it; its metadata leaves out the command and the actor, which name
the domain's messages and people, and the translation puts in its union
what of the envelope's `Metadata` it means to share.

The translation runs for each of the stream type's events a subscription
reads, in every subscription and again after a resubscription, and
nothing it returns is stored, so it gives the same message for the same
envelope and reads nothing else. A nil message, or one with no case set,
returned with `true` ends the subscription with `Internal`. A translation
that needs more than the event (a total from the stream's state) is a
reactor's work: it sends a command to a stream type of its own, which is
exposed instead. Several stream types can be translated into one union,
and `subscriber.Of` for it then gets the events of each.

A stream type is exposed once per `EventService`, as it is or translated;
naming it twice panics, so a server sends one contract per stream type.

`urdr.Authorized` lets only some subscribers have a stream type's events,
as it is or translated:

```go
urdr.ServeEvents(urdr.Authorized(urdr.Expose(carts, publicCart), func(ctx context.Context) *connect.Error {
	if !isService(urdr.ActorFrom(ctx)) {
		return connect.NewError(connect.CodePermissionDenied, "for the shop's services")
	}
	return nil
}))
```

The check runs once, when a subscription starts, with its request's
context (the actor the authentication middleware set). A subscription
naming a stream type it is not let in to, or one of its events, ends with
the check's error; one naming no stream type gets those it is let in to,
and ends with the first error, in the stream types' order, when that is
none. Only `PermissionDenied` and `Unauthenticated` leave a stream type
out: any other error (an outage) ends the subscription, so that a
subscriber does not pass over the events for good. Wrapping in
`Authorized` again adds a check, which runs first.

### Publishing to a broker

Subscribing is the default way out, and needs nothing but the
application. For the services that read from a message broker instead, a
**relay** publishes the events there: `urdr.NewRelay` takes a
`publish.Publisher`, the contract of package `publish`, whose
implementations are the packages under it, `publish/kafka` (franz-go) and
`publish/redis` (Redis Streams).

```go
client, err := kgo.NewClient(kgo.SeedBrokers("localhost:9092"))
relay := urdr.NewRelay(app, "kafka", kafka.New(client, "cart-events"))
urdr.Publish(relay, urdr.Expose(carts, publicCart)) // or carts, as it is
```

`urdr.Publish` names what the relay publishes as `ServeEvents` names what
is served: stream types as they are or translated (`Expose`), each once
per relay; `Authorized`'s check is for subscribers and does not apply. A
relay publishes to one destination (a topic, a Redis stream); for
several, register a relay for each, with its own stream types.

Each event becomes one `publish.Message`:

| Field | Contents |
| --- | --- |
| `Key` | The event's stream, `<stream type>-<stream id>` (`cart-42`), which a broker keeps in one partition |
| `ID` | The event's position in decimal: the same each time the event is published |
| `Value` | The serialized `urdr.v1.Event` that `Subscribe` sends: stream, version, position, metadata, and the union or its translation in an `Any` |
| `Headers` | `urdr-stream-type`, `urdr-event` (the union's case, `item_added`), and `traceparent` when the command was traced |

A relay runs as a reactor does (§6), in `Run`: under a lease, from the
position it recorded in the database, a batch of events for each call of
`Publish`, recording the position once the Publisher has the batch. It
takes a reactor's options: `WithPartitions(n)` publishes in n partitions
at once, each the events of its own streams, `WithGiveUpAfter` gives
up on an event that could not be published for that long, and
`WithNewEventsOnly` has a new relay publish only the events stored from
then on. `Status`, the console and the `urdr` command list it among the
reactors, and `relay.Err`, `SkipFailed`, `Skipped`, `Retry`, `Pause` and
`Resume` are a reactor's; `Only` and `Except` take it. A paused relay
publishes nothing until it is resumed, in any process, and the events
wait in the database. A batch being published is finished: the call of
`Publish` in progress and, when a call with the whole batch has failed,
the calls that publish its messages again one at a time, up to the
first that fails. The events the broker took are recorded.

What a consumer can rely on:

- **At least once.** When `Publish` fails, or the process stops before
  the position is recorded, the same events are published again with the
  same `ID`s. Kafka records carry the id in the `urdr-id` header and
  Redis entries in the `urdr-id` field.
- **A stream's events in order.** The messages of one key are published
  in the order of their versions, and repeated in that order: a consumer
  may see versions 1 2 3 2 3, never 3 before 2 for the first time. So a
  consumer that keeps, for each key, the last version it handled, and
  passes by a version not above it, handles each event once; one that
  remembers `ID`s does too. Positions do not increase in the order
  events are published (as for subscribers, above), so do not compare
  them. The events of different streams keep no order.
- **A failing batch does not lose its place.** After a failed call the
  relay publishes the batch's messages again one at a time, so the event
  it reports failing on (`Status`) is the one the broker refuses, such as a
  message over the broker's size limit: `SkipFailed` passes it, and
  `Retry` publishes it later, after later events of its stream (a
  consumer that goes by versions passes it by, so retry only what
  consumers can take out of order).

A broker being down only makes the relay fall behind (`Status` shows its
lag and the error); commands and everything else go on. A call of
`Publish` that has not returned after 30 seconds fails, and is retried.
Nothing a broker does changes what is stored.

`kafka.New(client, topic)` produces with a franz-go client the
application makes, and waits for the brokers' acknowledgement of each
batch. Keep the client's idempotent producer (its default), which keeps
a partition's records in order when a request is sent again, and its
partitioner by key. `urdrredis.New(client, stream)` (package
`publish/redis`, imported under another name beside go-redis) adds each
batch with `XADD` in one `MULTI`; Redis gives the entries their ids, and
`WithMaxLen(n)` trims the stream to about its last n entries. A Redis
stream is one log, in order for a consumer reading it alone.

Another broker is a type with one method:

```go
type Publisher interface {
	Publish(ctx context.Context, messages []publish.Message) error
}
```

It returns nil once the broker has every message, keeps the messages of
one key in order, and is called again with the same messages after an
error; the relay calls it from one goroutine for each partition.

Package `publish/publishtest` tests one: `publishtest.TestPublisher(t,
makeBroker)` publishes to the `Broker` that makeBroker returns (the
`Publisher`, and `Read`, which returns the first n messages a consumer of
the topic gets) and checks that each key's messages stay in order,
that goroutines can publish keys of their own at once, that messages
published again keep their ids, and that `Publish` ends with its context.
`publish/kafka`'s and `publish/redis`'s tests run it.

## 8. Changing events and snapshots

**Changing an event's shape** beyond what proto allows (splitting a field,
changing its meaning): add the new shape as a new case of the union, keep
the old case, and register an upcaster. Every read — the state,
projections, reactors, subscriptions — gets the new case; what is stored
stays as written.

```go
carts.Upcast(func(e *cartv1.CartEvent) *cartv1.CartEvent {
	if old := e.GetItemAdded(); old != nil {
		return cartv1.CartEvent_builder{ItemAddedV2: /* from old */}.Build()
	}
	return e
})
```

The old case still has to be listed in a `switch` (the `exhaustive` linter),
with an empty body.

**Snapshots**, for long streams: the state is stored every n versions, and
loading reads only the events after the latest snapshot. The state is
stored as JSON (its exported fields) unless `SnapshotWith` sets another
encoding. Change the state version when the state type, its encoding or an
upcaster changes, and older snapshots are ignored.

```go
carts.SnapshotEvery(100, "cart-v1")
carts.SnapshotWith(marshalCart, unmarshalCart) // optional: func(Cart) ([]byte, error), func([]byte) (Cart, error)
```

Snapshots hold the state as it is, so an application keeping data in the
state that it may have to delete decides whether that stream is
snapshotted.

## 9. Telemetry

urdr reports through the OpenTelemetry API, to the global providers unless
an extension gives others. Setting the SDK up is the `otel`
extension's (`github.com/mashiro/urdr/otel`), so an application not using
it does not depend on the SDK. A file that also imports OpenTelemetry's
`otel` imports urdr's as `urdrotel`:

```go
app := urdr.New(store, urdr.WithExtensions(otel.New(otel.WithServiceName("cart"))))
```

When `app.Serve` starts (or `app.StartExtensions`, §10), the extension:

- sets up traces, metrics and logs as the standard `OTEL_*` environment
  variables say: over OTLP to `OTEL_EXPORTER_OTLP_ENDPOINT` (a collector,
  or otelop while developing) by default; `OTEL_TRACES_EXPORTER`,
  `OTEL_METRICS_EXPORTER` and `OTEL_LOGS_EXPORTER` choose another exporter
  or `none`, and `OTEL_SDK_DISABLED=true` sets up nothing;
- makes the tracer and meter providers the global ones, with the W3C trace
  context and baggage as the propagator, so other instrumentation (such as
  `otelpgx` on the pgx pool, as the example does) reports with them;
- sends what is logged through `slog`, in the trace it belongs to, while
  still writing it where it went before (standard error by default).

It traces and measures each RPC (`otelconnect`) outside the application's
interceptors, and when `Serve` returns it flushes what is buffered.

| `otel` option | Does |
| --- | --- |
| `WithServiceName(name)` | Names the service; `OTEL_SERVICE_NAME` and `OTEL_RESOURCE_ATTRIBUTES` override it |
| `WithTracerProvider(tp)`, `WithMeterProvider(mp)`, `WithLoggerProvider(lp)` | Sends that signal to the provider instead of setting it up |
| `WithoutSDKSetup()` | Sets nothing up, for an application setting the SDK up itself; urdr and the RPCs use the global providers |
| `WithRPCOptions(otelconnect options...)` | Traces the RPCs with more `otelconnect` options (`otelconnect.WithTrustRemote()`, say) |
| `WithoutRPCs()` | Stops tracing and measuring each RPC |

Spans:

| Span | Where it sits | Attributes |
| --- | --- | --- |
| `urdr.command <message>` | inside the request (or reaction) that ran it | `urdr.command`, `urdr.stream`, `urdr.outcome` (`accepted`, `rejected`, `denied` for a denial by `WithAuthorization`, `replayed` for a command returning the outcome recorded for its id, `stale` for one refused because its stream was not at the version it expects, or the failure's code), `urdr.version`, `urdr.position`, `urdr.attempts`, `urdr.cached` (decided on the events the App keeps in memory, `WithStateCache`) |
| `urdr.react <reactor>` | one per event of the stream types a reactor has a handler for, a child of the command that appended it, linked to the round that ran it (`urdr.advance`) or to the `urdr.retry` that ran it again | `urdr.reactor`, `urdr.partition` (of a reactor in partitions), `urdr.stream`, `urdr.event`, `urdr.position` |
| `urdr.step <reactor>` | one per call of a reaction's step (`urdr.Step`, `urdr.StepResult`), inside its `urdr.react`, in the span the handler called it in; the statements that read the event's steps and that record the step are its children, and what `fn` does is inside it. The step's name, which can hold an id (`"ship/"+id`), is an attribute, not part of the span's name | `urdr.reactor`, `urdr.step` (the step's name), `urdr.outcome` (`ran` when it called `fn`, whose error fails the span, or `replayed` when it returned what was recorded without calling it) |
| `urdr.scheduled <message>` | a child of the reaction that scheduled it, linked to the `urdr.schedule` that ran it | `urdr.command` |
| `urdr.project <projection>` | one per event of the stream types a background projection has a handler for (per run of events for `OnBatch`), a child of the command that appended it (the run's first, linked to the others' commands), linked to the round that applied it (`urdr.advance`) or to the `urdr.retry` that applied it again | `urdr.projection`, `urdr.stream`, `urdr.event`, `urdr.event` and `urdr.position` (of the run's first event), `urdr.events` (a run's events, when more than one) |
| `urdr.deliver <stream type>` | one per event `EventService` sends, a child of the subscription's request, linked to the command that appended the event | `urdr.stream`, `urdr.event`, `urdr.position` |
| `urdr.publish <relay>` | one per call of a relay's Publisher, a child of the relay's round (`urdr.advance`) | `urdr.reactor`, `urdr.partition`, `urdr.messages` |

`urdr.event` is the event union's case the event was stored as (e.g.
`item_added`), and `urdr.partition` the partition's number, from 0.

What urdr does with no request around it has spans of its own, so that
its statements show too: these spans are the parents of the statements
the work runs, and a database instrumented as "Statements" below says
reports a statement only under a span. Each is a trace of its own unless
the table says otherwise, whatever span `Run` was called in: `Run` takes
that span out of the context of everything it does, since it lasts as
long as the process.

| Span | What it spans, and where it sits | Attributes |
| --- | --- | --- |
| `urdr.advance <name>` | one round of a background projection, a reactor partition or a relay partition that has events to read, under the name it records its position by (`ledger`, `mailer#0/4`): the lock or lease, the read, the handlers, the statements they queued, recording the position, the commit. Linked to the commands that appended the events it read (up to 32). The `urdr.project` and `urdr.react` spans of its events stay the children of their commands and link to it; `urdr.publish` is its child, and so is an event's span whose command stored no trace context. A projection whose handlers all queue their statements runs them after its `urdr.project` spans have ended, so one that fails fails `urdr.advance`, with an error naming the projection and the event | `urdr.projection`, or `urdr.reactor` and `urdr.partition`; `urdr.events` (read), `urdr.position` (of the last one read), `urdr.held` (when committed events are held back), `urdr.statements` (a projection's round: the statements its handlers queued, which the adapter runs after them, on PostgreSQL sent together with the position; 0 for a projection with an `OnTx` handler, whose statements run as its handlers return); the event `urdr.notified`, with `urdr.notices` and `urdr.waited` |
| `urdr.sequence` | one round of the default adapter's sequencer (`store/sql`, `store/mysql`): the sequencing connection's guard, numbering the committed events, the commit. A child of the command when the process does not listen and sequences its own events as it commits | `urdr.events` (numbered) |
| `urdr.sequence.bound`, `urdr.sequence.release` | the default adapter moving up the bound of the sequencer's low watermark (the round that then moves the watermark is its child), and giving the sequencing connection back to the pool with its limit (a child of `urdr.sequence` in a process that does not listen) | |
| `urdr.notify` | one call of the adapter's Signal publishing notices to the other processes (`store/postgres`'s `pg_notify`, `coord/redis`'s `PUBLISH`), at most one every 5 ms, linked to the spans whose changes it announces (up to 32). The process's own `Listen` calls are told without one | `urdr.notices` |
| `urdr.lease.acquire`, `urdr.lease.release` | waiting for one of the `coord.Leases` given to an adapter, and releasing it: children of the round they are for, or of the `urdr.retry` or `urdr.skip` that waits for a reaction in progress | `urdr.lease`; `urdr.lease.held` (on `urdr.lease.acquire`: whether the lease was taken) |
| `urdr.await <projection>` | `AwaitQuery` and `Background.Await` waiting for a projection: the looks at its position and the waits between them. A child of the request | `urdr.projection`, `urdr.position`, `urdr.polls` (looks at the database), `urdr.local` (when a round of the projection in this process told that it passed the event); the event `urdr.notified`, with `urdr.notices` |
| `urdr.schedule` | running the scheduled commands a look found due: running each, then clearing it or putting it off. Each command's `urdr.scheduled` stays in the trace that scheduled it and links to it | `urdr.due` (commands) |
| `urdr.request <kind> <name>` | running a request an operator made (a rebuild, a retry): the work, extending the claim meanwhile, recording how it ended. A request left to the processes that run the projection's version ends with the event `urdr.request.left`, before this process waits | `urdr.request` (its id), `urdr.request.kind`, `urdr.request.name`, `urdr.position` |
| `urdr.migrate` | `App.Migrate`, in the span it was called in; the builds of new projections' tables, and a `urdr.seed` for each reactor, which places one that is new, are its children | |
| `urdr.rebuild <projection>` | `Rebuild`, or `Migrate` building the tables: emptying them and, for an inline projection, applying every event. A child of what asked for it (a request, `urdr.migrate`) | `urdr.projection` |
| `urdr.delete <stream type>` | `Stream.Delete`, in the span it was called in | `urdr.stream` |
| `urdr.delete.wait` | `store/postgres`'s `Delete` waiting, once it recorded the stream deleted, for the transactions of the database that were running then: its looks at them. A child of `urdr.delete` | `urdr.polls` (looks at the database) |
| `urdr.append` | `store/postgres` appending a command's events with its inline projections' statements (§13). A child of the command | `urdr.statements` (the inline projections' statements sent after `urdr_append`), `urdr.pipelined` (whether they went with it in one pipeline, rather than one at a time in a transaction) |
| `urdr.positions` | `store/postgres` reserving a block of positions for the events its process appends, one statement every so many events (up to 1024). A child of the `urdr.append` that needed them | `urdr.positions` (how many) |
| `urdr.retry <name>`, `urdr.skip <name>`, `urdr.resume <name>`, `urdr.pause <reactor>` | `Retry`, `SkipFailed`, `Resume` (a projection's, or a paused reactor's or relay's) and `Pause`, in the span they were called in; a reactor giving up on an event after `WithGiveUpAfter` is a `urdr.skip` that is a trace of its own | `urdr.projection` or `urdr.reactor`; `urdr.position` (not `urdr.resume` or `urdr.pause`); `urdr.partition` on the `urdr.skip` of a reactor with partitions, once the failing one is found |
| `urdr.report <name>` | recording that a projection or reactor partition fails on an event | `urdr.projection`, or `urdr.reactor` and `urdr.partition`; `urdr.position`, `urdr.stopped` |
| `urdr.backoff <name>` | a projection or reactor partition waiting before it tries an event again, with its looks at whether the event was skipped meanwhile | `urdr.projection`, or `urdr.reactor` and `urdr.partition`; `urdr.position`, `urdr.backoff` (seconds) |
| `urdr.stopped <projection>` | a stopped projection looking whether it was resumed, at each notice of it and every minute | `urdr.projection`, `urdr.position` |
| `urdr.seed <reactor>`, `urdr.register`, `urdr.purge` | what `Run` does as it starts and then every so often: deciding where a reactor that is new starts and moving one onto its partitions' names (once; `Migrate` does the first too, under `urdr.migrate`, and leaves a reactor that is not new as it is), recording what the application registered (every ten minutes), purging expired command ids and old requests (every hour, or as often as the command ids' retention, down to a minute) | `urdr.reactor` |
| `urdr.observe` | the gauges reading the status from the database, each time the metrics are collected | |

A notice arriving has no span: it would be a trace of one span for each
notice. It is an event, `urdr.notified`, of the work it woke: of the
`urdr.advance` of the round that a wait for events ended with, and of a
`urdr.await` that was waiting. The event names the notice in
`urdr.notices`: `events`, `advanced`, or `listening` when one of
`Listen`'s looks at the database found that something changed. When
several notices came while the work waited, the event is the first of
them, the one that woke it. A `urdr.await` has the event at the time the
notice reached the process. A round's span starts after the notice
came, and an event before its span's start is one some backends do not
show, so `urdr.advance` has the event at its start, with the time from
the notice reaching the process to that start in the event's
`urdr.waited` (seconds). Either way the time from the `urdr.notify`
that published the notice to the work it woke shows on that work. A
round or a wait that no notice woke has no such event: a round that
runs at once because the one before had more to read or failed,
whatever notice came meanwhile, and a round or a look that checks again
by the clock.

A span fails (its status is an error, with the error recorded) when the
work does. Work that looks for something to do and finds nothing leaves
no span, however often it looks: a follower is woken by every commit and
usually has nothing to read. An application with nothing to do has only
the spans of what goes by the clock: `urdr.register` every ten minutes,
`urdr.purge` every hour (or as often as the command ids' retention),
`urdr.stopped` every minute for each projection that is stopped, and
`urdr.observe` each time the metrics are collected. What decides is a
check that is not traced, and the span starts after it:

- a round of a projection or reactor begins with one statement that asks
  whether an event is after its position, and of a reactor whether it is
  paused; `urdr.advance` starts once there is one and the reactor is not
  paused, before the lock. A paused reactor waits to be resumed, and
  asks again when a notice of a resume or a pause comes. On
  `store/sqlite` a reactor's round has
  no such statement: the read itself tells, and the span, started after
  the read, begins when the read began but is not the parent of its two
  statements. A round that another process got ahead of reads nothing
  and has `urdr.events` 0;
- the sequencer looks for unnumbered events every 50 ms and
  `urdr.sequence` runs when there are some, or when a transaction that
  appended committed; a process that is not the sequencer tries to take
  its lease every second, untraced;
- `Listen`'s looks at the database (`store/postgres`'s snapshot every
  second, the default adapter's poll every 100 ms, `store/sqlite`'s
  `PRAGMA data_version` every 200 ms) are not traced, and what they
  find has no span either: PostgreSQL's snapshot changes with any
  transaction on the server, another database's too, so a span for it
  would be one a second in an application with nothing to do. A look
  that found a change tells the process `listening`, which shows only
  as the `urdr.notified` event of a round it woke that had events to
  read, or of a `urdr.await` it woke;
- `urdr.schedule` and `urdr.request` start once the statement that claims
  due commands, or a request, returned one: they begin when it began, and
  it is not under them.

Also untraced, since they repeat for as long as something is held and
say nothing new: `coord/redis` keeping its leases alive and its
subscription, and the default adapter's keep-alive of the sequencer's
connection. `GET /readyz` and `App.Check` and `App.Status` start no span
of their own; nor do `EventService`'s reads, which run in the
subscription's request.

### Statements

The spans above are in the context of every statement the work runs, so
instrumenting the database's driver puts the statements under them (and
under `urdr.command`, `urdr.project` and the rest, as before). urdr does
not instrument the driver itself. The checks that find nothing to do run
with no span around them, not the one `Run` was called in either, so the
instrumentation has to leave out a statement that has none: one that
makes a span for every statement turns each check (the default adapter's
poll every 100 ms and its sequencer's look every 50 ms, a follower
asking whether an event is ahead, `store/sqlite`'s `PRAGMA data_version`
every 200 ms) into a trace of one span, many a second in an application
with nothing to do. `otelpgx` leaves such statements out by itself;
`otelsql` does not, and needs a filter:

- `store/postgres`, and the default adapter on a pgx pool: give the pool
  a tracer, as the example does with `otelpgx`
  (`cfg.ConnConfig.Tracer = otelpgx.NewTracer()`). It reports a statement
  only when its context holds a recording span, so nothing more is
  needed.
- `store/mysql`: wrap the connector, e.g. with `github.com/XSAM/otelsql`
  (`mysql.New(otelsql.OpenDB(connector, underSpans))`, the connector
  from `mysql.Connector(dsn)`). `otelsql` starts a span for every
  statement, with or without a parent, unless its `SpanFilter` says not
  to:

  ```go
  // underSpans makes otelsql report a statement only under a recording
  // span, as otelpgx does.
  var underSpans = otelsql.WithSpanOptions(otelsql.SpanOptions{
      SpanFilter: func(ctx context.Context, _ otelsql.Method, _ string, _ []driver.NamedValue) bool {
          return trace.SpanFromContext(ctx).IsRecording()
      },
  })
  ```

- `store/sqlite` opens its database itself:
  `sqlite.Open(path, sqlite.WithDriver(wrap))` opens it with the driver
  `wrap` returns for SQLite's, e.g.
  `func(d driver.Driver) driver.Driver { return otelsql.WrapDriver(d, underSpans) }`,
  with the same filter. The statements the store prepares once and keeps
  are reported by a wrapper that reports prepared statements' executions.
- `coord/redis`, `publish/redis` and `publish/kafka` are called inside
  `urdr.notify`, `urdr.lease.acquire`, `urdr.lease.release` and
  `urdr.publish`: hooks on the client given to them (go-redis's
  `redisotel`, franz-go's `kotel`) report their commands there.

The adapter's spans go where the App's do: `urdr.New` hands the adapter
the tracer provider an extension set (`store.Database`'s `Trace`), and
an adapter that was not told, as one used without an App
(`admin.Standalone`), uses the global provider. With no SDK set up the
spans are the API's no-ops.

So a request, its command, the background projections and reactions of
its events, the commands they send and the ones they schedule form one
trace, however long the timers wait. urdr stores each command's W3C trace context with its events, and each
reaction's with what it schedules, to carry the trace across.

Metrics: `urdr.commands` (by `urdr.command` and `urdr.outcome`),
`urdr.command.duration` (seconds, in buckets from 0.5 ms to 10 s), `urdr.events.applied` (by projection or
reactor, of the events of the stream types it has a handler for; it
passes the others with no span) and `urdr.reactions.failed` (by reactor); a
reactor in partitions is named by `urdr.reactor` and `urdr.partition` in
its spans and in every metric. Once `Run` has started,
each background projection and reactor (by `urdr.projection` or
`urdr.reactor`) also reports `urdr.lag.events` (events not passed yet),
`urdr.lag` (seconds since the oldest of them was stored), `urdr.stopped`
(1 when stopped, or retrying, in this process, so that each failure is
reported by the process it happens in; `Progress.Stopped`, and `stopped`
in the admin API, tells them apart) and `urdr.skipped`; each reactor
also reports `urdr.paused` (1 while it is paused, in every process: it
is the database's); and
`urdr.scheduled.overdue` counts scheduled commands due and not yet run.
They are read from the database when collected. urdr logs through `slog`;
bridging `slog` to OpenTelemetry (as `otel` does) puts the logs in the
traces they belong to: what it logs of a scheduled command's outcome is in
the `urdr.scheduled` span's. Instrumenting the database's driver is the
application's choice ("Statements" above); the example does it.

### Status and health

```go
status, err := app.Status(ctx) // per background projection and reactor: Position, Behind, Lag, Skipped, Err, Failing, Since, Stopped, Paused; and Overdue
err = app.Check(ctx)           // the database is unreachable, or a projection stopped here
```

`app.Serve` and `app.Handler` answer `GET /readyz` with `Check`: `200
ready`, or `503 not ready` without the reason, which the public should
not read (`Status`, the logs and the metrics tell it). It answers before
`urdr.Middleware`, so a probe needs no credentials, and so before an
application's rate limit too: it runs `Check` at most once a second and
answers the requests meanwhile with the last result, so that anyone's
requests cost the database little. An application that keeps the probe
private serves `GET /readyz` itself with `urdr.HTTP` (e.g. a handler
calling `Check` behind its middleware), and the probe's port apart
otherwise.

`Status` reads everything from the database, so every process reports
the same. `Check` and the `urdr.stopped` metric are the process's own: a
projection stopped in one process fails only that process's check, and
is reported once. A restarted process stops on the same event again, so
`Check` is for readiness, not liveness: a liveness probe on it would
restart the process over and over. A paused reactor (`Reactor.Pause`,
§6) fails no check: an operator paused it, and its processes are
healthy. `Status` shows each of its partitions `Paused`, with how far
behind it is, and the `urdr.paused` metric is there to alert on one left
paused.

`urdr.AdminServer(addr, ...)` serves `urdr.v1.AdminService` over Connect
for operators, on an address of its own apart from the application's
services: what the application registered (`GetApplication`: its stream
types with their event unions' descriptors and whether `AdminStreams`
names them (`readable`), projections and reactors with the stream types
whose events they handle, and the commands with
their stream types and request messages' descriptors), the status, how
many events were stored lately (`GetActivity`: the latest position and
the events of the last hour, or the `window` asked for from a minute up
to a week, by stream type, case and bucket of a sixtieth of the window,
or the `bucket` asked for, at least a minute and a thousandth of the
window and at most the window; it counts only the latest 100,000
events, and says so with `partial`),
rebuilding, resuming and skipping projections, pausing and resuming
reactors, listing and retrying
skipped events, and reading the events of the stream types
`urdr.AdminStreams(carts)` names (none without it): the streams of a type
that have events (`ListStreams`, those whose ids begin with `id_prefix`,
in the byte order of the ids from after `after_id`, each with its last
event's version and when that was stored; finding a stream by what
its events say is a projection's job), a page of a stream's
(`ReadStream`, between versions `after` and `before`, the newest first
with `newest`) or one event by its position (`GetEvent`), or watching them
as they are appended (`WatchEvents`, a server stream of the events of the
stream types asked for among the `latest` latest of all, then of each new
one, in the order a projection reads them, with a checkpoint to pick up
after when it begins, after 100 events in a row it leaves out and every 30
seconds without events, so that a proxy keeps the stream open; an event
that does not decode comes without JSON). Each event comes with its union,
upcast, in proto3 JSON (`AdminEvent.json`, e.g.
`{"itemAdded": {"sku": "a", "quantity": 1}}`), so that a client needs no
copy of the protos. `GetStreamState` folds the events of a stream, of a
type `AdminStreams` names, up to a version (the latest with 0) as
`Stream.StateAt` does and returns the state with the version it is at
and the state before that version's event (`previous_json`, the initial
state for version 1), so that a client shows what each event changed.
Both are in JSON, as `SnapshotWith` encodes them when that is JSON for
both, and as `encoding/json` writes them otherwise (their exported
fields, so a proto message in them shows as `{}`); a stream without
events or a version past its last is NotFound. `ListScheduledCommands`
lists the scheduled commands (those of a `command`, or those a
`reactor`'s timers scheduled), the next to run first (`next_at`, which
is when a failed one is tried again), each with its message in JSON when
`AdminStreams` names every stream type the command acts on and, for a
timer's, the `reactor` and the `timer_id` `Schedule` was given, and
`CancelScheduledCommand`
cancels one by its key: `app/` and the id `ScheduleAt` was given, as
`Command.Unschedule` does with that id, or a timer's `reaction/` command
id, which cancels the timer as `Command.Cancel` does except that it
records no change to it; a process sending it at that moment still
finishes. What it
reports and does goes through the database, so it acts on every process
running the application; `GetApplication` alone reports the serving
process's own registrations, which differ from other processes' during a
rolling deploy. `SkipFailedEvent` gives up on the event a background
projection, or a reactor partition (named as `GetStatus` names it), fails
on, whether it stopped on it or retries it; it takes the position
`GetStatus` reported it failing on, so that an event it fails on since is
not skipped unseen. `PauseReactor` and `ResumeReactor` pause and resume
a reactor or relay by its name, not a partition's, as `Reactor.Pause`
and `Reactor.Resume` do (§6): NotFound for a name that is not a
reactor's, FailedPrecondition when it already is paused, or is not.
`GetStatus` reports each of a paused reactor's partitions `paused`.

`RebuildProjection` and `RetrySkippedEvent` need the application's code
(its `WithSchema` or `WithReset`, its handlers), so they record a request and return its
id rather than wait: a process whose `Run` runs the background projection
or reactor (any process running `Run`, for an inline projection) claims
it, runs it with `Rebuild` or `Retry`, extending its claim while it runs,
and records how it ended. `GetRequest` and `ListRequests` report it
(`open` lists only those pending or running), `CancelRequest` cancels one
no process runs yet, and one no process claimed within a day, or whose
processes stopped three times running it, expires; the actor
`urdr.WithActor` names in the admin server's interceptors is recorded with
it. A request whose process stops is claimed again once its claim runs
out, a minute later; a retry whose event is no longer skipped then
succeeds. A process runs one request at a time, so a request waits behind
a long rebuild there, and logs through `slog` when it begins and ends one.
Resuming and skipping are done at once, by the caller, and recorded as
requests that succeeded (`RESUME` and `SKIP_FAILED`, at the event the
projection or reactor partition failed on, by the actor `urdr.ActorFrom(ctx)` names),
whether through AdminService or `Background.Resume`, `Background.SkipFailed`
and `Reactor.SkipFailed`, and
so are pausing and resuming a reactor (`PAUSE` and `RESUME`, of the
reactor's name with no position, through AdminService or `Reactor.Pause`
and `Reactor.Resume`) and
canceling a scheduled command through AdminService (`UNSCHEDULE`,
named by its key; `Command.Unschedule` is the application's own and is not
recorded), so that the requests show who did what (but for resuming a stop
the database failed to record, which `Background.Resume` does in its own
process alone). Finished requests are kept for 30 days.

```go
app.Serve(ctx, ":8080",
	cartv1connect.ServeCartService(server),
	urdr.AdminServer("127.0.0.1:9090",
		urdr.AdminStreams(carts),
		urdr.Interceptors(operatorsOnly), // the admin server's own; Serve's do not apply here
	),
)
```

AdminService is served nowhere else, so a mistake in the application's
interceptors cannot expose it. Listen on a loopback or internal address,
never behind the public load balancer. The admin server answers requests
for IP addresses and `localhost` (as `kubectl port-forward` sends), and
for the names `urdr.AllowHosts("admin.internal")` adds; it refuses other
host names, so that a page rebinding its name to the admin address (DNS
rebinding) cannot call it. An interceptor that checks who calls is
optional, and recommended unless only trusted processes share the host (or
pod): any process there, or a request the application itself is tricked
into sending, reaches a loopback address. `app.AdminHandler(options...)`
is the admin server's handler, for tests or an `http.Server` of your own.
`Serve` ends the `WatchEvents` streams when it stops; an `http.Server`'s
`Shutdown` waits for them, so give the handler `urdr.EndStreams(ctx)`
with a context that ends when the server stops (below).

`admin.Console("/")` serves a web console on the admin server, beside the
AdminService it calls: an overview of what needs an operator, the events
stored lately (polled every 30 seconds while it shows) and the status
(polled every ten seconds while the tab is visible), a map of which
commands append to each stream type and which projections and reactors
read it (`/map`), each projection and reactor, the skipped events, the streams
of a type, a stream's events (and, on the admin server, what an event
changed in the stream's state, field by field, and the state after it),
the events as they are appended (`/live`), the scheduled
commands and the requests, with rebuilding (after typing the projection's
name), resuming, skipping, retrying, canceling and unscheduling, and
pausing and resuming a reactor on its page, which shows when it is
paused. Ctrl+K
(⌘K) finds a page, projection, reactor, stream type or event by its
position; the console follows the system's light or dark setting unless
the operator picks one, which the browser keeps. Its pages
are paths under its prefix (`/projections/cart_totals`): a path that is
not one of its files is answered with index.html, and the console
shows the page there or says there is none, while a missing file under
`_app/`, where its scripts and styles are, or a path more than 16
directories deep is not found. Its files load by URLs relative to the
page, so it works under any prefix and behind a proxy that strips one,
but not behind one that decodes `%2F` in a projection's or reactor's
name. It loads nothing from elsewhere and calls only its own origin (a
strict Content-Security-Policy). `admin.ConsoleHandler("/admin/")` is its
handler at another prefix, for a router of your own; it panics on a
prefix that is not a clean path ending in `/`. It finds AdminService at
the root of its origin. When the admin server's interceptors want a
token, the operator enters it in the console, which keeps it for the tab
and sends it as `Authorization: Bearer`.

```go
urdr.AdminServer("127.0.0.1:9090", urdr.AdminStreams(carts), admin.Console("/"))
```

`admin.Authenticate(auth)` makes the admin server serve only the users
the `admin.Auth` authenticates, the console's files too, as
`admin.WithAuth` does for the console served from the database alone
(below): `admin.BasicAuth(operators, viewers)`,
`admin.OIDCAuth(ctx, admin.OIDC{...})`, or `admin.AuthFunc(fn)` for an
application that signs its users in itself, whose `fn` returns the
`admin.User` (`Name`, `Operator`) a request comes from or answers the
request itself (sending the browser to sign in) and returns false; a user
with no name is refused with Unauthenticated. The user is who acts
(`urdr.ActorFrom`) in the admin server's interceptors and in the requests
it records, and one who is not an operator is refused rebuilding,
resuming, skipping, pausing, retrying and canceling with PermissionDenied. It is
an `urdr.AdminOption`, so that the application's own server does not
take it, made of `urdr.Middleware`, which wraps everything a server
serves in HTTP middleware; on the admin server, after its host check.

```go
auth, err := admin.OIDCAuth(ctx, admin.OIDC{
	Issuer: "https://login.example.com", ClientID: "urdr-admin", ClientSecret: secret,
	RedirectURL: "https://urdr-admin.example.com/oidc/callback",
	Operators:   []string{"roles=urdr-operator"},
	Viewers:     []string{"roles=urdr-viewer"},
})
urdr.AdminServer(":9090", urdr.AdminStreams(carts), admin.Console("/"), admin.Authenticate(auth),
	urdr.AllowHosts("urdr-admin.example.com"))
```

The `urdr` command (`go install github.com/mashiro/urdr/cmd/urdr@latest`)
calls it from a terminal, at `--addr` (or `$URDR_ADDR`; `localhost:9090`
by default), sending the headers `--header` (`-H`) names (e.g. the
credentials the admin server's interceptor checks), and gives up after
`--timeout` (a minute; `--timeout 0` for a long rebuild; `watch` runs
until interrupted). `rebuild` and `retry` wait until the
request finished, or with `--no-wait` print its id; `pause <reactor>`
pauses a reactor and `resume <name>` resumes it, as it restarts a
stopped projection of that name (the two share their names);
`status` shows a paused reactor's state as `paused`; `requests` lists the
requests, `scheduled` the scheduled commands and `unschedule <key>`
cancels one. `streams` lists the streams of a type, those whose ids begin
with `--prefix`. `watch` shows the events among the `--latest` latest and then
each one appended, tab-separated, until interrupted, or fails when the
server ends the watch (as it does when it stops). `state` shows a
stream's state, at `--version` or the latest (with `--json`, also the
state before that version's event). `read` and `event` show
the events as the service decoded them:

```sh
urdr status                          # every background projection and reactor
urdr resume cart_totals              # also rebuild, skip, skipped, retry
urdr pause fulfilment                # no reaction begins until: urdr resume fulfilment
urdr streams --prefix 4 cart         # the cart streams whose ids begin with 4
urdr read --after 10 cart 42         # a page of a stream's events; --newest for the last first
urdr event 1234                      # the event at a position
urdr state --version 3 cart 42       # the stream's state at a version
urdr scheduled order.v1.CancelUnpaidRequest  # the scheduled commands, of one command (its request message) or all; --reactor for a reactor's timers
urdr watch cart                      # the events as they are appended, of some stream types or all; --json for JSON lines
urdr --json -H 'Authorization: Bearer ...' status
```

`urdr.ServeReflection()` serves gRPC server reflection: the services
served and the protos of every type compiled into the program, so that
`grpcurl` and `buf curl` can call the services without a copy of the
protos. Reflection
streams both ways, so it needs HTTP/2 (`app.Serve` and the admin server
speak it unencrypted). Its RPC goes through the interceptors like the
others; serve it to those who may see every type, on the admin server:

```go
urdr.AdminServer("127.0.0.1:9090", urdr.AdminStreams(carts), urdr.ServeReflection())
```

### Serving the console from the database alone

`admin.Standalone(store, options...)` serves AdminService and the web
console (at `/`) without the application, from its database: an
`http.Handler` for a server of your own (whose `BaseContext` ends the
`WatchEvents` streams). `admin.Serve(ctx, addr, store, options...)`
serves it at an address (127.0.0.1:8090 when empty) until `ctx` ends, as `app.Serve` serves: over
HTTP/1.1 and unencrypted HTTP/2, with the requests ending with `ctx` (the
console's watches too) and up to 10 seconds for those in flight. The
`urdr` command reaches it with `--addr`. The command links no database
driver, so that a new adapter does not grow it: the application serves
the console from a small command of its own, which links the driver its
adapter needs already. It opens its store without migrating it (`Migrate`
is the application's), checks that the database is an urdr one, and
serves until interrupted:

```go
// Command cart-admin serves the console from the cart's database, whether
// the application runs or not.
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := serveConsole(ctx); err != nil {
		log.Fatal(err)
	}
}

func serveConsole(ctx context.Context) error {
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer pool.Close()
	s := postgres.New(pool) // sqlite.Open(path, sqlite.WithExisting()) for a SQLite file
	if _, err := s.Registry(ctx); err != nil {
		return fmt.Errorf("not a migrated urdr database, or not reachable: %w", err)
	}
	return admin.Serve(ctx, "127.0.0.1:8090", s, admin.WithActor(os.Getenv("USER")), admin.WithReadOnly())
}
```

```sh
go run ./cmd/cart-admin   # the command above, in the application; open http://127.0.0.1:8090/
urdr --addr localhost:8090 status
```

`sqlite.WithExisting()` opens a SQLite file only if it exists, rather
than create one. Everything the console reports and does goes through
the database as the admin server's does: it lists what the processes
recorded running the application, and `Application.version` is the latest
process's. A running process records it again every ten minutes. A
stream type, projection or reactor comes with when a process last
recorded it (`last_seen_at`), in the version whose descriptor was first
seen last of those recorded in the twenty minutes before that: while two
versions run side by side it is usually the newer (not when the newer
brings back an older descriptor), and after a rollback the older once the
newer stops. One last recorded more than an hour before the latest
recording is left out, as one a deploy removed or renamed: status no
longer lists it, rebuilding it is NotFound, and the events of a stream
type left out are not read. A union or a command is the version first
seen last, which reads older events and commands too, and stays. While
the application is down, what it last ran stays. It reads the events of
every stream type with the descriptors recorded, in JSON without
upcasting (`AdminEvent.upcast` is false), and gives no JSON for an event
those descriptors cannot decode; so it shows the scheduled commands. A
stream's state is the application's code, so `GetStreamState` is
Unimplemented there. While a watch runs, it listens for appended events
on one connection to the database for all of them. Rebuilds and retries
are requests the application's processes run; they, and the resumes,
skips and pauses it does itself, are recorded as requested by `admin.WithActor`'s
name, or by the user `admin.WithAuth` authenticated. `admin.WithReadOnly()`
refuses rebuilding, resuming, skipping, pausing, retrying and canceling requests
and scheduled commands with PermissionDenied. At a loopback address it
answers IP addresses and `localhost`; `admin.WithHosts(names...)` names
the hosts it answers too.

`admin.WithAuth(auth)` authenticates who uses it, with
`admin.BasicAuth`, `admin.OIDCAuth` or `admin.AuthFunc`; `admin.Standalone`
panics when `admin.WithActor` is given too, since the user it
authenticates is recorded as who requested what.
`admin.BasicAuth(operators, viewers)` is HTTP Basic authentication, which
the browser asks for when it opens the console and the `urdr` command
sends with `-H 'Authorization: Basic ...'`, against the users of the two
htpasswd files (the path of either `""` for none), with their passwords
hashed by bcrypt (`htpasswd -B`), read when it is called. It serves
nothing, the console neither, to a request without a user's password
(Unauthenticated, 401). The operators may do everything; the viewers are
refused what `admin.WithReadOnly()` refuses. The password goes with every
request: serve it at a loopback address or behind a proxy that
terminates TLS.

```go
// htpasswd -B -c ops.htpasswd alice
auth, err := admin.BasicAuth("ops.htpasswd", "viewers.htpasswd")
if err != nil {
	return err
}
return admin.Serve(ctx, "127.0.0.1:8090", s, admin.WithAuth(auth))
```

`admin.OIDCAuth(ctx, admin.OIDC{...})` signs users in with an OpenID
Connect provider, so that who may use the console is managed there.
`Issuer`, `ClientID`, `ClientSecret` and `RedirectURL` name the provider
and the client registered there for it, whose redirect URL is a path of
its own on it (`https://urdr-admin.example.com/oidc/callback`, with no
query; neither it nor the paths it ends with from a `/` on, which a proxy
stripping a prefix sends, may be one of the console's pages); `Scopes`
are scopes to ask for besides `openid`, `email` and `profile`.
`Operators` and `Viewers` are rules `claim=value`, each matched by an ID
token whose claim is the value or, for an array, holds it: an app role in
Entra ID (`roles=urdr-operator`), a group in Okta or Keycloak
(`groups=ops`, with the scope or mapper that puts the groups in the ID
token), a Google Workspace domain (`hd=example.com`). A user matched by
both operates; one matched by none is refused with 403 Forbidden once
signed in, since anyone with an account at the provider can sign in. The
user is named by the ID token's `email`, or its `preferred_username`, or
its `sub`; an `email` the token says is not verified (`email_verified`
false) names no one and matches no rule. A browser without a sign-in is
sent to the redirect URL, which sends it to the provider, and back to the
page it opened, also through a proxy that strips a prefix: the sign-in
begins and ends on the redirect URL's host, where the cookies are,
whatever host the browser opened the console on (`127.0.0.1` for
`localhost`). The sign-in is kept for 8 hours in a cookie signed with a
key derived from the client secret, so that every process serving the
admin server with that provider, client and rules accepts it, and another
admin server, on another port of the same host too, does not; the rules
apply again at the next sign-in, so one the provider no longer matches is
refused within 8 hours, and changing the rules ends every sign-in.
Whoever has the client secret can make a sign-in, so keep the client to
the admin servers. The cookies are sent over HTTPS alone when the
redirect URL is `https`. An RPC without a sign-in is Unauthenticated,
unless it sends an ID token the provider issued to the client, as the
`urdr` command does with `-H 'Authorization: Bearer <ID token>'`. It
reads the provider's discovery document when it is called.

```go
auth, err := admin.OIDCAuth(ctx, admin.OIDC{
	Issuer: "https://login.microsoftonline.com/<tenant>/v2.0", ClientID: "<client id>",
	ClientSecret: os.Getenv("OIDC_CLIENT_SECRET"),
	RedirectURL:  "https://urdr-admin.example.com/oidc/callback",
	Operators:    []string{"roles=urdr-operator"},
	Viewers:      []string{"roles=urdr-viewer"},
})
if err != nil {
	return err
}
return admin.Serve(ctx, ":8090", s, admin.WithAuth(auth), admin.WithOnlyHosts("urdr-admin.example.com"))
```

Without `admin.WithAuth`, the console has no access checks of its own,
and whoever reaches it acts with its credentials to the database: it
reads the events of every stream type, which may hold personal data, and
does what it is asked to. Serve it on an operator's machine, at a
loopback address, or share it behind a proxy that authenticates who calls
(an identity-aware proxy, oauth2-proxy), with the network letting only
the proxy reach it. `admin.Serve` at an address that is not a loopback
one (`:8090` listens on every interface) returns an error unless
`admin.WithOnlyHosts(names...)` names the host names it answers, and then
it answers them alone, not IP addresses or `localhost`, so that a browser
opening its address does not reach it around the proxy; give the name the
proxy sends. That is no access check, since any client can send the
name: only the network keeps others out. Connect it to PostgreSQL as a
role that reads urdr's tables and writes only those it changes, not the
application's tables or the events. With `store/postgres`, that is:

```sql
CREATE ROLE urdr_admin LOGIN;
GRANT SELECT ON urdr_events, urdr_gone, urdr_projections, urdr_reactors, urdr_paused, urdr_skipped,
    urdr_failures, urdr_registry, urdr_requests, urdr_schedule TO urdr_admin;
GRANT INSERT, UPDATE ON urdr_projections, urdr_requests TO urdr_admin; -- skipping, requests
GRANT INSERT ON urdr_skipped, urdr_paused TO urdr_admin;               -- skipping, pausing
GRANT DELETE ON urdr_failures, urdr_schedule, urdr_paused TO urdr_admin; -- resuming, skipping, pausing, unscheduling
```

That list is `store/postgres`'s alone. The default adapter on
PostgreSQL (`store/sql` with `postgres.Dialect`) keeps other tables
beside these, and with it the role needs the list above and:

```sql
GRANT SELECT ON urdr_log, urdr_resumes TO urdr_admin;      -- the status, what changed
GRANT UPDATE ON urdr_failures, urdr_resumes TO urdr_admin; -- resuming, skipping, pausing
GRANT INSERT, UPDATE ON urdr_reactors TO urdr_admin;       -- pausing, skipping a reaction
```

Of these, pausing and resuming a reactor need `urdr_resumes` and
`urdr_reactors`: on the default adapter `Pause` and `Unpause` count the
change in `urdr_resumes`, which the other processes read to learn of it
(as resuming a projection and skipping do), and `Pause` locks the
reactor's row of `urdr_reactors` (`UPDATE`, which PostgreSQL asks for
`SELECT … FOR UPDATE` and `FOR SHARE`), making the row for a reactor
that has not run yet (`INSERT`); skipping the event a reactor fails on
locks that row too. `store/postgres` pauses with what its own list
grants. Each adapter's tests connect as a role with its list and do what
the console does (`TestTheConsolesRoleCanDoWhatTheConsoleDoes` in
`store/postgres` and in `store/sql`).

```go
// DATABASE_URL=postgres://urdr_admin@db.internal/cart
return admin.Serve(ctx, ":8090", s, admin.WithOnlyHosts("urdr-admin.internal"))
```

## 10. The application

```go
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	// ...
	app := urdr.New(postgres.New(pool),
		urdr.WithExtensions(otel.New(otel.WithServiceName("cart"))), // OpenTelemetry (§9)
	)
	carts := urdr.NewStream[Cart, *cartv1.CartEvent](app, "cart")
	urdr.On(urdr.NewInline(app, "cart_lines", urdr.WithSchema(linesSchema, "cart_lines")), carts, projectCartLines)
	totals := urdr.NewBackground(app, "cart_totals", urdr.WithSchema(totalsSchema, "cart_totals"))
	urdr.On(totals, carts, projectCartTotals)

	if err := app.Migrate(ctx); err != nil { /* ... */ } // urdr's tables, where new reactors start, then the projections' new versions

	err = app.Serve(ctx, ":8080",
		cartv1connect.ServeCartService(&cartServer{ /* commands */ totals: totals, db: app.DB()}),
		urdr.ServeEvents(carts), // the cart events, for other services (§7)
	)
}
```

Streams, commands, projections, reactors and their handlers are all
registered before `Run` (or `Serve`) starts; registering one after it
panics, as does a state type that is a pointer or an interface (its zero
value would be nil), and a projection, reactor or relay given a name
that another of them has, or one that holds a `#`, which the names of a
reactor's partitions use (§6).

What `app.Serve` serves is named by options:

| Option | Serves |
| --- | --- |
| `<pkg>connect.Serve<Service>(impl)` | A service; written by `protoc-gen-urdr` for every service (§3) |
| `urdr.Service(<pkg>connect.Register<Service>Handler, impl)` | The same, by hand (`impl` typed as the `<Service>Handler` interface) |
| `urdr.ServeEvents(streams...)` | `EventService` for the streams (§7) |
| `urdr.AdminServer(addr, options...)` | `AdminService` (§9) on a second address, with the options given to it: `urdr.AdminStreams(streams...)` (the streams it reads) and `urdr.AllowHosts(names...)`, which only the admin server takes, and every other option here but `RunWith` |
| `urdr.ServeReflection()` | gRPC server reflection (§9), for `grpcurl` and `buf curl`; usually given to `AdminServer` |
| `urdr.HTTP(pattern, handler)` | A plain HTTP handler beside the services |
| `urdr.CORS(origins...)` | Lets pages from the origins call the services from a browser (connect-web): answers preflight requests, before the middleware, with the methods and headers Connect and gRPC-Web use, `Authorization` and the trace context, and adds the CORS headers to responses. An origin is written as a browser sends it: `http://` or `https://`, a host and a port other than the scheme's default; `"https://*.example.com"` matches subdomains, and the listed origins may send cookies. `"*"` alone allows any origin, without cookies. Given again, it adds its origins. Another form (a path, `null`, `:443`) or `"*"` among other origins panics. An application needing other headers serves its own CORS handler as middleware instead. Not on the admin server |
| `urdr.Interceptors(...)` | Connect interceptors around every RPC, outermost first, inside the extensions' |
| `urdr.Middleware(func(http.Handler) http.Handler)` | HTTP middleware around the services and `urdr.HTTP` handlers (not urdr's `GET /readyz` and CORS preflights), the first given outermost; on the admin server, after its host check (e.g. `admin.Authenticate`) |
| `urdr.WithoutValidation()` | Stops checking requests against their protovalidate rules |
| `urdr.EndStreams(ctx)` | Once ctx ends, ends the server-streaming and bidirectional RPCs being served (urdr's `Subscribe` and `WatchEvents` as if they had come to their end; the application's own see their context canceled) and refuses new ones with Unavailable; for a server whose shutdown waits for them (below) |
| `urdr.RunWith(urdr.Only(...))`, `urdr.RunWith(urdr.Except(...))` | What this process's `Run` runs (below); everything by default |

Both servers compress a response message (gzip, when the client accepts
it) only from 1 KiB up: compressing each small message of a stream, such
as a subscription's events, costs more than the bytes it saves. `urdr
admin` does the same.

The application's server, not the admin server, also answers
`GET /readyz` (below) unless the application serves `GET /readyz` itself
with `urdr.HTTP` (a pattern without a method, or with `GET`).

`app.Handler(options...)` is the same as an `http.Handler`, for tests
(`httptest.NewServer`), an `http.Server` of your own or another web
framework's router; it leaves out the admin server, which
`app.AdminHandler(options...)` serves. `app.Procedures(options...)`
lists the paths of the RPCs `Handler` serves with the options
(`/cart.v1.CartService/AddItem`), for a router that hands urdr its RPCs
alone (`Handler` also answers another method of one of its services with
Unimplemented). An `http.Server`'s `Shutdown`, and many frameworks', waits for
the requests in flight without ending them, and a `Subscribe` stream
does not end by itself: give the handlers `urdr.EndStreams(ctx)` with a
context that ends when the server begins to stop. The options'
types say where each goes: `Serve` and `Handler` take `urdr.ServeOption`s,
`AdminServer` and `AdminHandler` take `urdr.AdminOption`s, and the options
both servers serve (a service, `ServeEvents`, `ServeReflection`, `HTTP`,
`Interceptors`, `Middleware`, `WithoutValidation`, `EndStreams`) are `urdr.HandlerOption`s, which are
both. So `AdminStreams` outside the admin server, or `RunWith`, `CORS` or
`AdminServer` inside it, does not compile. `AdminServer` without an address, or given
twice, panics; to serve the admin server only when an address is set,
append `AdminServer` to the options only then.

**Calling urdr from another framework's handler.** Serving over Connect
is one way to call commands and queries, not the only one. A command's
`Execute` and a query's `Handler` are plain Go functions that know
nothing of HTTP, so a handler of another web framework (Echo, Gin, chi,
`net/http`) can call them, and the HTTP side stays apart from urdr's own
package in `httpjson`, which needs no web framework, only `net/http`.
`httpjson.Handle(w, r, handler, fill...)` answers a POST as a Connect
server answers the same JSON request: it reads the body as the request
message's JSON (protojson, unknown fields ignored, at most
`httpjson.MaxBytes`, gzip when `Content-Encoding` says so, though a body
marked gzip that is not is read as it is, for a framework's middleware
that decompressed it), sets fields with the fill functions (from the
path, say), checks the protovalidate rules, calls the handler with the
request's context, and writes the response's JSON, or Connect's JSON
error (`{"code": "not_found", "message": "..."}`, with the details) with
its status. As Connect does, it answers another method 405 and a body
sent as anything but `application/json` 415, so that a page of another
site cannot run a command without a CORS preflight.
`httpjson.HandleQuery` is the same for a query, and answers a GET too,
which has no body: the fill functions make the request from the path and
the query string. Serve no command with it, since any page can send a
GET. Connect's own headers, such as a timeout, are not read. A command
becomes a handler with `urdr.Respond`, or the generated
`Respond<Service><RPC>` (§3); here `addItem` is the `*urdr.Command` the
application made once, which a Connect service may serve as well (a
message binds to one command):

```go
addItemRPC := cartv1.RespondCartServiceAddItem(addItem)
e.POST("/carts/:id/items", func(c *echo.Context) error {
	httpjson.Handle(c.Response(), c.Request(), addItemRPC,
		func(q *cartv1.AddItemRequest) { q.SetCartId(c.Param("id")) })
	return nil
})
```

A handler that reads the request itself answers with
`httpjson.Status(err)`, the HTTP status a Connect server gives the
error: `FailedPrecondition` and `InvalidArgument`, a rejection's usual
codes, are 400; `Unauthenticated` 401 and `PermissionDenied` 403, an
authorization check's; `NotFound` 404; `AlreadyExists` and `Aborted` (a
stale expected version, a lost race) 409; `Unavailable` 503; a failure
(`Internal`) 500, as is an error another service answered (one the
application got from an RPC it made); 499 and 504 a canceled or expired
context; nil is 200. A failure's message is for logs: Connect, and
`Handle`, send none for another service's error or an error that is not
a Connect error.

Such a call goes through none of what serving adds around an RPC: the
interceptors (the extensions' too, such as `otel`'s span of each RPC),
`urdr.Middleware` and CORS (`Handle` checks the protovalidate rules
itself). What belongs to the command still runs: `WithAuthorization`'s
check, and the command's `urdr.command` span, in the trace of the
context it is given (the framework's own OpenTelemetry middleware, such
as `otelhttp`, puts the caller's trace there). Who acts, and the
correlation id, are the framework's to set, with `urdr.WithActor` and
`urdr.WithCorrelationID` on the request's context, as an interceptor or
middleware would. Without `app.Serve`, start the extensions with
`stop, err := app.StartExtensions(ctx)` (and `stop(ctx)` at the end) and
run `go app.Run(ctx)` beside the framework's server, as for serving
`app.Handler` with a server of your own (below): the extensions set up
telemetry, and `Run` does the background work, which `AwaitQuery` waits
for.

`app.DB()` is the store's database through `database/sql`, on the same
pool, for queries' SQL. `app.Serve` runs the background work (`app.Run`:
projections, reactors, scheduled commands; database outages are retried)
and serves over HTTP/1.1 and unencrypted HTTP/2, so Connect,
gRPC and gRPC-Web clients all work. It listens on its address, and on
`AdminServer`'s, before starting anything, so a taken address is an error
before the extensions start; an empty address is `:http`. When ctx ends
it stops accepting requests, gives those in flight 10 seconds (closing the
rest, such as `Subscribe` streams), then stops `Run` and returns nil; if a
server fails, it stops the other the same way and returns the error. To
serve with TLS or other server settings, serve `app.Handler(...)` (and
`app.AdminHandler(...)`) with an `http.Server` of your own, start the
extensions with `stop, err := app.StartExtensions(ctx)` (and `stop(ctx)`
at the end), and run `go app.Run(ctx)` beside it.

**What a process runs.** `app.Run(ctx)` runs every background projection,
every reactor and the scheduled commands. To serve requests in some
processes and do the background work in others (a reactor calling a slow
service, scaled apart from the web tier), `Run` takes `urdr.Only` or
`urdr.Except`, naming `*Background`s, `*Reactor`s and `urdr.Schedules`
(the scheduled commands); `Serve` takes them through `urdr.RunWith`:

```go
app.Run(ctx, urdr.Only(totals, fulfilment))              // these two, nothing else
app.Run(ctx, urdr.Except(fulfilment, urdr.Schedules))    // everything but these
app.Serve(ctx, ":8080", services..., urdr.RunWith(urdr.Only())) // web only: no background work
```

Positions are the database's, so a projection or reactor one process does
not run goes on in another, and two processes running the same one take
turns; `Await` works in a process that does not run the projection, as do
`Status` and `Check` (which reports the projections stopped in its own
process). What
no process runs falls behind, which `Status` shows. When it starts, and
every ten minutes while it runs, `Run` records what the application
registered (what `GetApplication` reports) in the database, retrying
while the database is down or not migrated, so
that a console reading the database alone shows it; a version that
changes is recorded beside the earlier ones, so that a rolling deploy
does not flip between them. An event union's version covers its file and
every file it imports, so upgrading a dependency such as protobuf-go
records a new one, which is then the one in use.

### Extensions

An extension adds to an App what urdr leaves to other packages, as
`otel` adds OpenTelemetry. It is a function `urdr.New` calls with an
`*urdr.Extender`, through which it sets the tracer and meter providers
urdr reports to, adds Connect interceptors around every RPC (outside the
application's, in the order the extensions were given), and registers what
runs when the extensions start and stop:

```go
func Audit(log *AuditLog) urdr.Extension {
	return func(x *urdr.Extender) {
		x.Interceptors(log.Interceptor())
		x.OnStart(func(ctx context.Context) (func(context.Context) error, error) {
			if err := log.Open(ctx); err != nil {
				return nil, err
			}
			return log.Close, nil // runs when the extensions stop
		})
	}
}

app := urdr.New(store, urdr.WithExtensions(otel.New(), Audit(auditLog)))
```

`app.Serve` starts the extensions in order before serving and stops them
in reverse once `Run` has stopped; if one fails to start, those started
are stopped and `Serve` returns its error. Using an `Extender` after its
extension returned panics.

The pool must serve `Run` and requests together. `Run` holds one
connection for listening, two for running an operator's request (§9) and
extending its claim, one per background projection, two per reactor
(its connection, and the commands its reactions send) and one for
scheduled commands, counting what it runs; size `MaxConns` above that with
room for requests. `Run` logs a warning when the pool is smaller than what
it needs. Announcing changes takes a connection for a moment after
commits, as a request does, and listening another each second to check
for changes left unannounced; with the pool exhausted, the background
work waits for a connection to hear of changes.

Background work waits for every older write transaction on the whole
PostgreSQL server to end before reading past it (that is how no event is
skipped). A long write transaction anywhere on the server, or a session
left idle in a transaction after writing, delays every projection,
reactor and subscription until it ends; `idle_in_transaction_session_timeout`
guards against the latter.

Listening and reactors keep a server session for a while (`LISTEN`, and a
reactor's lock held while its reaction runs), so connect directly or
through a pooler in session mode: a pooler in transaction mode, such as
PgBouncer's, is not supported.

**A signal and leases outside the database.** An adapter tells the
processes what changed, and keeps a reactor's partition to one process
at a time, with what its database has: `NOTIFY` and advisory locks on
PostgreSQL; on the default adapter (MySQL), within the process and by
polling every 100 ms, and session locks. Both can be given to another
service instead (a `coord.Signal` and `coord.Leases`), which
`coord/redis` does with Redis. It is imported under another name beside
go-redis:

```go
import (
	"github.com/redis/go-redis/v9"
	urdrredis "github.com/mashiro/urdr/coord/redis"
	"github.com/mashiro/urdr/store/mysql"
)

c := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
store := mysql.New(db,
	mysql.WithSignal(urdrredis.Signal(c)), // notices over pub/sub
	mysql.WithLeases(urdrredis.Leases(c)), // leases as keys that expire
)
// or: postgres.New(pool, postgres.WithSignal(urdrredis.Signal(c)), postgres.WithLeases(urdrredis.Leases(c)))
app := urdr.New(store)
```

| Option | With it | Without it |
| --- | --- | --- |
| `mysql.WithSignal`, `urdrsql.WithSignal` | Another process's changes arrive at once, and the process that numbers events hears of another's commit at once | Another process's changes are found within 100 ms, its events numbered within 50 ms |
| `postgres.WithSignal` | No `NOTIFY` after commits (PostgreSQL commits notifying transactions one at a time, server-wide) and no connection kept for `LISTEN` | `NOTIFY`/`LISTEN` |
| `mysql.WithLeases`, `urdrsql.WithLeases` | A reactor's partition while it reacts, and the sequencer, keep no database connection for their lock | A session lock each, on a connection of its own |
| `postgres.WithLeases` | A reactor's partition holds no advisory lock of a session while it reacts; recording a reaction takes the lock in its transaction instead: one more statement in the transaction of what the reaction writes, and with nothing to write, a statement sent together with the position's, in the same round trip | A session's advisory lock while it reacts |

The options are the adapters', not `urdr.New`'s: the adapter is what
publishes after its commits and holds leases around its work, a process
that opens a store without an `App` (`admin.Serve`, a tool) is configured
the same way, and an adapter that takes neither, `sqlite`, has no such
option to pass by mistake. Each is independent: a Signal without Leases,
Leases without a Signal, and each from a different service, all work.

Neither is what keeps the data right; the database's transactions are
(§13). A Signal may lose notices or be down: every process goes on
looking at the database (each second on PostgreSQL, every 100 ms on the
default adapter), and finds the change then. Leases may give the same
lease to two processes: both react, one records, the other's write is
rolled back, and the reactions' side effects outside the database happen
twice, as after any retry (§6). A reactor whose lease is lost
(`Lease.Lost`) is passed no more of the events it read. While the Leases
return errors, or no answer within a second, the adapter takes its
database's locks, asking again every 5 s; a Signal's `Publish` is given a
second too, and a store's `Listen` waits a second at most for the Signal
to be listening, so a service that accepts connections and never answers
costs about a second at a time. Skipping or retrying a reaction
(`SkipReaction`, `RetryReaction`) waits a second for the reactor's
lease, which a busy reactor may never leave free for long enough, and
then goes on under the database's lock. A projection's batch, a rebuild
and `Migrate` keep the database's locks always.

`urdrredis.Signal(c, opts...)` publishes on the channel `urdr:notices`
and `urdrredis.Leases(c, opts...)` keeps keys `urdr:lease:<name>`;
`urdrredis.WithPrefix("cart")` replaces `urdr` in both, which each
application sharing a Redis sets to its own (with the same one they
would wake each other for nothing and wait for each other's leases). A
lease is `SET NX PX` with a token of its holder's, extended by the holder
every third of its time and deleted on release only while it holds that
token; a holder that could not extend it for two thirds of its time
takes it for lost, a third before the key expires. `urdrredis.WithTTL`
sets how long it lasts without its holder
(15 s by default), which is how long a reactor's partition waits for
another process after the one reacting was killed, where a session lock
is free as soon as the server sees the connection close. A Signal's
`Listen` passes on what its own value publishes whether or not Redis is
reachable, so a process hears of its own changes at once in an outage,
and subscribes again every second after its connection failed. `c` is a
`redis.UniversalClient`: a client, a cluster client or a failover
client; the calls end with their contexts whatever the client's
timeouts. Redis needs no persistence for this.

A process whose store has not the others' Signal, such as one serving `admin.Serve`
serving the console from the database, is heard by their polls: a
request it records is taken up within a second on PostgreSQL, within
100 ms on the default adapter.

Another service takes the place of Redis by implementing `coord.Signal`
(`Publish`, `Listen`) or `coord.Leases` (`TryAcquire`, and a `Lease`
with `Lost` and `Release`); `coord`'s documentation is the contract.

**SQLite** instead of PostgreSQL, for an application that runs as one
process with its database in a file:

```go
store, err := sqlite.Open("cart.db") // WAL mode; no cgo (modernc.org/sqlite)
app := urdr.New(store)               // app.DB() is the same file through database/sql
```

`Open` creates the file if it is missing; with `sqlite.WithExisting()` its
connections fail instead.

Every SQLite transaction begins `IMMEDIATE`, so writes take turns: events
are stored in the order of their positions, nothing is held back, and a
background projection's transaction holds up commands while it runs. A
reaction runs outside any transaction, as on PostgreSQL, so a slow one
does not hold the one write lock; its commands commit on their own, and
what it scheduled or skipped commits with the reactor's progress after it.
Changes another process makes to the file are noticed
by polling, so one process per file is the intended use. A reactor's lock
is the process's: the console served from the file (`admin.Serve`)
skipping an event the application is retrying at that moment can find
the retry succeed as it skips, and then the event is listed as skipped
although it was reacted to. Projections' SQL is the application's, in SQLite's dialect.

Options on `urdr.New`, each with a default:

| Option | Default | Meaning |
| --- | --- | --- |
| `urdr.WithMaxAttempts(n)` | 5 | Decisions per command before `Aborted` (at least 1; one made again on stale kept events does not count) |
| `urdr.WithCommandIDRetention(d)` | forever | How long command ids' outcomes are kept |
| `urdr.WithStateCache(bytes)` | 64 MiB | Streams' events kept in memory for commands (0 keeps none) |

A command builds its stream's state from the events the App keeps in
memory (`WithStateCache`): the streams commands used last, without those
of a stream type with `SnapshotEvery`. Another process may have appended
since; the append then fails on the stream's version, and the command is
decided again on the database's events, as after a lost race. A
handler's error, a stream left without an event, a version other than
`WithExpectedVersion`'s and a stream deleted since are decided again on
the database's events before they count, so a stale state never decides
them. Each process
keeps its own; with several processes writing to the same streams, more
commands are decided twice.

### Testing

Handlers are tested without a database, as given events, a command, and
the events it should decide (or its rejection):

```go
urdrtest.Decide(t, Cart.RemoveItem, urdr.Events(added("apple", 2)), removeReq("apple")).
	Then(removed("apple", 2))
urdrtest.Decide(t, Cart.AddItem, nil, addReq("apple", 0)).
	ThenRejected(connect.CodeInvalidArgument)
```

The rejection has the code a client would get (an error that is not a
`*connect.Error` is `Internal`, with its text kept for the test to show,
as is an event a command could not store, such as one with no event set),
and `Decision.State`
is the state after the events. `urdrtest.WithActor("alice")` runs the
handler as a request whose middleware set the actor (`urdr.WithActor`), for
a handler deciding by `urdr.ActorFrom`. A stream with `Upcast` passes its upcaster
too, so that given events in an older shape build the state they do at
runtime: `urdrtest.Decide(t, Cart.AddItem, given, req, urdrtest.Upcast(upcastCart))`. `urdrtest.Decide2` does the same for a command on two
streams, with `urdrtest.WithIDs(a, b)` giving the ids its `Both` holds. A handler with an input (§2) is tested with the input as given,
so the test needs nothing its `Load` would read:
`urdrtest.DecideWith(t, Cart.ApplyCoupon, given, req, Coupon{PercentOff: 10})`, and
`urdrtest.Decide2With` for two streams.

A reactor's reaction to one event is tested without a database too, as
the event and the commands it sends and the timers it sets or cancels:

```go
r := urdrtest.React(t, fulfillment, orders, urdr.Envelope[*orderv1.OrderEvent]{ID: "o-1", Position: 7, Event: placed})
urdrtest.ThenSent(r, reserveReq("apple", 2))
cmd, at, ok := urdrtest.Scheduled[*orderv1.ExpireRequest](r, "o-1")
```

`urdrtest.React` runs the reactor's handlers of the stream's events as
`Run` would, in the test's context, and fails the test when the reactor
has no handler for them. Only what goes through the reaction is
intercepted: the commands they send are recorded instead of run, and
accepted, unless running them would reject them before deciding (a
stream id missing, a denial by `WithAuthorization`) or
`urdrtest.Rejecting[*inventoryv1.ReserveRequest](connect.CodeFailedPrecondition)`
has `Send` return a rejection, to test what the reaction does then
(`Rejecting` takes only a decision's code; others are errors, retried).
`Send`'s result for an accepted command names the streams, with the ids `WithNewID` made; its
versions, position and state are zero. `urdrtest.Sent[C]` returns the
commands of type `C` sent, in order, and `ThenSent` compares them;
`Scheduled[C]` returns the command a timer was set to send and when, and
`Canceled[C]` whether a timer was canceled; `Reacted.Err` is the error
the reaction failed with (the commands it sent before are still listed,
as they are sent at runtime) and `Reacted.Skipped` what it gave up on
(`urdr.Skip`). The reaction's steps (`urdr.Step`, `urdr.StepResult`)
run their functions, and nothing is recorded: `Reacted.Steps` names the
steps whose functions ran, in order. To test what the reaction does when
it runs again after a step was done,
`urdrtest.RecordedResult("charge", receipt)` gives the step as recorded
with that result, and `urdrtest.Recorded("confirmation-mail")` one with
no result: the step returns it without running its function, and is not
among `Reacted.Steps`. The envelope is the event as the handlers see it: its
position derives the ids of the commands sent, its run id and version
the idempotency keys, and `Metadata.Actor` is the actor the reaction
acts as (`urdr.ActorFrom`). A test whose handlers reach the store only
through the reaction may wire the reactor on `urdr.New(nil)`; one whose
handlers call `Execute`, read a stream or schedule with `ScheduleAt`
needs an App with a store.

Projections, reactors and queries are tested against a real database:
`postgrestest.Pool(t)` (package `store/postgres/postgrestest`) creates an empty PostgreSQL
database for the test and drops it afterwards, on the server
`URDR_TEST_POSTGRES_URL` names (`postgrestest.MaxConns(n)` for a test whose `Run` needs more
than its 8 connections, such as reactors in partitions), and `sqlitetest.Store(t)` (package `store/sqlite/sqlitetest`) an
empty SQLite file, for an application on SQLite or SQL both understand; `urdrtest.Run(t, app)` runs the background work until the
test ends (`urdrtest.RunContext(ctx, t, app)` with ctx's values, such as
a web framework's application that the reactions use); and `urdrtest.Settle(t, app)` waits until every background
projection and reactor has passed every event and no scheduled command is
overdue, so the test can read the tables without passing positions around.
It does not wait for a paused reactor (`Reactor.Pause`), which passes no
event until it is resumed: a test of a pause settles the rest, and then
finds the reactor where it was. A test calls `app.Migrate` before it
stores an event, as an application does: `Migrate` decides where a
reactor with `WithNewEventsOnly` starts, so that the events the test
stores are new to it. Without it the reactor's place is decided when
`Run` first runs it, which can be after an event the test has already
stored, and that event is then not reacted to.
The example's tests (`examples/cart`) use all of them. An application
that gives its store `coord/redis`'s Signal or Leases need not test with
them (they change when things happen, not what happens); one that does
gets a Redis from `redistest.Client(t)` (package `coord/redis/redistest`:
the server `URDR_TEST_REDIS_URL` names), with `redistest.Prefix(t)` for
`urdrredis.WithPrefix` so that tests sharing the server stay apart.

## 11. What the compiler checks

| Mistake | Caught by |
| --- | --- |
| A handler returns another stream type's event | compiler (`[]E`) |
| `Apply` or a projection handles another stream type's event | compiler (`Which…()` case type) |
| A handler is bound to a stream of another state type | compiler (`Decide[S, E, C]`, `Decide2`) |
| A two-stream RPC (`second_stream_id`) answered from a command on one stream | compiler (`Respond<Service><RPC>` takes `*Command[Both[A, B], C]`) |
| An RPC passes a request of another command type | compiler (`Handler[C, R]`) |
| An RPC returns another RPC's response | compiler (`Handler[C, R]`) |
| The stream id comes from another message's field | compiler (`func(C) string`) |
| `httpjson.Handle` or `HandleQuery` fills another message than the handler's request | compiler (`fill ...func(Q)` with `Handler[Q, R]`) |
| `OnEvent`/`ReactTo` handle another event than the getter's | compiler (`func(E) V`) |
| A queued handler (`On`, `OnBatch`, `OnEvent`) reads in the transaction | compiler (it gets `*Writes`, which only queues; `OnTx` and the other `…Tx` forms get the `*sql.Tx`) |
| Waiting on an inline projection | compiler (`Await` only on `Background`) |
| The command id comes from another message's field | compiler (`WithCommandID(func(C) string)`) |
| The expected version comes from another message's field, or is not a `uint64` | compiler (`WithExpectedVersion(func(C) uint64)`) |
| An authorization check leaves a denial and an outage alike | compiler (`WithAuthorization(func(context.Context, C) *connect.Error)`) |
| `Execute`'s result read as another state type | compiler (`Result[S]`) |
| A reaction handles another stream type's event | compiler (`Reaction[E]`) |
| A command is sent or scheduled without the event causing it | compiler (`Cause`) |
| A step given something other than a reaction as its cause, or a result type that is not a message | compiler (`Step(ctx, Cause, …)`: only a `Reaction` is a `Cause`; `StepResult[T proto.Message]`). A nil `Cause`, a zero `Reaction{}` and `StepResult[proto.Message]` compile, and panic when called |
| A relay publishes something that is not a stream type, or with something that is not a Publisher; a reactor's handler given to a relay | compiler (`Publish(*Relay, ...Exposed)`, `NewRelay(app, name, publish.Publisher)`, `React(*Reactor, …)`) |
| A Redis stream's length given to the Kafka publisher, or a lease's or signal's option to the Redis publisher | compiler (`urdrredis.WithMaxLen` is `publish/redis`'s `Option`; `kafka.New` takes none) |
| A subscription exposes something that is not a stream type, or authorizes with a check leaving a denial and an outage alike | compiler (`Exposed`, `Authorized(Exposed, func(context.Context) *connect.Error)`) |
| A translation turns events into something that is not a message, or reads another stream type's | compiler (`Expose(*Stream[S, E], func(Envelope[E]) (P, bool))`) |
| An admin server reads a translation instead of the stream type | compiler (`Readable`) |
| An upcaster turns events into another stream type's | compiler (`Upcast(func(E) E)`) |
| A query reads another stream type's state, or answers another RPC | compiler (`StateQuery`'s `Read[S, Q, R]`) |
| A page's token holds another key than the next page reads | compiler (`Paginate[T, K]`: `fetch` takes `*K`, `key` returns `K`) |
| A handler is given another `Load`'s input | compiler (`Load[C, I]`, `DecideWith[S, E, C, I]`) |
| An admin server option given to the application's server (`AdminStreams`, `AllowHosts`, `admin.Authenticate`), or `RunWith`, `CORS` or `AdminServer` to the admin server | compiler (`ServeOption`, `AdminOption`) |
| A Signal or Leases given to an adapter that takes none (`sqlite`), or one adapter's option to another | compiler (`postgres.Option`, `mysql.Option` (`urdrsql.Option`); `sqlite` has no such option) |
| A lease's lifetime given to the Redis signal | compiler (`urdrredis.WithTTL` is a `LeasesOption`) |
| An event left out of a `switch` | `exhaustive` linter |

Not checkable by types: that a handler calls no external service (a `Load`
is where that goes), and that a `Load` only reads.

## 12. Packages

Everything is one Go module, `github.com/mashiro/urdr`. An application
gets only the dependencies of the packages it imports: the database
drivers, the Redis client, the Kafka client and the OpenTelemetry SDK
come with `store/postgres`, `store/sqlite`, `store/mysql`, `coord/redis`,
`publish/redis`, `publish/kafka` and `otel`. A contract is a package
and its implementations are the packages under it: `store`, the database
that holds the events, with its adapters; `coord`, a Signal and Leases,
with `coord/redis`; `publish`, publishing the events to a broker, with
`publish/kafka` and `publish/redis`.

| Package | Contents |
| --- | --- |
| `github.com/mashiro/urdr` | `App` (`Migrate`, `Run`, `Serve`, `Handler`, `AdminHandler`, `Procedures`, `StartExtensions`, `DB`, `Status`, `Check`) and `New`'s options (`WithMaxAttempts`, `WithCommandIDRetention`, `WithStateCache`); `Follower`, `Schedules`, `Only`, `Except`, `RunWith`; `Extension`, `WithExtensions`, `Extender`; `State`, `Stream` (`Upcast`, `SnapshotEvery`, `SnapshotWith`, `History`, `HistoryBefore`, `StateAt`, `Delete`), `HistoryPage`, `Events`; `Decide`, `Load`, `DecideWith`, `Command` (`Execute`, `ExecuteWith`, `Send`, `Schedule`, `Cancel`, `ScheduleAt`, `Unschedule`), `NewCommand`, `NewCommandWith`, `WithCommandID`, `WithExpectedVersion`, `WithAuthorization`, `WithNewID`, `NewID`, `Result`, `Respond`, `Handler`; `Read`, `StateQuery`, `QueryOption`, `WithResponseVersion`, `AwaitQuery`, `Paginate`, `Page`, `PageOption`, `WithPageSize`; `Both`, `Decide2`, `Decide2With`, `NewCommand2`, `NewCommand2With`; `Inline`, `Background`, `On`, `OnEvent`, `OnBatch`, `OnTx`, `OnEventTx`, `OnBatchTx`, `Writes` (`Exec`), `WithSchema`, `WithReset`, `WithVersion`, `Envelope` (`IdempotencyKey`), `Metadata`, `Skipped`; `Reactor` (`Err`, `SkipFailed`, `Skipped`, `Retry`, `Pause`, `Resume`), `WithPartitions`, `WithGiveUpAfter`, `WithNewEventsOnly`, `React`, `ReactTo`, `Reaction`, `Cause`, `Skip`, `Step`, `StepResult`; `WithActor`, `WithCorrelationID`, `ActorFrom`; `Status`, `Progress`; the serve options, `ServeOption`, `AdminOption`, `HandlerOption`, `Readable`; `EventService`, `Exposed`, `Expose`, `Authorized`; `Relay` (`Err`, `SkipFailed`, `Skipped`, `Retry`, `Pause`, `Resume`), `NewRelay`, `Publish` |
| `github.com/mashiro/urdr/store` | The adapter contract, the database that holds the events: `Store`, its components (`Database`, `Events`, `Log`, `Followers`, `Rebuild`, `Overview`, `Timers`, `RequestQueue`, `Notices`) and the types they exchange (an append's `Inline` and a projection round's `Apply`, with their `Statement`s, `Exec`), `Collect`; and how a reactor's timers are named: `TimerName`, `TimerPrefix`, `ParseTimer` |
| `github.com/mashiro/urdr/coord` | What an adapter may take from another service: `Signal` and `Leases` with `Lease`, and `Notice` (`NoticeListening`, `NoticeEvents`, …) with `ParseNotice`. They cost latency or work done twice when they fail, never correctness |
| `github.com/mashiro/urdr/publish` | What a relay publishes with (§7): `Publisher`, `Message`, `Header`, and the headers' names (`HeaderID`, `HeaderStreamType`, `HeaderEvent`, `HeaderTraceparent`). Publishing is at least once, a stream's events in order |
| `github.com/mashiro/urdr/store/storetest` | The adapter contract's tests, which every adapter's tests run (§13): `TestStore`, `Harness` |
| `github.com/mashiro/urdr/coord/coordtest` | A Signal's and Leases' tests (`TestSignal`, `TestLeases`), and, for testing what is given them (§13), ones that work in the test's memory (`Hub`) and the ones that fail: `LostSignal`, `DownSignal`, `SharedLeases`, `DownLeases`, `HeldLeases`, `RevokedLeases`, `ErrDown` |
| `github.com/mashiro/urdr/publish/publishtest` | A Publisher's tests (§7): `TestPublisher`, `Broker` |
| `github.com/mashiro/urdr/urdrtest` | Testing an application: `Decide`, `DecideWith`, `Decide2`, `Decide2With`, `Upcast`, `WithActor`, `WithIDs`, `React`, `Reacted`, `ReactOption`, `Rejecting`, `Recorded`, `RecordedResult`, `Sent`, `ThenSent`, `Scheduled`, `Canceled`, `Run`, `RunContext`, `Settle` |
| `github.com/mashiro/urdr/httpjson` | Calling commands and queries from another web framework's handler over plain HTTP with JSON, as a Connect server answers them (§10): `Handle`, `HandleQuery`, `Status`, `MaxBytes` |
| `github.com/mashiro/urdr/subscriber` | Following another application's events from Go: `Run`, `Checkpoint`, `Of`, `Decode`, `IdempotencyKey` |
| `github.com/mashiro/urdr/cmd/protoc-gen-urdr` | The protoc plugin writing `New<Service><RPC>Command`, `Respond<Service><RPC>` and command wiring from `(urdr.v1.command)` options, and events' wrapping methods from `(urdr.v1.events)` |
| `github.com/mashiro/urdr/cmd/urdr` | The `urdr` command, operating an application through `AdminService` (it links no database driver), `urdr proto` writing the protos an application imports (§3), and `urdr new` starting an application (above §1) |
| `github.com/mashiro/urdr/proto` | urdr's protos and protovalidate's, embedded for `urdr proto`: `Files` |
| `github.com/mashiro/urdr/admin` | The web console: `Console`, `ConsoleHandler`; `AdminService` and the console from an application's database alone: `Standalone`, `Serve`, `Option`, `WithActor`, `WithAuth`, `WithHosts`, `WithOnlyHosts`, `WithReadOnly`; authentication on either: `Auth`, `BasicAuth`, `OIDCAuth`, `OIDC`, `AuthFunc`, `User`, `Authenticate` (§9) |
| `github.com/mashiro/urdr/internal/engine` | What runs behind the API: command execution, following events, timers |
| `github.com/mashiro/urdr/internal/adminsvc` | `AdminService` over a store, shared by the admin server and `admin.Standalone` |
| `github.com/mashiro/urdr/internal/relay` | What the adapters share for a `coord.Signal` and `coord.Leases` given to them: publishing off the committing goroutine, waiting for the Signal to listen and listening again after a failure, waiting for a lease, a second for each call, the database's locks while the leases fail |
| `github.com/mashiro/urdr/internal/tracing` | What urdr and the adapters share for the spans of background work (§9): the tracer an adapter is handed after it was made, a round's span, the notices' |
| `github.com/mashiro/urdr/gen/urdr/v1` | Generated `EventService`, `AdminService` and the options |
| `github.com/mashiro/urdr/store/sql` | The default adapter, for a SQL database with concurrent writers that speaks a `Dialect` (§13), imported under another name beside `database/sql` (`urdrsql`): `New`, `Store`, `Dialect`, `Querier`, `Option`, `WithSequenceAfter`, `WithSignal`, `WithLeases`, and `Rebuilder` with `Shadow` for a database whose DDL commits |
| `github.com/mashiro/urdr/store/postgres` | The PostgreSQL adapter (pgx): `New`, `Store`, `Option`, `WithSignal`, `WithLeases`; `ErrTxIDsBehind`; `Dialect`, PostgreSQL for the default adapter |
| `github.com/mashiro/urdr/store/postgres/postgrestest` | An empty PostgreSQL database per test, on the server `URDR_TEST_POSTGRES_URL` names |
| `github.com/mashiro/urdr/store/mysql` | The MySQL adapter (go-sql-driver/mysql), the default adapter with MySQL's dialect: `Open`, `Connector`, `New`, `Store`, `Dialect`; `Option` (the default adapter's), `WithSignal`, `WithLeases`, `WithSequenceAfter`; and `RebuildPrefix`, which begins the names of the databases a database's projections are rebuilt in |
| `github.com/mashiro/urdr/store/mysql/mysqltest` | An empty MySQL database per test, on the server `URDR_TEST_MYSQL_URL` names: `Open`, `OpenDSN`, `DSN` |
| `github.com/mashiro/urdr/store/sqlite` | The SQLite adapter (modernc.org/sqlite): `Open`, `Store`, `Option`, `WithExisting`, `WithDriver` (a wrapped driver, for instrumenting its statements, §9) |
| `github.com/mashiro/urdr/store/sqlite/sqlitetest` | An empty SQLite database per test |
| `github.com/mashiro/urdr/coord/redis` | A `coord.Signal` and `coord.Leases` on Redis (redis/go-redis v9), for the adapters that take them, imported under another name beside go-redis (`urdrredis`): `Signal`, `Leases`, `Option`, `SignalOption`, `LeasesOption`, `WithPrefix`, `WithTTL` |
| `github.com/mashiro/urdr/coord/redis/redistest` | A Redis for tests, the server `URDR_TEST_REDIS_URL` names: `Client`, `URL`, `Prefix` |
| `github.com/mashiro/urdr/publish/kafka` | A `publish.Publisher` to a Kafka topic (twmb/franz-go): `New` |
| `github.com/mashiro/urdr/publish/redis` | A `publish.Publisher` to a Redis stream (redis/go-redis v9), imported under another name beside go-redis (`urdrredis`): `New`, `Option`, `WithMaxLen`, and the entries' fields (`FieldID`, `FieldKey`, `FieldValue`) |
| `github.com/mashiro/urdr/otel` | The OpenTelemetry extension, imported under another name beside OpenTelemetry's `otel` (`urdrotel`): `New` and its options (§9), with the SDK and exporters |
| `github.com/mashiro/urdr/tests` | The `urdr` package's tests, on the PostgreSQL adapter; the crash tests on every adapter |
| `github.com/mashiro/urdr/examples/cart` | The shopping-cart example |

An application imports `github.com/mashiro/urdr` and the adapter it uses,
and `otel` only when it wants the OpenTelemetry SDK set up for it (§9).

## 13. The adapter contract

What a database adapter implements: the `store.Store` interface (not used by
application developers, who only pass an adapter to `urdr.New`), made of
one interface for each component: `Database`, `Events`, `Log`, `Followers`,
`Steps`, `Rebuild`, `Overview`, `Timers`, `RequestQueue` and `Notices`. It
is a public
package so that adapters for other databases can live outside this module.
An adapter for a SQL database with concurrent writers need not implement
it: `store/sql` does, for a `Dialect` ("The default adapter" below).

- Create urdr's tables, safely when several processes start at once, and
  pass the same transaction to the application; give the database to the
  application through `database/sql`. Read and record, in a transaction
  given, the version of a projection's tables, and pass it to what
  applies a projection's events (`Advance`, when asked), read in the
  round's transaction after its lock.
- Take a tracer provider (`Trace`, which `urdr.New` calls when an
  extension set one; the global one otherwise) and start spans with it
  for the work no request's span is around, passing each span's context
  to the statements the work runs: a round of `Advance` or `React` once
  there are events to read (`urdr.advance <name>`, with the context
  given to `apply` and `react` inside it), the notices published (one
  that `Listen` tells of has no span), and what else the adapter does by
  itself (§9). A round that finds nothing to read starts none.
- Tell whether a context carries a transaction of the adapter's that a
  call joins (`InTransaction`): the App keeps no events read or appended
  in one, since it may still roll back. SQLite's does, for the
  transaction it passes to inline projections, `ExecuteWith`'s function
  and reactions; the others pass none and answer false.
- Load a stream's events in a version range, oldest or newest first, up
  to a limit the database applies, with every field or only the version
  and data that folding a state reads, as a sequence read while it is
  ranged over (so a long stream is folded without holding it in memory;
  `store.Collect` gathers one into a slice), and one event by its
  position; load and save snapshots per state version.
- List the streams of a type that have events, in the byte order of their
  ids, those whose ids begin with a prefix and come after an id, with each
  one's last version and when its last event was stored, reading a row
  for each stream listed rather than its events (`StreamFilter.Bounds`
  gives the range of ids).
- Store the trace context a command and a schedule carry, and give it back
  with the events and the due commands.
- In one transaction: check the expected version, append events (assigning
  versions and global positions, which grow within a stream's events of
  one append), record the command id and its result, and run what the
  inline projections give (`store.Inline`, with no event too, for
  `ExecuteWith`): the statements `Queue` returns for the appended
  records, in order, then `Tx` with the transaction (`Inline.Run` does
  both); a version mismatch is a distinct error so the command can be
  re-decided, and a unique violation is recognised so it maps to
  `AlreadyExists`. A statement's error is returned as its `Err` makes it
  (naming the projection). A refused append stores nothing and runs none
  of the statements. With no `Tx`, nothing the statements do needs an
  answer before the next is sent, so an adapter may send them with the
  events at once, as `store/postgres` does.
- Delete a stream so that no append that has not committed when `Delete`
  returns leaves an event of it: by holding appends back (`store/sql`,
  `store/sqlite`), or, as `store/postgres` does, by recording the stream
  deleted, which every append that begins after sees, then waiting for
  the transactions running then before deleting the events, which may
  leave the stream deleted with its events (`ErrBehind`) for a later
  `Delete`.
- Look up a command id's recorded result.
- Read the latest events in the order a projection reads them, so that
  reading after the last of them misses none.
- Read events after a projection's position without ever skipping one
  that commits late, and report events held back by an older transaction.
  (PostgreSQL: events are read in transaction-id order, only from
  transactions older than every running one.)
- Announce appended events and advanced projections once they commit:
  to the process's own `Listen` calls at once, in memory, and to the
  other processes (PostgreSQL: LISTEN/NOTIFY in a transaction of its own
  after the commit, at most one every 5 ms, the changes committed
  meanwhile going together, and checking every second for a change left
  unannounced). An adapter for several processes sends its
  announcements through a `coord.Signal`, its own unless it is given
  another, after the commit and never from inside the transaction, and
  looks at the database every so often whatever the Signal does
  ("Signal and leases" below).
- Store a projection's position in the same transaction as its writes.
- Empty a projection's tables and start it over (`Reset`), and apply every
  event to them again while appends wait (`Replay`), each as one step:
  either all of it happened or none. Both are given the names of the
  tables the projection's `WithSchema` drops and creates (none for
  `WithReset`), for a database whose DDL commits its transaction.
- Read events after any event's position in the same order, for
  subscriptions.
- Record skipped events and changes to timers in a reactor's transaction,
  ignoring a timer's change no later than its last one, which stays
  recorded after the timer's command ran or was canceled (a command a
  request schedules, in one of the adapter's own); return due
  commands and when the next one is due, by the database's clock,
  claiming the due ones for a while so two processes do not both run them;
  put off a command that failed, from a second doubling up to an hour,
  and delete one that ran, either only while the claim that returned it
  stands, so that a run ending after its command was canceled, scheduled
  again under its key or claimed again changes nothing. List them, the
  next to run first, and cancel one by its key, recording a request that
  succeeded in the same transaction when an operator cancels it.
- Tell apart, when announcing, appended events (which wake projections,
  reactors and subscriptions) from projections advancing (which wake only
  `Await`).
- Record what a projection or reactor partition fails on, under its lock:
  a retried event while it is still ahead, a stop only on the next event
  it reads, keeping when it began failing there; record nothing for a
  partition of a reactor that is paused, and say so (`ReportFailure` is
  given the reactor's name, or none for a projection), whichever of the
  pause and the report commits first. Forget the failure in the
  transaction that records a position past the event (announcing it when
  it had stopped the projection), on `Reset`, and for a reactor's earlier
  names on `Seed`; forget a stop on `Resume`, and a failure on
  `SkipFailed` (a projection's, on the next event it reads) and
  `SkipReaction` (a reactor partition's, on an event it has not passed),
  which under the follower's lock record the event as skipped and pass it,
  each recording in the same transaction a request that succeeded.
  `SkipReaction` takes turns with a `Pause` of the reactor, and with a
  `Seed` that forgets the failure, as `ReportFailure` does: the skip and
  the position are recorded before the pause, or the pause is first and
  nothing is skipped (`ErrNotFailing`), so that the partition of a
  paused reactor is not moved by a skip that began before the pause.
  Announce each forgotten stop or skip, so that the processes stopped on
  it, or waiting to retry it, go on.
- Record that a reactor is paused (`Pause`) and that it no longer is
  (`Unpause`), under the reactor's name whatever its partitions, each in
  one transaction that records a request that succeeded, `Pause`'s
  forgetting the failures recorded for the reactor's partitions too, and
  announce both (`coord.NoticeResumed`, the notice of what a waiting
  follower looks again for). While a reactor is paused `React` reads
  nothing for it and says so, and it learns that in a statement the
  round runs anyway: a round costs a reactor that is not paused no
  statement more. `ReportFailure` looks for the pause in its own
  transaction, which is one that only a failing reaction runs. A pause
  made while `react` has a batch stops the batch where the adapter can
  tell: in the statement that records a position (`store/postgres`,
  `store/sqlite`), or when a notice of it reaches the process (the
  default adapter, whose statements that record return nothing), and at
  the latest when the batch is done. The reactions done by then stay
  recorded. `Paused` lists the paused reactors, for `Status`.
- Keep the steps of reactions (`Steps`): the ones recorded for a
  reactor's reaction to an event, by the reactor's name (not a
  partition's), the event's position and the step's name (of at most
  `store.MaxStepName` characters, which urdr checks), each with the
  full name of its result's message and the result. Record one in a
  transaction of the adapter's own, leaving one that is recorded as it
  is and returning it, so that of the processes recording a step at once
  the first one's stays (`RecordStep`: one statement when no other
  process recorded it). Forget an event's steps of a reactor in a
  transaction given (`ForgetSteps`), the reactor's: the one that records
  its position past the event, or that forgets a skip. `Delete` deletes
  the steps of the stream's events, and `RetryReaction` those of a
  deleted stream's event that it only forgets. Nothing else forgets
  steps: not a skip, a pause, a `Seed` or a failure.
- Move a reactor onto its partitions' names (`Seed`), from the earliest
  position of the names it had; or, when it is asked to start a reactor
  nothing is recorded for at the new events only (`WithNewEventsOnly`),
  record each name at the last event a follower could read at that
  moment, in the order followers read (PostgreSQL: the last event of the
  transactions older than every running one), so that an event that
  commits later, or is still held back, is after it. The names are
  recorded with it, so that the first call for a reactor decides.
  `SeedNew` does only that: it starts a reactor nothing is recorded for
  as `Seed` does, and leaves any other as it is, moving nothing and
  forgetting no failure. `App.Migrate` calls it, since the processes of
  the deployment before may still run the reactor under the names
  recorded; `Run` calls `Seed`.
- Record operators' requests, announcing each; claim pending ones for
  the names a process runs, exclusively and for a while, as scheduled
  commands are claimed; extend, finish and cancel them; report a request
  no process claimed within `store.RequestExpiry` as expired, by the
  clock the adapter keeps; purge old finished ones.
- Record the registry entries `Run` gives, a row for each kind, name and
  digest, updating when one was last seen; return them all without their
  data, by kind, name and when first seen, and the data of those asked
  for.
- Count the events stored since a time, by stream type, case and bucket
  of their time, among a bounded number of the latest events (reading
  them by position), saying whether that bound left some out, with the
  latest event's position (`Activity`).

A stored command outcome's `Rejection` is a binary `google.rpc.Status`
(code, message and `Any` details), or empty for success. Adapters preserve
those bytes; replay does not need the detail message types registered.
`Migrate` converts existing code/message outcomes to this format in the
same transaction, preserving command IDs and their original outcomes.

### Testing an adapter

Package `store/storetest` holds the contract's tests, as `testing/fstest`
holds a file system's. An adapter's tests run them on its database:

```go
func TestStore(t *testing.T) {
	storetest.TestStore(t, func(t *testing.T) storetest.Harness {
		pool := postgrestest.Pool(t)
		return storetest.Harness{
			Open: func() store.Store { return postgres.New(pool) },
			OpenWith: func(signal coord.Signal, leases coord.Leases) store.Store {
				var opts []postgres.Option
				if signal != nil {
					opts = append(opts, postgres.WithSignal(signal))
				}
				if leases != nil {
					opts = append(opts, postgres.WithLeases(leases))
				}
				return postgres.New(pool, opts...)
			},
			Lapse: func() { /* make the claims in the tables run out */ },
		}
	})
}
```

The function returns a `Harness` on an empty database of the test's own
each time it is called, and `Open` opens it as another process would.
The subtests run in parallel after `TestStore` has returned, so what the
function opens is released with `t.Cleanup`, not with a `defer` in the
test that calls `TestStore` (the same holds for `coordtest.TestSignal`,
`coordtest.TestLeases` and `publishtest.TestPublisher`). `OpenWith` is for
an adapter that takes a Signal and Leases (a nil one leaves its own),
`Lapse` makes the claims on scheduled commands and requests run out,
since the contract has no clock to turn, and `OneProcess` says that the
adapter is for one process (`store/sqlite`); the tests that need what is
not given are skipped. `TestStore` runs one subtest for each thing the
contract says, grouped by component
(`go test -run 'TestStore/Timers/TheLastTimerChangeWins'`): versions that
are compared and set and concurrent appends of which one wins, command
outcomes recorded once, a `Delete` after which no append in progress
leaves an event, the log's order, a late commit that is not passed
over, positions that move only forward, failures, retries and skips,
a reaction's steps of which the first recorded stays, also when several
are recorded at once, and which are forgotten with the reactor's
position or not at all, kept for a skipped event until its retry
forgets them, and deleted with their stream, a
paused reactor that reads nothing until it is resumed, in any process,
stops a batch it was reacting to, also when another process paused it
and under a lease, and has no failure recorded, a skip that takes turns
with a pause of its reactor, a new reactor seeded at the new events
only and one seeded before left where it was, a reactor that is
recorded left as it is by `SeedNew`, the
version of a projection's tables passed with its events as the round's
transaction sees it, also while the projection is reset, a rebuild that
is seen whole or not at all, claims on scheduled commands
and requests taken once, the last change to a timer winning, notices,
and, with `OpenWith`, that the adapter uses a Signal and Leases that work
(`coordtest.Hub`: a notice the Signal brings is told of as that notice,
what a store changes is published to it, and processes that all listen
append to one log under the shared Leases, and when every lease is lost),
and that a Signal that loses every notice, Leases that every process
holds and Leases that fail only delay. `store/postgres`, `store/sql`
(with PostgreSQL's dialect), `store/mysql` and `store/sqlite` run it,
beside the tests of what only each does.

The `urdr` package's tests (`tests/`) run on one adapter, PostgreSQL's:
they test what urdr does with a store that keeps the contract, so
behaviour that depends on the database is tested in `storetest` or in
the adapter's package. The crash tests (`tests/crash_test.go`) are the
exception, and kill a process on every adapter.

### Signal and leases

Two parts of an adapter work outside its database's transactions, and an
adapter may take either from another service: `postgres`, `mysql` and
`store/sql` do (`WithSignal`, `WithLeases`), `sqlite`, for one process,
does not. Their contract is the package `coord`, apart from `store`,
since what implements it is not a database that holds events
(`coord/redis` is Redis). The rule for both is the same: correctness
comes only from the transactions of the database that holds the events.
These parts make things sooner or spare work, and when they fail, lose
something or disagree, things get slower and are never wrong.

`coord.Signal` carries `coord.Notice`s between processes:

```go
type Signal interface {
	Publish(ctx context.Context, notices ...Notice) error
	Listen(ctx context.Context, notify func(Notice)) error
}
```

- The adapter publishes what a transaction changed after it commits,
  from another goroutine, the notices of the commits made while one
  `Publish` runs going together in the next, each kind once. A
  `Publish` is given a second; an error, or no answer by then, loses
  those notices and is logged at debug level.
- `Publish` reaches the `Listen` calls of every process, the
  publisher's too: with a Signal given, the adapter tells its own
  process nothing by itself.
- `Listen` calls `notify` with `NoticeListening` once what is published
  from then on reaches it, then with each notice, and no more once it
  has returned; once its context ends it returns the context's error,
  as an adapter's own `Listen` does. The adapter's own `Listen` says it is
  listening only then, so that a change made after its `NoticeListening`
  is told of at once; it waits a second at most, and has its looks at the
  database until the Signal listens. A later `NoticeListening` (the Signal
  listening again) is passed on as "anything may have changed". When the
  Signal's `Listen` returns an error the adapter logs one warning, goes on
  polling, and calls it again every second; a Signal that can listen again
  by itself may go on instead (`coord/redis`'s does, to keep telling the
  process of its own changes meanwhile).
- A notice may be lost, repeated or late. The kinds are `NoticeEvents`,
  `NoticeAdvanced`, `NoticeScheduled`, `NoticeResumed`,
  `NoticeRequested`, and `NoticeCommitted` (a transaction that appended
  committed, for an adapter that numbers events afterwards; an adapter's
  own `Listen` does not pass it on). `Notice.String` and `ParseNotice`
  give the names a Signal sends, so that processes of different versions
  understand each other; a name a process does not know, it ignores.

`coord.Leases` gives the work a name stands for to one process at a
time, as well as it can:

```go
type Leases interface {
	TryAcquire(ctx context.Context, name string) (Lease, bool, error)
}
type Lease interface {
	Lost() <-chan struct{}
	Release(ctx context.Context) error
}
```

- The names are `urdr:follower:<reactor or partition>` and, on the
  default adapter, `urdr:sequencer`.
- An adapter takes Leases only where two holders at once are harmless:
  what the work records is recorded compare-and-set in the database, so
  the second holder's transaction finds the position moved and rolls
  back. `postgres` and `store/sql` both record a reactor's position that
  way, from the place its events were read after; `RetryReaction`
  forgets the skipped event in the transaction of its write and the
  second finds nothing to forget.
- `TryAcquire` takes a lease only if it is free. An adapter that waits
  for one (a reactor, for the lease another process's reactor holds)
  calls it again and again, 2 ms apart at first and then every 100 ms,
  so a lease that is released or runs out need tell no one. What an
  operator asked for (`SkipReaction`, `RetryReaction`) waits so for a
  second, then takes the database's lock instead: a busy reactor
  releases its lease and takes it again at once, and the position is
  recorded compare-and-set either way.
- `Release` gives up only the holder's own lease, never one acquired
  since; `Lost` is closed once the lease may no longer be the holder's,
  before it runs out by itself. A reactor is passed no more of the
  events it read once its lease is lost; the default adapter's
  sequencer stops.
- When `TryAcquire` returns an error, or nothing within a second, the
  adapter logs one warning, takes its database's lock instead, and asks
  the Leases again after 5 s.
- What is correct only by exclusion is not leased: a projection's batch
  runs under its transaction's lock (PostgreSQL: an advisory lock of the
  transaction; default adapter: the row of `urdr_projections`), and a
  rebuild and `Migrate` hold the database's locks.

On PostgreSQL a reactor's own lease is an advisory lock of its session,
which `ReportFailure` and `SkipReaction` wait for in their
transactions. With Leases given there is no such lock while it reacts,
so the transaction that records a reaction takes the advisory lock
itself, before it writes. With nothing else to write, recording is then
two statements rather than one, the lock and the position, sent together
and answered together in one round trip, in the transaction PostgreSQL
gives statements that arrive so. The lock is a statement of its own
because a statement sees the database as it was when it began: taken
inside the position's statement, it would be waited for without seeing
the failure its holder then records.

`store/postgres` has a second advisory lock, of the reactor whatever its
partitions (named by the hash of `urdr:reactor:<reactor>`), which is
what a pause and what is recorded for the reactor's partitions take
turns on. `Pause` and `Seed`
(and `SeedNew`) take it alone, for their transaction. `ReportFailure`
for a reactor's partition and `SkipReaction` share it with each other:
each takes the partition's lock first, then the reactor's, and only
then reads whether the reactor is paused, or the failure, in a statement
of its own, which sees a pause that the lock waited for. So a failure
is recorded, or an event skipped, before the pause, which forgets the
failure, or after it committed, and then nothing is recorded or
skipped. `Pause` and `Seed` take no partition's lock, so they do not
wait for a reaction in progress, and no two of these wait for each
other in a circle; they wait only for the transactions that share the
lock, which are short and rare (a failing partition records its
failure about once a minute).

A projection's round sends its first statements together in the same
way on PostgreSQL: the transaction's advisory lock, the version of the
projection's tables (for one with `WithSchema` or `WithVersion`) and
the read of the events, in one round trip rather than three. They stay
statements of their own, so the reads begin once the lock is held and
see what the process that held it before recorded: its position and,
after a rebuild, the version. The statements the handlers queued go
the same way, together with the compare-and-set of the position, in
the round's transaction: a statement that fails, or a position another
process moved meanwhile, rolls the round back with none of them
applied, and a statement's error names the projection and the event
that queued it. When every handler of the projection queues its
statements (no `OnTx`), `store/postgres` runs the round on a native pgx
connection in two round trips: `BEGIN`, the advisory lock, the optional
version check and the read in the first batch, and the handlers'
statements, `urdr_set_follower` (which raises SQLSTATE `UR004` when
another process moved the position so a pipelined `COMMIT` does not
apply) and `COMMIT` in the second. With an `OnTx` handler, the round
opens a `database/sql` transaction and runs `OnTx`'s statements one at
a time. On the
default adapter the statement that reads the events returns the version
with them, after the one that locks the projection's row; `store/sqlite`
reads it in a statement of its own, which is no round trip there. The
application checks the version before the handlers run, so a process
with another version of the projection than the database's still
applies nothing.

A command's append on PostgreSQL is one statement besides its inline
projections': a call of `urdr_append` (or its scalar fast paths
`urdr_append_one` and `urdr_append_one_key` when appending one event to
one stream), a
PL/pgSQL function `Migrate` creates, which reserves the outcome under
the command's id, checks that none of the command's streams was
deleted, those it appends nothing to too, and inserts the events. It
fails, so that nothing after it in the transaction applies, with
SQLSTATE `UR002` for an id already recorded, `UR001` for a deleted
stream, and a unique violation of `urdr_events_stream_version` for a
stream that moved on; `Append` returns them as `ErrDuplicateCommand`,
`ErrDeleted` and `ErrVersionConflict`. It reads nothing back: the
process reserves the events' positions beforehand from the identity
sequence of `urdr_events.position`, a block at a time (from 8 up to
4096, larger while appends use a block up within a second), and gives
them in the order of the command's streams and events, and the time the
events were recorded is the process's clock. So positions skip the
numbers a process reserved and did not use, and the processes' events
interleave out of the positions' order, which readers do not count on:
they read in transaction id order. A role that appends without owning
urdr's tables needs `USAGE` on that sequence
(`pg_get_serial_sequence('urdr_events', 'position')`). The append takes no lock: the events
are inserted in the order of their streams, so two commands on the same
streams wait for each other's versions without a deadlock, and `Delete`
records the stream deleted before it waits for the transactions
running, each of which took its transaction id before it checked for
deleted streams. Its transaction is `READ COMMITTED`, so that the check
sees what committed after the transaction took its id. Loading a
snapshotted stream (`LoadFromSnapshot`) reads the latest snapshot and
the events after it in one statement (one round trip).

When the inline projections' statements are all queued (no `Tx`), the
append sends `urdr_append`'s call and the statements as one pipeline on
a connection of the pool, ending in one `Sync`: they run in the implicit
transaction PostgreSQL gives the statements before a `Sync`, which a
failing one rolls back, and are answered together, so the command is
one round trip (pgx prepares the append call and fixed inline statements
explicitly once per connection so a version conflict or duplicate
command does not invalidate them). A statement's error is the statement's,
naming its projection, also when pgx could not prepare it or encode its
arguments. The implicit transaction is of the sessions' default level:
`urdr_append` refuses one that is not `READ COMMITTED` with `UR003`, and
the store then sends the append again in a `READ COMMITTED` transaction
and every later one that way. With `Tx` (an `OnTx` handler of the
command's stream types, or `ExecuteWith`), the append runs in a
transaction begun with `BEGIN ... READ COMMITTED`: `urdr_append`'s call,
the statements one at a time, `Tx`, `COMMIT`. Either way the events are
announced once it committed.

Tests: package `coord/coordtest` tests a Signal and Leases, the
adapters' own or another service's: `coordtest.TestSignal(t,
makeSignals)` takes two Signals of two processes on one service and
checks that a notice published reaches every process (a Signal may
repeat one or say again that it is listening, so the others are passed
over), that every notice is carried, and that `Listen` ends with its
context, returning the context's error, and tells nothing afterwards;
`coordtest.TestLeases(t, makeLeases)` that a lease is one holder's until
it is released. `coord/redis`'s tests run both against a Redis server, and
its own against a server that accepts connections and never answers;
`store/postgres` runs `TestSignal` on its `NOTIFY`. The package also has a
Signal and Leases that work, in the test's memory (`Hub`, which passes
both tests itself), and the ones that fail: `LostSignal` loses every
notice, `DownSignal` and `DownLeases` fail with `ErrDown`, `SharedLeases`
gives every process every lease, `HeldLeases` are never free, and
`RevokedLeases` gives a lease that is lost when the test says (`Revoke`);
the zero value of each is ready to use. `storetest` gives them to each
adapter that takes them and has two stores that both hold a reactor's
lease react to the same events at once, alone and against `ReportFailure`,
`SkipReaction` and `Seed`; `tests/components_test.go` runs the application
with them.

### The default adapter

`store/sql` implements the whole contract in portable SQL, for any
SQL database with concurrent writers, row locks (`FOR UPDATE`, `FOR
SHARE`, `SKIP LOCKED`, `NOWAIT`), lateral joins and transactions at READ
COMMITTED:

```go
import urdrsql "github.com/mashiro/urdr/store/sql" // beside database/sql

s := urdrsql.New(db, dialect) // db is a *sql.DB
app := urdr.New(s)
```

The `postgres` and `sqlite` adapters are written for their databases and
are the faster ones there; `postgres.Dialect` exists so that the default
adapter is tested on a second database (`urdrsql.New(db,
postgres.Dialect)` with pgx's `database/sql` driver), and `mysql` is the
default adapter with MySQL's dialect:

```go
s, err := mysql.Open("user:password@tcp(127.0.0.1:3306)/app")
```

`mysql.Open` and `mysql.Connector` set what the adapter needs of a
connection, whatever the data source name says of it, and the
application's own statements on those connections run with the same:

| Setting | Why |
| --- | --- |
| `transaction_isolation = READ-COMMITTED` | The locks the adapter takes are written for it |
| `time_zone = '+00:00'`, and the driver's `loc` UTC | The database's clock is read as a Unix time, which MySQL converts from the session's zone: in a zone with daylight saving time the hour that comes twice would read an hour ahead, and timers would run early |
| `sql_mode` with `STRICT_ALL_TABLES` added (to the server's, or to the one the name gives: one mode, `sql_mode=TRADITIONAL`, or a quoted list, `sql_mode='ANSI,TRADITIONAL'`; `Connector` fails on anything else) | A value longer than its column is refused (error 1406), not cut: two stream ids with the same first 512 characters would otherwise be one stream |
| `clientFoundRows` off | A statement that changes nothing reports no row, which is how a follower's place tells that another process moved it first |
| `interpolateParams`, `multiStatements` | One round trip for each statement; a projection's `WithSchema` may hold several statements |

`Migrate` refuses connections opened otherwise (`mysql.New` on a
`*sql.DB` of the application's) whose isolation level, time zone,
`sql_mode`, character set (`utf8mb4`) or row count is not that. The
account needs `CREATE` and `DROP` on databases named `urdr_rebuild_%`
beside the application's (below). Every table of urdr's has a primary
key, so `Migrate` runs with `sql_require_primary_key` on.

Names, ids and keys are `VARCHAR` columns on MySQL, sized so that their
indexes fit InnoDB's 3072 bytes (768 characters of `utf8mb4`). A longer
value fails the statement that stores it: the command, the reaction or
the registration returns the database's error.

| Value | Most characters |
| --- | --- |
| A stream's type | 128 |
| A stream's id | 512 |
| A projection's or reactor's name, with `#` and the partition's number for a reactor in partitions | 255 |
| A command id (`WithCommandID`, `ExecuteWith`'s id, a scheduled command's id) | 764 (768 with the `app/` urdr puts before it) |
| A reactor's timer: the reactor's name, the command's full name and the timer's id together | 766 (768 with the two `/` between them) |
| A step's name (`urdr.Step`) | 500, on every adapter: urdr refuses a longer one before the step runs |
| A command's or event union's full name, or that of a step's result | 512 |
| An event's case name, a trace context | 255 |
| A snapshot's state version (`SnapshotEvery`) | 64 |
| A correlation id, an actor | 65,535 bytes |

The ids urdr makes itself fit when the names do: a reaction's command
id is `reaction/`, the reactor's name, the event's position and a
counter (at most 255 + 50 characters), and a run id is a short random
one.

A `Dialect` is the little that differs between databases: placeholders
(`Rebind`), urdr's tables (`Schema`, with times as Unix microseconds,
keys compared byte by byte, and a primary key on each), whether DDL is
transactional, the server's
clock (`Now`), an insert that leaves an existing row (`InsertIgnore`), one
that replaces it (`Upsert`), an insert that returns the new row's
position (`Insert`), which errors are a unique violation, transient, or a
deadlock that rolled the transaction back, session locks (`Lock`,
`TryLock`, `Unlock`), and a limit on how long a session may wait for its
client's next statement before the database ends it (`Guard`, `Unguard`:
MySQL's `wait_timeout`, PostgreSQL's `idle_in_transaction_session_timeout`
and `idle_session_timeout`). The adapter imports no driver.

How it keeps the contract:

- **The log's order.** An event's position is its row's auto-incremented
  id, which transactions commit out of order, so events are read by a
  second number, `seq`, given after they commit. A sequencer, in a
  transaction that holds the one row of `urdr_log` `FOR UPDATE`, numbers
  the committed events that have none, in position order, up to 1000 at a
  time; projections, reactors and subscriptions read `WHERE seq > ? ORDER
  BY seq` and record the seq they reached. An event that commits late gets
  a later seq, so it is read later and never skipped, and a long
  transaction holds nothing back (`held` is false except after a position
  whose event has no seq yet). `Reached` and `Await` compare seqs, so an
  event not yet numbered is not reached. The positions clients see are
  still the ids: the log's order is not the positions' order.
- **Who sequences.** The process that holds the sequencer's lease (a
  session lock, or one of the store's Leases; one of those running
  `Listen`, that is `App.Run`) sequences whenever one of its own
  transactions appended, and looks every 50 ms for the others', or at
  once when the store's Signal tells it of another process's commit
  (`NoticeCommitted`). A process that does not hold it and whose events have no seq
  250 ms after they committed (`WithSequenceAfter`) sequences them
  itself, and one that does not listen at all (a test, a one-shot tool)
  does so before `Append` returns. The lease only saves work: the row lock
  is what keeps two sequencers apart. The sequencer looks on the
  connection that holds the session lock, for 5 s at most: when that connection
  hangs (the network dropped without closing it), the process gives it
  up and sequences its own events as one that does not hold the lock,
  and from a second after the sequencer's last round its transactions
  stop leaving their events to it. Each batch of 1000 has 10 s, and the
  sequencer has come round after each, so catching up with many events
  is one pass.
- **A sequencer that went away.** The transaction that numbers events
  holds the row every sequencer waits for, so a process that vanishes in
  the middle of one without its connection being closed (its machine
  stopped, the network dropped) would keep every event from being
  numbered until the server noticed, which by default takes hours. The
  process therefore sequences on a connection whose session the database
  ends after 20 s without a statement (`Dialect.Guard`), which rolls the
  transaction back and frees the row. A process that listens keeps that
  connection for a second after a round, so a busy one sets the limit
  once, and then gives it back to the pool with the limit it had. The sessions that
  hold the sequencer's lock and the lock of a projection's rebuilds have
  the same limit; the limit of a session that already has a shorter one
  is left alone. OPERATIONS.md §1 says what other sessions hold when
  their client vanishes.
- **Finding the events to number.** The sequencer reads positions above a
  low watermark, not every row without a seq. The watermark moves up only
  to a position below which no transaction can still commit: each
  appending transaction holds the newest row of `urdr_barrier` `FOR
  SHARE`; moving the bound reads the highest position, adds a row for new
  transactions to hold, and waits (`FOR UPDATE`) for the older rows'
  holders to end. It locks and deletes those rows one by one, each by
  its key: a statement over a range of them would, on InnoDB, also ask
  for the row after the range, the one new transactions hold, and they
  would queue behind it. So a transaction that appends and stays open
  delays the watermark, never another append. `Delete` and `Replay` hold
  appends back the same way, with a row that tells them to wait.
- **Positions of followers.** A projection's batch runs in one
  transaction that locks its row of `urdr_projections`; the row moves by
  compare-and-set from the seq its events were read after, in the
  transaction of its writes. A reactor holds its lease (a session lock,
  or one of the store's Leases) while it reacts, with no transaction
  open, and records its place by the same compare-and-set: the lease
  spares another process the same side effects, and if it is lost (the
  connection drops, the lease runs out), the process whose place moved
  under it writes nothing. Nothing is correct because of a lock held
  outside a transaction, or because of a clock.
- **Pausing.** The reactor's row of `urdr_reactors` is what a pause and
  what is recorded for the reactor's partitions take turns on: `Pause`
  locks it `FOR UPDATE`, and `ReportFailure` and `SkipReaction` `FOR
  SHARE`, each before any follower's row, as `Seed` does. So a failure
  is recorded before the pause, which forgets it, or looks for the pause
  after it committed and records nothing; and an event is skipped before
  the pause, or not at all, the failure being forgotten. `Pause` and
  `Seed` wait for the transactions that share the row, which are short
  and rare: a failing partition records its failure about once a
  minute. `Pause` deletes the failures by their names, the
  table's key, having read them without locking: a statement that
  deleted them by the names' beginning would lock on InnoDB every row
  it reads. The statement that records a reactor's position returns no
  row, so a batch is stopped by the notice of the pause instead: the
  process's own, the store's Signal's, or the counter of pauses the
  process reads every 100 ms. `NoticeListening` counts as one, since a
  notice may have been lost before it.
- **Announcing.** A process announces its own changes to its `Listen`
  once they commit, and events once they are sequenced; it finds other
  processes' changes by reading a few values every 100 ms (the log's
  head, the followers' places, the next due command, the last request, a
  counter of resumes, skips and pauses). So another process's projection or `Await` sees a
  change up to about 100 ms later than with PostgreSQL's `NOTIFY`. With
  a Signal (`WithSignal`) the changes also go through it to the other
  processes, at most one publish every 5 ms, the reads every 100 ms go
  on, and what they find twice is announced twice.
- **Listing streams.** `urdr_events.first_id`, a column the database
  computes, is the stream's id on the stream's first event and `NULL` on
  the others, and is indexed after the stream's type (MySQL has no index
  of some rows only). `Streams` reads that index for the ids, and for
  each stream the last entry of its versions' index: a row or two for
  each stream listed, whatever its events.
- **Rebuilding where DDL commits** (a `Dialect` that is a `Rebuilder`:
  MySQL). `Reset` and `Replay` given a projection's tables build them in
  a shadow, on a connection whose default database it is, so that the
  projection's unqualified statements write there: on MySQL a database
  named `urdr_rebuild_`, a digest of the application's database's name,
  `_`, a digest of the projection's, `_` and a number of the rebuild's
  own (`mysql.RebuildPrefix` is the name up to and including the `_`
  after the first digest). Each rebuild has its own database, which it drops when
  it ends, and drops first the ones earlier rebuilds of the projection
  left: a rebuild that lost its lock never touches the database of the
  one that took it. Then, on the connection that holds the session lock
  of the projection's rebuilds, which is kept in use while the tables
  are built so that nothing closes it for being idle: a row of
  `urdr_rebuilds` records what changes with the tables (the version,
  whether the projection starts over), after which the projection does
  not advance; the transactions that were advancing it are waited for,
  so that no batch is written into the new tables and then read again;
  one `RENAME TABLE` puts every table in place together with a mark
  table; and a transaction makes the recorded changes and deletes the
  row. The row is deleted only by a session that holds the lock, after
  looking for the mark, never because the rename returned an error: the
  server may finish a rename whose client gave up. The rename is
  therefore not cancelled with the caller's context; it waits at most
  30 s for the transactions using the old tables (`lock_wait_timeout`),
  the caller waits for the server's answer for up to 60 s,
  and since the session that renames is the one that holds the lock,
  the lock is free only once the rename has happened or cannot happen
  any more. A rebuild whose lock connection was lost puts nothing in
  place. A process that stops before the rename leaves the old tables,
  and one that stops after it leaves the row and the mark: the next
  process to advance the projection, to read its version, or to retry or
  skip an event of it, finishes it (OPERATIONS.md §1). The projection
  does not advance in between, and `Retry`, `SkipFailed` and a failure
  being recorded wait for a rebuild in progress as `Advance` does. A
  rebuild whose last transaction committed while its connection failed
  finds its row gone and its mark there, and reports that it is done; a
  mark that could not be removed goes with the next `Migrate`.

What follows from building in another database, on MySQL:

- While a projection's tables are rebuilt, its handlers and its
  `WithSchema` see only its own tables: a handler that reads another
  table of the application's must name it with its database, and the
  projection's tables can have no triggers, and no foreign keys to or
  from tables outside the projection.
- A `WithReset` function, which names no tables, runs in one
  transaction in the application's database: it must not run DDL
  (`TRUNCATE` is DDL on MySQL; use `DELETE`).
- DDL in `Migrate`'s own function (`App.Migrate`'s migrations) is not
  rolled back when a later statement fails: write it to run again
  (`IF NOT EXISTS`).
- Positions and `seq` are assigned on one primary: group replication
  with several writers is not supported.

