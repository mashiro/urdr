# urdr — Developer API

The Go API an application developer uses, designed from [SPEC.md](SPEC.md).
The example application in [examples/cart](../examples/cart) exercises the
main features end to end.

**Starting an application**: `urdr new <dir>` (`go run
github.com/mashiro/urdr/cmd/urdr@latest new <dir>`) writes a Go module
(`--module`, the directory's name by default) with a task service on
PostgreSQL: commands with ids and expected versions, a query from stream
state, a task list with keyset pagination,
a View, handler tests and HTTP
tests on `postgrestest.Open(t)`, and a server that [`urdr.Run`](#10-the-application--testing)
configures from environment variables and `.env`. It
writes the buf workspace (§3) with urdr's protos in `third_party/proto`,
`mise.toml` pinning Go, buf and golangci-lint, `.golangci.yml` enabling
the `exhaustive` linter (§11), a README, and an `AGENTS.md` (with
`CLAUDE.md`). [examples/starter](../examples/starter) is what it writes,
with the generated code.

Design rules:

- **Types guard everything generics can carry**: no reflection, no naming
  conventions, no `proto.Message` or `any` in what an application calls.
  Compile-time guarantees are listed in §11.
- **Each stream type's events are one closed union**: a proto message with
  a `oneof`. Returning another stream's event or handling one in `Apply`
  is a compile error; missing a case in a `switch` is reported by the
  `exhaustive` linter.
- **Go's Opaque protobuf API** (`default_api_level=API_OPAQUE`):
  `X_builder{...}.Build()`, getters, and `Which…()` case constants. Proto
  files stay plain `proto3`.
- **Application storage**: use typed events to maintain your own indexes.
  urdr manages delivery progress. The handler owns persistence and receipts.
- **Storage**. Each App runs on one Cell with a sharded event log. Preserve
  each source-scoped position and command token as an opaque string.

## 1. Proto

Commands, responses, events, and query messages are defined in `.proto`.
Each stream type's events live in one message with a `oneof`. Every RPC
has its own request and response messages, as Buf's standard lint expects.
A command's response carries `version` and `token` (a string that names the
events the command wrote) for queries to wait on (§5).

```proto
syntax = "proto3";
package cart.v1;

import "urdr/v1/options.proto";

service CartService {
  rpc CreateCart(CreateCartRequest) returns (CreateCartResponse) {
    option (urdr.v1.command) = true;
  }
  rpc AddItem(AddItemRequest) returns (AddItemResponse) {
    option (urdr.v1.command) = true;
  }
  rpc RemoveItem(RemoveItemRequest) returns (RemoveItemResponse) {
    option (urdr.v1.command) = true;
  }
  rpc GetCart(GetCartRequest) returns (GetCartResponse) {
    option (urdr.v1.query) = true;
  }
  rpc GetTotals(GetTotalsRequest) returns (GetTotalsResponse);
  rpc GetSkuTotals(GetSkuTotalsRequest) returns (GetSkuTotalsResponse) {
    option (urdr.v1.query) = true;
  }
  rpc ListCarts(ListCartsRequest) returns (ListCartsResponse);
}

message CreateCartRequest  { string cart_id = 1 [(urdr.v1.stream).new = true]; string command_id = 2 [(urdr.v1.command_id) = true]; urdr.v1.Resend resend = 3; }
message AddItemRequest     { string cart_id = 1 [(urdr.v1.stream) = {}]; string command_id = 2 [(urdr.v1.command_id) = true]; string sku = 3; int32 quantity = 4; urdr.v1.Resend resend = 5; }
message RemoveItemRequest  { string cart_id = 1 [(urdr.v1.stream) = {}]; string command_id = 2 [(urdr.v1.command_id) = true]; uint64 expected_version = 3 [(urdr.v1.expected_version) = true]; string sku = 4; urdr.v1.Resend resend = 5; }
message CreateCartResponse { string cart_id = 1 [(urdr.v1.stream) = {}]; uint64 version = 2 [(urdr.v1.version) = true]; string token = 3 [(urdr.v1.token) = true]; urdr.v1.Decision decision = 4; }
message AddItemResponse    { uint64 version = 1 [(urdr.v1.version) = true]; string token = 2 [(urdr.v1.token) = true]; urdr.v1.Decision decision = 3; }
message RemoveItemResponse { uint64 version = 1 [(urdr.v1.version) = true]; string token = 2 [(urdr.v1.token) = true]; urdr.v1.Decision decision = 3; }

message CartEvent {
  option (urdr.v1.events).stream_type = "cart";
  oneof event {
    ItemAdded   item_added   = 1;
    ItemRemoved item_removed = 2;
    Created     created      = 3;
  }
}
message Created     {}
message ItemAdded   { string sku = 1; int32 quantity = 2; }
message ItemRemoved { string sku = 1; int32 quantity = 2; }

message GetCartRequest    { string cart_id = 1 [(urdr.v1.stream).existing = true]; }
message GetCartResponse   { uint64 version = 1 [(urdr.v1.version) = true]; map<string, int32> lines = 2; }
message GetTotalsRequest  { string cart_id = 1; }
message GetTotalsResponse { int32 items = 1; }
message GetSkuTotalsRequest { string after = 1 [(urdr.v1.after) = true]; string sku = 2; }
message GetSkuTotalsResponse { int64 items = 1; }
message CartSummary       { string cart_id = 1; int32 lines = 2; int32 items = 3; }
```

A command with a `command_id` has a `urdr.v1.Resend` in its request and a
`urdr.v1.Decision` in its response, from `urdr/v1/decision.proto`. Give the
fields any name. The generated client and `Respond` fill them in, see
[Sending a command again](#sending-a-command-again).

`GetTotals` reads the current cart state, even when workers are down.
An empty cart returns zero.
`GetSkuTotals` counts units of a SKU across carts. The generated query
waits for the command in `after` when provided. Other shards may still
have work to do.

## 2. State, decisions, evolution

The state is a plain Go value type. Its `Apply` method folds one event
into the next state; command handlers decide events from the state.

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
	case cartv1.CartEvent_Created_case:
	}
	return c
}

func (c Cart) AddItem(_ context.Context, cmd *cartv1.AddItemRequest) ([]*cartv1.CartEvent, error) {
	return urdr.Events(cartv1.ItemAdded_builder{Sku: cmd.GetSku(), Quantity: cmd.GetQuantity()}.CartEvent()), nil
}

func (c Cart) RemoveItem(_ context.Context, cmd *cartv1.RemoveItemRequest) ([]*cartv1.CartEvent, error) {
	quantity, ok := c.Lines[cmd.GetSku()]
	if !ok {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "item not in cart")
	}
	return urdr.Events(cartv1.ItemRemoved_builder{Sku: cmd.GetSku(), Quantity: quantity}.CartEvent()), nil
}
```

`ItemAdded_builder{...}.CartEvent()` builds the event and wraps it in the
union; `protoc-gen-urdr` (§3) writes it on each event's builder and on the
event pointer (`(*ItemAdded).CartEvent()`) for unions marked
`(urdr.v1.events)`. Wrapping a nil event panics.

Contracts in `urdr`:

```go
// S is a stream's state; its zero value is the state of an empty stream.
// E is the stream type's event union.
type State[S any, E proto.Message] interface {
	Apply(event E) S
}

// Decide decides events from the state and command without calling external services.
type Decide[S State[S, E], E, C proto.Message] func(state S, ctx context.Context, cmd C) ([]E, error)

// Events returns a slice of events.
func Events[E proto.Message](events ...E) []E
```

Errors from a handler:

- A `*connect.Error` with a decision code (`FailedPrecondition`,
  `NotFound`, `AlreadyExists`, `InvalidArgument`, `PermissionDenied`,
  `ResourceExhausted`, etc.) is the command's recorded rejection, replayed
  under the command's `command_id`.
- `Internal`, `Unknown`, `Aborted`, `Unavailable`, `Canceled`, and
  `DeadlineExceeded` are operational errors, not decisions, and are not
  recorded under `command_id`.
- After the Cell was restored from a backup, every command of an App that was
  opened before fails with `Aborted`, and `urdr.BeforeRestore(err)` is true. So
  does a command that a handler sends for an event from before through a later
  App, if that App can tell where it comes from. Open the App again, and read
  again what the command depends on before you repeat it. [Old processes and
  their work](OPERATIONS.md#old-processes-and-their-work) lists what an App
  cannot tell.
- Any other error reaches the client as `Internal` (keeping the original
  as cause for logs and traces) and is not recorded.
- Returning `(nil, nil)` is a valid no-op that succeeds without appending
  an event.

**The time and the stream's ID**: a handler reads the time with
`urdr.Now(ctx)`, not `time.Now()`, so that a test can set it. It stays the same
when the handler runs again after a conflict. `urdr.StreamID(ctx)` is the ID of
the stream, also one made for an empty ID. The authorization check and `Load`
get the same values.

```go
func (o Order) Pay(ctx context.Context, cmd *orderv1.PayRequest) ([]*orderv1.OrderEvent, error) {
	if urdr.Now(ctx).After(o.PaymentDue) {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "the payment is overdue")
	}
	// ...
}

urdrtest.Decide(t, Order.Pay, given, pay, urdrtest.WithNow(tomorrow)).
	ThenRejected(connect.CodeFailedPrecondition)
```

**Loading external input (`Load` / `DecideWith`)**: when a decision needs
data from outside the stream (an index, another stream's `StateAt`, a
remote service), load it once in a `Load` function before deciding:

```go
type Load[C proto.Message, I any] func(ctx context.Context, cmd C) (I, error)
type DecideWith[S State[S, E], E, C proto.Message, I any] func(state S, ctx context.Context, cmd C, in I) ([]E, error)
```

`Load` runs once per execution, not on retries of optimistic concurrency
conflicts on a stream. It runs again only when it read
[rows of a list](#deciding-on-a-list) that have changed since. Whatever else
the same `Load` does is then repeated, such as a call of a remote service. A command that is sent again with its `command_id` is authorized
and then answered from its record, without `Load` or the handler. Two copies
of a request that run at the same time may both be loaded and decided before
one of them is recorded. So `Load` only reads, and a handler only decides.
An error from `Load` is no decision and is not recorded, whatever its code is.
A `*connect.Error` keeps its code, and any other error is returned as
`Unavailable`.

Stream IDs must be nonempty UTF-8 strings of at most 512 bytes without NUL.
Across both streams, one command may emit at most 256 events. Each encoded
`DecidedEvent` may occupy up to 64 KiB and their combined size may reach
1 MiB. All Cells reject larger decisions with `InvalidArgument` and report
the measured count or byte size and the limit. FoundationDB also checks
the stored record (including metadata and checksum) against 64 KiB and
the encoded decision against 1 MiB.

## 3. Wiring a command RPC

Register each stream type once with its state. `protoc-gen-urdr` writes the
function for a union marked with a `stream_type`:

```go
carts := cartv1.NewCartStream[Cart](app)
```

It calls `urdr.NewStream[Cart, *cartv1.CartEvent](app, "cart")`, which you
can use yourself, for example to store one union under two stream types.
The stream type is part of every stored event. Do not change it.

A command binds a stream, a stream ID accessor, and a `Decide` handler.
`urdr.Respond` turns it into a Connect RPC handler `urdr.Handler[C, R]`:

```go
addItem := urdr.NewCommand(carts, (*cartv1.AddItemRequest).GetCartId, Cart.AddItem,
	urdr.WithCommandID((*cartv1.AddItemRequest).GetCommandId, (*cartv1.AddItemRequest).SetCommandId))

addItemRPC := urdr.Respond(addItem, func(r urdr.Result[Cart]) *cartv1.AddItemResponse {
	return cartv1.AddItemResponse_builder{Version: r.Version, Token: r.Token}.Build()
})
```

`urdr.Result[S]` holds:

| Field | Meaning |
| --- | --- |
| `Type`, `ID` | The stream type and ID (first stream for `NewCommand2`) |
| `IDs` | All stream IDs in command order |
| `Version`, `Versions` | Stream version(s) after the command |
| `Token` | Opaque token for everything the command wrote; pass to `Await`, `AwaitQuery`, `Applied` or `AppliedQuery` |
| `State` | Post-command state `S` (`urdr.Both[A, B]` for `NewCommand2`) |
| `Decision` | The recorded decision. `Respond` puts it in the response's `urdr.v1.Decision` |

**Two-stream atomic commands (`NewCommand2` / `NewCommand2With`)**:
decides on two distinct streams of one App. A Cell verifies both
versions and commits the events and outcome in one transaction, even
when the streams belong to different shards. PostgreSQL locks shards
in ascending order. FoundationDB assigns both streams the same transaction
version with disjoint event ordinals.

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

`s.AID` and `s.BID` give the handler both stream IDs (including any IDs
generated by `WithNewID` and `WithNewSecondID`). On a Cell, the first stream owns the command ID.
A command sent again names the same ordered pair and returns both recorded
versions.
The token covers every event on both streams. See
[command tokens](#command-tokens).

**Command options**:

- `urdr.WithCommandID(get func(C) string, set func(C, string))`: deduplicates
  retries under an optional client-supplied command ID; replays accepted results
  and recorded rejections. The deterministic protobuf payload hash excludes the
  command-ID field. Reusing an ID with a different payload on the same
  first stream returns `InvalidArgument`. Always retry with the same ordered
  stream IDs. Generated bindings supply both accessors.
- `urdr.WithTargetRules[C](name string)`: names how the command derives its
  streams from a request. Generated bindings name the numbers of the
  request's stream fields. Give a name of your own when your function chooses
  the stream, and change it whenever that function could choose another one
  for a request that was already sent. Binding a command by hand panics
  without this option when the command has an ID and its request a
  `urdr.v1.Resend`. `Schedule` and `ScheduleAt` do not need it, because
  the release that runs the command chooses its streams.
- `urdr.WithExpectedVersion(func(C) uint64)`: rejects with `Aborted` (not
  recorded) when the stream's current version differs from a non-zero
  expected version. For `Send`/scheduled commands, returns
  `FailedPrecondition` (recorded).
- `urdr.WithNewID[C](urdr.NewID)`: generates a UUIDv7 stream ID when the
  request's stream ID is empty. A command ID makes that choice deterministic.
  The request the handler gets still has the empty ID. `urdr.StreamID(ctx)`
  returns the new one. `Result.ID` has it too, for the response's marked field.
  For `NewCommand2` it covers the first stream, and `urdr.WithNewSecondID`
  the second. Without them an empty ID is `InvalidArgument`.
- `urdr.WithExistingStream` and `urdr.WithNewStream` (passed by name):
  reject with `NotFound` when the stream has no events, or with
  `AlreadyExists` when it has some, without running the handler. `Load`
  has run by then. The rejection is recorded like the handler's own. A
  command naming a stale `expected_version` is `Aborted` first.
  `urdr.WithExistingSecondStream` and `urdr.WithNewSecondStream` do the same
  for the second stream of `NewCommand2`. `urdrtest.Decide` runs only the
  handler, so test the requirement through the command.
- `urdr.WithAuthorization(func(context.Context, C) *connect.Error)`:
  checked on every attempt — including retries of recorded outcomes and
  before `expected_version` checks — so unauthorized callers never learn
  whether a stream or recorded outcome exists.

An application's own option, such as an authorization rule shared by many
commands, is a generic function that applies urdr's options. It is passed by
name, without a type argument or parentheses: Go takes the command type from
the command it configures. An option that needs state is a generic method,
passed as a method value.

```go
func signedIn[C proto.Message](o *urdr.CommandOptions[C]) {
	urdr.WithAuthorization(func(ctx context.Context, _ C) *connect.Error {
		if urdr.ActorFrom(ctx) == "" {
			return connect.NewError(connect.CodeUnauthenticated, "sign in first")
		}
		return nil
	})(o)
}

func (s *Server) staffOnly[C proto.Message](o *urdr.CommandOptions[C]) { /* uses s */ }

pay := orderv1.NewOrderServicePayCommand(orders, Order.Pay, signedIn)
ship := orderv1.NewOrderServiceShipCommand(orders, Order.Ship, server.staffOnly)
```

A type constraint narrows what such an option accepts: one declared for
`interface{ proto.Message; GetEmail() string }` compiles only on commands that
name an email.

**`Command.Execute`**

`cmd.Execute(ctx, req)` runs a command directly in Go. To send it again
safely, [prepare the request](#sending-a-command-again) first. Write application data through `Observe` using the
application's own database connection. Deduplicate by `Delivery.Position`
and acknowledge after committing. Use `Await` with the result token to
wait for that acknowledgement. A crash between commit and acknowledgement
can cause redelivery.

### Sending a command again

When a response is lost, the client does not know whether the command was
decided. The generated client makes it safe to ask again:

```go
conn := connect.NewClient(connecthttp.NewTransport(http.DefaultClient, url))
addItem := cartv1.NewCartServiceAddItemClient(urdrv1connect.NewCommandServiceClient(conn))

req, err := addItem.Prepare(ctx, cartv1.AddItemRequest_builder{CartId: id, Sku: sku, Quantity: 1}.Build())
if err != nil {
	return err // nothing was sent to be decided
}
// Save req here to send it again from another process.
res, err := addItem.Execute(ctx, req)
if _, ok := urdr.DecisionOf(err); ok {
	return err // recorded: this request is rejected for good
}
```

`Prepare` returns a copy with a command ID, a new one if there was none, and
fills in the `urdr.v1.Resend`:

| Fixed by `Prepare` | Why |
| --- | --- |
| the application's source and the epoch of its database | A restore can remove an outcome. The server does not decide the request a second time in the restored database |
| the operation and the target rules | A deployment can change which stream a request is for. The server does not decide it on another one |
| the command ID and a digest of the input | The request cannot be changed on the way |
| the time until which the server decides the request, if the server forgets outcomes | The server does not decide it again after it may have forgotten the outcome |

Pass the same prepared request to `Execute` as often as needed, also after a
restart. Keep all of it, because the server chooses the streams from the
input. `Execute` prepares a request that is not, which is enough to send it
once.

A prepared request never changes. `Prepare` returns it as it is, and no
refusal makes the client prepare it again: a server that refuses a request
does not know whether an earlier attempt was decided.

**The server names what can be sent again.** The client uses only
`urdr.v1.CommandService`. It has one RPC to prepare a request, one to look up
its decision and one to execute it. A server serves none of them until it names
the RPCs of its commands:

```go
server := &Server{CartServiceCommands: cartv1.BindCartServiceCommands(
	cartv1.NewCartServiceCreateCartCommand(carts, Cart.Create, signedIn),
	cartv1.NewCartServiceAddItemCommand(carts, Cart.AddItem, urdr.WithAuthorization(mayChangeCart)),
	cartv1.NewCartServiceRemoveItemCommand(carts, Cart.RemoveItem, urdr.WithAuthorization(mayRemove)),
)}

app.Handler(cartv1connect.ServeCartServiceWithResend(server))
```

`ServeCartServiceWithResend` names every command of the service that has a
command ID. It calls the methods of `server`, so one that you write in place of
the embedded method also handles a request that is sent again. To name only
some commands, serve the service without it and name each one:

```go
app.Handler(
	cartv1connect.ServeCartService(server),
	urdr.ServeCommands(cartv1.ServeCartServiceAddItem(addItem, server.AddItem)),
)
```

- The second argument of `ServeCartServiceAddItem` is what serves the RPC, also when you write it by hand. It
  has to pass the request with its `Resend` to `Execute` of the command, and the
  `Decision` of the result to the response. A handler that drops the `Resend`
  is refused with `ReasonRequestChanged` and decides nothing. A handler that
  drops the `Decision` gives the client the error `Unknown`, never a success.
- The command needs `WithAuthorization`. A question does not run the handler,
  so a check that exists only there would not protect it. Without the option,
  `ServeCart…` panics when the process starts. Pass `urdr.WithoutAuthorization` in its
  place when every caller of the server may run the command and learn what was
  decided.
- `App.Handler` and `App.Serve` panic when the server does not serve the RPC
  itself, or when it is named twice, such as once as a command of this process
  and once as a forwarded one.
- Everything else, such as a command that only Actions send, is
  `Unimplemented` with the same answer as an RPC that does not exist.

`Prepare`, `Lookup` and `Execute` all run `WithAuthorization` before they
look at anything. A caller who is refused gets the same error whether or not
the command was decided.

**What interceptors and middleware see.**

| Call | Interceptors, also of extensions | HTTP middleware |
| --- | --- | --- |
| Execute | The command's own RPC with its request and response | `/urdr.v1.CommandService/ExecuteCommand` |
| Prepare and look up | An RPC of `urdr.v1.CommandService`, never the command. `urdr.QuestionFrom(ctx)` tells which command it is about | `/urdr.v1.CommandService/PrepareCommand` and `…/LookupCommand` |

So an interceptor that audits, bills or notifies when a command's RPC succeeds
does not count a question. One that allows callers by the procedure has to
allow the questions too, and checks `Question.Procedure` for them. Middleware
that allows callers by the path cannot tell the commands apart. Move such a
check to `WithAuthorization` or to an interceptor before you name the command
in `ServeCommands` or use `Serve<Service>WithResend`.

An interceptor or a handler must not change a prepared request, because the
digest is of the input that the client sent. The server refuses a changed one
with `ReasonRequestChanged` before it decides anything. If an interceptor
fills in defaults, such as a tenant from the credentials, do one of these
before you name the command:

1. Put the value into the context and read it in the handler or in `Load`.
2. Have the client set the field, and only compare it in the interceptor or in
   `WithAuthorization`.
3. Do it in the command's handler, which gets the request after the digest was
   checked.

Clients without a prepared request keep calling the RPC as before.

**One path for a prepared request.** A server from before this service does
not know the `Resend` and would run the command without looking at it. So the
client never sends a prepared request to the command's own RPC, also not when
the server answers `Unimplemented`. Then nothing was decided, and the client asks
again for up to three seconds, to reach another server. In the
other direction, a server refuses a prepared request that arrives on another
RPC with `InvalidArgument`, before an interceptor or the handler sees it.
`httpjson.Handle` does the same.

**Preparing inside a handler.** The handler of the command's own RPC may
prepare the request that it got, or one that it made from it, and execute that:

```go
req, err := s.addItem.Prepare(ctx, plain) // plain came without a Resend
if err != nil { return nil, err }
return s.respond(s.addItem.Execute(ctx, req))
```

It works the same when the handler is called in the process and over HTTP. The
same handler can serve `ExecuteCommand`: `Prepare` then returns the request that
the client prepared as it is.

While a handler runs for a prepared request, it can execute no other request of
the same message type: `Execute` answers `ReasonRequestChanged` and decides
nothing. The server could not tell such a request from a changed one. Commands
of other types are free. To handle several of one type, for example a batch, use
an RPC with a request message of its own, or an Action.

**One round trip for each request.** Preparing takes one more round trip for
each new request, because the client asks for the server's contract: its
source and epoch, the target rules and how long it keeps outcomes. A
client that sends many requests can fix the contract when it starts:

```go
contract, err := addItem.Contract(ctx, anyRequest) // asks the server once
if err != nil { return err }
addItem, err = addItem.WithContract(contract)
if err != nil { return err }

req, err := addItem.PrepareFixed(request) // asks nobody
res, err := addItem.Execute(ctx, req)     // one round trip
```

The client never replaces a fixed contract by itself. After a restore of the
server's database or a change of its target rules, the server refuses all
requests of this client, also new ones, with `ReasonOutcomeUnknown`,
`ReasonSourceMismatch` or `ReasonTargetRulesChanged`. Only the application
knows which of its requests were sent before. Settle those with the contract
they have, then make a client with the new contract. Do not ask for a new
contract when a request fails, and never prepare a sent request again. `Prepare`
always asks the server, also with a fixed contract.

Without `WithContract`, a change between `Prepare` and the first `Execute`
refuses the request in the same way as one that was sent before. The server
cannot tell them apart.

**Other servers and clients.**

- For a server that you build with `connect.NewServer`, make the service with
  `commands := urdr.NewCommandService(cartv1.ServeCartServiceAddItem(addItem, server.AddItem))`.
  Pass `commands.Interceptor()` as the first interceptor and call
  `commands.Register(server)`. Interceptors then see what the table above says.
  Without this interceptor, urdr cannot tell a request that a handler prepared
  from one that a client sent to the wrong RPC, and refuses both.
- In the server's process, pass such a service to the generated client. A
  `Command` also has the same `Prepare`, `Execute` and `Lookup`.
- A gateway names `cartv1.ForwardCartServiceAddItem(commands, mayChangeCart)`
  with the client of the other server's command service. It checks its own
  callers with `mayChangeCart` before it forwards anything, because the server
  behind it may see only the gateway's credentials.

An incomplete `Resend`, or one with a field that the server does not know, is
`InvalidArgument`. `Execute` never becomes a lookup: when it returns no error,
the command was accepted.

**What an answer proves.** Without an error the command was accepted. For an
error, ask in this order:

1. `urdr.DecisionOf(err)` returns the record of the rejection when the command
   was decided. Each repetition gets the same one.
2. `urdr.ReasonOf(err)` tells apart the errors of urdr that are no decision:

| Reason | Meaning | What to do |
| --- | --- | --- |
| `ReasonOverloaded` | Too many commands wait for the stream | Send it again later |
| `ReasonTargetRulesChanged` | The server now chooses streams differently | See below |
| `ReasonOutcomeUnknown` | The request is from before a restore and has no outcome | Compare the business data before issuing a new request |
| `ReasonOutcomeOfOtherEpoch` | The outcome was committed in another epoch than the request names | The same |
| `ReasonResendUndecided` | The time of the request ended just now, or an earlier attempt may still decide it | Send the same request again later. See [below](#when-the-server-forgets-outcomes) |
| `ReasonResendExpired` | No server decides the request any more, and an outcome may have been forgotten | Compare the business data before issuing a new request |
| `ReasonRequestChanged` | An interceptor or the handler changed the request | Fix the server, then send the same request again |
| `ReasonSourceMismatch` | The request was prepared for another application, or the server's Cell now holds the log of another one | Send it to the right one, or see [Operations](OPERATIONS.md#a-cell-of-another-application) |
| `ReasonCommandIDReused` | The command ID belongs to another request on the stream | Fix the caller. It does not prove that this request never ran: an earlier outcome may have been forgotten since |
| `ReasonStreamDeleted` | The stream was deleted | `Lookup` still finds an earlier decision |
| `ReasonEventUnknown` | A later release has stored an event that this one does not know, and the decision depends on it. This process cannot decide it | Send the same request, with its command ID, to a process of the later release. The generated client looks for one for up to ten seconds. See [Adding an event](#adding-an-event) |
| `ReasonEventKnownNowhere` | The same, and no running process knows the event, such as after a return to the former release | Send the same request again once a release runs that has the event. The generated client returns at once |

3. After any other error the outcome is unknown. Send the same prepared
   request again, or look it up.

Do not go by the Connect code. A rejection by the handler, a conflict over a
`Unique` value and an error that `Load` got from another service can all be
`AlreadyExists`. Only the first is recorded. The other two may turn out
differently next time. An error of another service that carries a decision of
its own is no decision of this command either: `App.Handler`, `App.Serve` and
`httpjson` remove such a detail, and the client compares the record with the
request.

**Looking up a decision.** `addItem.Lookup(ctx, req)` returns the recorded
`Decision` of a prepared request, or nil when there is none, and decides
nothing. It says whether the command was accepted or rejected and at which
versions. It also finds the decision of a command whose stream was deleted
since. When it returns nil, an earlier attempt may still be on its way and be
decided later. Nil always comes from a server that confirmed it for this
request. An empty or foreign answer is the error `Unknown`. When the server's Cell
is reached over HTTP and does not know prepared requests yet, the error is
`Unavailable`.

#### When the server forgets outcomes

By default outcomes are kept forever, and a prepared request can be sent again
at any time. With `WithOutcomeRetention` of r, `Prepare` names a time d that is
r from now:

| Time on the server | A request without an outcome |
| --- | --- |
| before d | is decided. `Lookup` returns nil |
| from d, for one minute | is refused with `ReasonResendUndecided`, because a server with a slower clock may still decide it |
| after that | is refused with `ReasonResendExpired`, and no server decides it any more |

`ReasonResendExpired` is final: no attempt is decided after a caller got it, also
not one that started in time and was held up before its commit. The server
ends such an attempt or waits for it. When it cannot make sure, because
the attempt still runs after a second or the database does not answer, it says
`ReasonResendUndecided` or `Unavailable` instead, and the caller asks again.
This takes one more transaction, only after d and only when there is no outcome.
`ReasonResendExpired` does not say whether the command ran, because an outcome
may have been forgotten.

An outcome expires r after the decision, or at d if that is later. The server
removes it no earlier than one minute after that. A prepared request gets its
outcome for as long as it is there. For everybody else the command ID
is free once the outcome has expired.

These rules hold as long as the clocks of all servers and of a PostgreSQL
database are within one minute of each other. Keep them synchronized.

The time d comes from the request, not from the server that it reaches. A server
with a shorter retention decides the request too and keeps the outcome until d. A
request from a time when the server forgot nothing has no d, and its outcome is
kept forever. So during a deployment that changes the retention, every server
decides every request, and a client with a fixed contract needs no new one.

Whoever may run the command can name a later d and so keep that outcome
longer. The events that the command stores stay longer still, until their stream
is deleted.

A request without a `Resend` has no such time: a repetition after the retention
runs the command again. When the same command is prepared later, its request
finds that outcome while it is there, and the outcome then stays until d. Only an
outcome that was gone before the prepared request found it cannot help: the
command runs again. So prepare a request before you send it for the first time,
keep it and repeat that one.

#### Changing how streams are chosen

Suppose version 1 of a server moves
money from A to B, and version 2 reads the target from another field, which
says C. A request that was sent to version 1 and got no answer is refused by
version 2 with `ReasonTargetRulesChanged`. It may have been decided on B. Keep
a server with the old rules until its requests are settled, or make the change
a new RPC. An App takes one command for each request message. To look the
decision up in a process of the new version, bind a command with the old
accessors and the old `WithTargetRules` name in a second App on the same Cell.

A scheduled command does not wait for the old rules. The release that runs it
chooses the streams, as for a new request, so its handler never gets the state of
a stream that its own binding does not name. The binding can also take one stream
instead of two, or streams of another type. If another release decided the command
on its streams already, it does not run again. Otherwise the outcome on those
streams records that the command moved, and no process decides it there any more.
A process leaves the command to other releases if its binding names no valid
stream for the request, or the same one twice.

Renaming a field changes nothing, because the rules name field numbers. The
stream types and the use of `WithNewID` are part of the rules. With an empty
stream ID, the command ID determines the new one, so a request sent again
finds the same stream.

A request without a `Resend` still gets the first outcome for its command ID.
It is not protected from a restore or a change of the rules.

### Commands waiting for a stream

An App decides the commands on one stream in the order they came, so that they
do not overtake each other. A command first looks for a recorded outcome and
loads its input. Then it waits for its turn, folds the state, decides and
commits. When another copy of the same request, which has the same command ID,
had its turn while a command waited, the command looks for the outcome once
more. Waiting for other commands costs no second lookup. A
command on two streams waits for one after the other, always in the same order.

`urdr.WithMaxQueued(n)` limits how many commands may wait for one stream (128
by default), besides the one that has its turn. One more fails at once with
`ResourceExhausted` and `ReasonOverloaded`, before `Load` runs. A command that
was decided before still gets its outcome. When its context ends, a waiting
command leaves the queue.

A command on two streams has a place only in the queue of the stream that it
waits for at the moment. It fails at once when either queue is full. It can
also fail when it gets its first stream and the queue of the second filled up
meanwhile. It then gives the first one back.
A command that a handler, or anything it calls with its context, sends does
not wait, because it might wait for its own sender.

This only avoids lost work in one process. The Cell checks the version of
every stream in the commit, also for commands of other processes and nested
ones.

### Speculative execution

`cmd.ExecuteSpeculative(ctx, req)` can save a lookup for an identified
single-stream command on an App. Use it only when the decision
is pure, accepts a possibly empty or stale state, and can be discarded
even for a duplicate. Authorization still runs. The server checks the
command identity, payload and expected stream version before appending.
A conflict triggers a lookup and a fresh fold. A replay returns the
recorded result. Keep side effects in observers.

Use a stable command ID. Without a request hash or state cache, with an
input loader or expected-version accessor, this follows
`Execute`. Generated bindings and normal RPC calls continue to use
`Execute` by default.

### Validating requests

`app.Serve` and `app.Handler` validate every RPC request against its
`buf.validate` rules (`connectrpc.com/validate`) before the handler runs;
pass `urdr.WithoutValidation()` to disable. Commands sent by Actions or
timers bypass RPC interceptors, so domain invariants still belong in
handlers.

### Generating the wiring (`protoc-gen-urdr`)

Mark command and query RPCs with `(urdr.v1.command)` and `(urdr.v1.query)`,
and the request field that holds the stream's ID with `(urdr.v1.stream)`:

```proto
service CartService {
  rpc CreateCart(CreateCartRequest) returns (CreateCartResponse) {
    option (urdr.v1.command) = true;
  }
  rpc GetCart(GetCartRequest) returns (GetCartResponse) {
    option (urdr.v1.query) = true;
  }
  rpc GetTotals(GetTotalsRequest) returns (GetTotalsResponse);
  rpc GetSkuTotals(GetSkuTotalsRequest) returns (GetSkuTotalsResponse) {
    option (urdr.v1.query) = true;
  }
}

message CreateCartRequest   { string cart_id = 1 [(urdr.v1.stream).new = true]; string command_id = 2 [(urdr.v1.command_id) = true]; urdr.v1.Resend resend = 3; }
message GetCartRequest      { string cart_id = 1 [(urdr.v1.stream).existing = true]; }
message GetSkuTotalsRequest { string after = 1 [(urdr.v1.after) = true]; string sku = 2; }
```

The field's rule says which streams a command takes:

| Rule | Stream has events | Stream has none | Empty ID |
| --- | --- | --- | --- |
| `(urdr.v1.stream) = {}` | Handler runs | Handler runs | `InvalidArgument` |
| `(urdr.v1.stream).existing = true` | Handler runs | `NotFound` | `InvalidArgument` |
| `(urdr.v1.stream).new = true` | `AlreadyExists` | Handler runs | Makes a new ID |
| `(urdr.v1.stream).new_if_empty = true` | Handler runs | Handler runs | Makes a new ID |

A command that marks two fields decides on two streams (`NewCommand2`),
each with its own rule. The first field in the message is the first stream,
which owns the command ID, so do not reorder the fields.

A query answers from the stream its request marks with `existing`, the only
rule it takes: any other stream is `NotFound`. A query that marks no stream
marks the token to wait for instead, with `after` or `applied`. The two are
different promises, so a request marks one of them.

Every other field that urdr uses is marked too, whatever its name:

| Mark | Field | Use |
| --- | --- | --- |
| `(urdr.v1.command_id) = true` | `string` in a command's request | Deduplicates retries (`WithCommandID`). The request then needs a `urdr.v1.Resend` and the response a `urdr.v1.Decision` |
| `(urdr.v1.expected_version) = true` | `uint64` in a command's request | Refuses a stale client (`WithExpectedVersion`) |
| `(urdr.v1.after) = true` | `string` in the request of a query without a stream | Waits for a command's token (`AwaitQuery`) |
| `(urdr.v1.applied) = true` | `string` in the request of a query without a stream | Waits for the evidence that a tracked View applied a command (`AppliedQuery`) |
| `(urdr.v1.rows) = true` | `repeated` message in the response of a query without a stream | The rows of a page of a [list](#lists) |
| `(urdr.v1.by) = true` | A value in the request of a query with `rows` | The value to find the rows by. The query then takes an index |
| `(urdr.v1.version) = true` | `uint64` in the response of a command or of a query on a stream | The stream's version (the first stream's, of two) |
| `(urdr.v1.token) = true` | `string` in a command's response | The [command token](#command-tokens) |
| `(urdr.v1.stream) = {}` | `string` in a command's response | The stream's ID, such as a new one |

A command's response marks both `version` and `token`, or neither. It then
may mark the IDs of its streams: all of them, in the request's order.

Number the marked fields of a message first, as the examples do: the
stream's ID, the command ID and the expected version, or the stream's ID,
the version and the token. Fields added later then follow the message's own
fields in number order.

A field that has the name of a mark but not the mark itself fails
generation where the mark would have an effect, so that a field is never
silently left unused. So does a mark anywhere but in the request or response
of a command or a query in the same proto package. Set the mark to `false`
for a field that means something else.

`protoc-gen-urdr` generates:

- `New<Service><RPC>Command` and `New<Service><RPC>CommandWith`
- `Respond<Service><RPC>` when the response marks its version and token
- `New<Service><RPC>Client`, a `urdr.CommandClient` that can
  [send a request again](#sending-a-command-again), and
  `New<Service><RPC>Remote` for Actions, when the request marks a command ID.
  Both take the client of the server's `urdr.v1.CommandService`
- `Serve<Service><RPC>` and `Forward<Service><RPC>` for the same RPCs, which a
  server or a gateway passes to `urdr.ServeCommands`
- `<Service>Commands` and `Bind<Service>Commands`
- `New<Service><RPC>Query` (`urdr.StateQuery` for a query that marks a
  stream; `urdr.AwaitQuery` taking `urdr.Awaiter` for one that marks `after`;
  `urdr.AppliedQuery` taking a tracked View for one that marks `applied`; a page of a
  `urdr.List` or `urdr.Index` for one whose response marks `rows`)
- `<Service>Queries` and `Bind<Service>Queries`
- `Serve<Service>` in `<pkg>connect`, and `Serve<Service>WithResend` when
  `Bind<Service>Commands` is there and a command marks its ID
- Event wrapper helpers on `(urdr.v1.events)` unions. With a `stream_type`,
  also `New<Stream>Stream`, the constant `<Stream>StreamType` and a constant
  for each event's name, such as `CartEvent_ItemAdded_name`. `<Stream>` is
  the union's name without its ending `Event`

The marked fields of a response must be distinct and outside the same
`oneof`.

**No BSR dependency**: keep `protoc-gen-go`, `protoc-gen-connect-go`,
`protoc-gen-urdr`, and `urdr` as `tool` dependencies in `go.mod`, run
`go tool urdr proto third_party/proto` to vendor urdr's protos and
`buf/validate/validate.proto`, and run `buf generate`.

## 4. Read models and uniqueness

A `List` answers most queries over many streams. For totals, search or a
database of your own, see
[Application-owned read models](#application-owned-read-models).

### Lists

A list has one row for each stream. The Cell stores it in the transaction
of the events, so a page has every command that has returned:

```go
list := urdr.NewList(orders, "orders", Order.Row,
	urdr.Descending((*shopv1.Order).GetPlacedAt))
byEmail := urdr.By(list, "email", (*shopv1.Order).GetEmail)

page, err := byEmail.Page(ctx, "ada@example.com", req.GetPageToken(), req.GetPageSize())
```

`Order.Row` makes the row from the state: `func (o Order) Row(id string)
*shopv1.Order`. Return nil for a stream that is not in the list, such as a
hidden one.

- **Find and sort by any value of the row.** `By` takes a string, a number, a
  boolean or an enum. A stream is under one value of each index.
  `Ascending` and `Descending` also take a timestamp. Without either, rows are
  in the order of their stream IDs. An index can have another order than its list.
- **Generate the query.** With `(urdr.v1.rows)` on the repeated field of the
  response and `(urdr.v1.by)` on the field of the request to look for,
  [`protoc-gen-urdr`](#generating-the-wiring-protoc-gen-urdr) makes a function
  that takes the list or the index, and fills in the page.
- **Pages** work as in `Paginate`, with `urdr.WithPageSize`. A page has at most
  1000 rows and about 1 MiB, and can have fewer rows than asked for. A row that
  moves between two reads can be on both pages or on none.
- **Limits.** A row has at most 64 KiB and a value to look for 512 bytes. A
  command fails with `ResourceExhausted` or `InvalidArgument` beyond that. A
  list has at most 15 indexes, and each stores a copy of the row, so keep in it
  what a list shows. Of a value to sort by, the first 512 bytes count.
- **What a command pays.** One more write for each index whose row changes.
  Commands on different streams do not wait for each other.
- **Change a list** by changing its code. Another index, another type of the
  row, a new event of the stream and another version of the upcaster or of
  the snapshots make a new version by themselves. Pass
  `urdr.WithListVersion[*shopv1.Order]("2")` when a function returns something else for the
  same events. If you forget it, `ops.CheckLists` fails and a running App
  logs an error once it finds a row that differs. Commands go on while the rows of the
  stored events are made. `urdr.Run` waits for them before it serves. With
  `App.Serve`, `App.Run` makes them in the background, and a page is
  `Unavailable` until then. See
  [Changing a list](OPERATIONS.md#changing-a-list) for a deployment and for
  what happens to the rows of the old release.

#### Deciding on a list

`urdr.RowsBy` gives a command all rows under a value, for a rule about several
streams, such as "a customer has at most three open orders":

```go
open := urdr.By(urdr.NewList(orders, "open", Order.OpenRow), "email", (*shopv1.Order).GetEmail)
openOrders := urdr.RowsBy(open, (*shopv1.PlaceOrderRequest).GetEmail)

shopv1.NewOrderServicePlaceOrderCommandWith(orders, openOrders, Order.Place)

func (o Order) Place(ctx context.Context, cmd *shopv1.PlaceOrderRequest, open []*shopv1.Order) ([]*shopv1.OrderEvent, error) {
	if len(open) >= 3 {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "you have %d open orders", len(open))
	}
	// ...
}
```

The Cell stores the events, or the rejection, only if these are still all the
rows under the value at that moment. Otherwise the rows are loaded and the
command is decided again. The rule can be added to an application with stored
orders. No other stream has to be created and filled first, and a request to
ship an order does not have to name the customer.

- **What gets in the way.** A command that adds, changes or removes a row under
  the same value. Commands under other values do not, and shipping two orders of
  a customer at once does not make either wait. But if one is placed at the same
  time, it is decided again, because its rows have changed. From then on the
  commands of the App on this value take turns. One that only changes the rows
  waits for them too, but at most 100 ms. So within one App a command rarely
  loses more than once. Commands of other processes can still be faster. After
  many attempts (`urdr.WithMaxAttempts`) the command then fails with `Aborted`.
  Nothing is recorded, and it is safe to send it again with the same command ID.
  This happens when several processes change one value all the time. Too many
  commands that wait at once are refused with `ResourceExhausted` and
  `ReasonOverloaded`.
- **The rows** have the order of the index. The row of the command's own stream
  is one of them, if it has one.
- **At most 1000 rows** with 1 MiB in all. Beyond that the command fails with
  `ResourceExhausted` and is not decided. Let the list have only the streams that
  count, and return nil for the others.
- **Two values**, or rows and something else: `urdr.LoadBoth(a, b)` gives the
  handler a `urdr.Loaded` with the fields `A` and `B`. For more, or for names of
  your own, write a `Load` that calls them and returns your struct. All rows that
  it reads are checked, under at most 16 different values:

  ```go
  func(ctx context.Context, cmd *schoolv1.EnrollRequest) (in enrollment, err error) {
  	if in.course, err = ofCourse(ctx, cmd); err != nil {
  		return in, err
  	}
  	in.student, err = ofStudent(ctx, cmd)
  	return in, err
  }
  ```
- **Only in a command.** The function that `RowsBy` returns fails with
  `FailedPrecondition` outside `Load`, where nothing would check the rows. Read a
  page there. The rows of a page are not checked, in `Load` either.
- **When a release changes the rows**, pass `urdr.WithFormerList`. When it changes
  the state (`SnapshotEvery`) and not the rows, pass `urdr.WithSameRowsAsState`. See
  [Changing a list that commands decide on](OPERATIONS.md#changing-a-list-that-commands-decide-on).

Choose by what the rule needs:

| Rule | Use |
| --- | --- |
| A value is taken by one stream | [`Unique`](#unique-cross-stream-uniqueness) |
| Up to a few hundred streams with a value count, and the rows tell what matters | `RowsBy` |
| Thousands count, such as the seats of a stadium, or the total has a life of its own, such as stock | `NewCommand2` with the number in the state of the second stream |
| The rule may be broken for a moment and repaired | An Action that sends a command |

A list finds rows by one value and sorts them by one. It does not add up
streams, search in text or look for a range of values. Use a View for that. For
the rows since some time, sort by it with `Descending` and stop at the first row
that is older.

### `Unique` (cross-stream uniqueness)

`Unique` enforces unique values across streams (such as email addresses or
slugs) atomically with events. Every stream in a Cell shares the namespace,
including streams on other shards.

```go
emails := urdr.NewUnique(app, "account_email")

urdr.ClaimUnique(emails, accounts, func(e urdr.Envelope[*accountv1.AccountEvent], tx *urdr.UniqueTx) {
	switch e.Event.WhichEvent() {
	case accountv1.AccountEvent_Opened_case:
		tx.Claim(e.Event.GetOpened().GetEmail())
	case accountv1.AccountEvent_EmailChanged_case:
		tx.Release(e.Event.GetEmailChanged().GetOldEmail())
		tx.Claim(e.Event.GetEmailChanged().GetNewEmail())
	case accountv1.AccountEvent_Closed_case:
		tx.ReleaseAll()
	}
})
```

- If another stream already owns a claimed value, the command fails with
  `connect.CodeAlreadyExists`. The other stream may release the value, so this
  is no recorded decision, unlike an `AlreadyExists` that the handler returns
  (`urdr.DecisionOf`).
- Re-claiming a value already owned by the same stream is idempotent.
- A Cell accepts a nonempty namespace and value of up to 512 UTF-8 bytes
  each, excluding NUL. An invalid key yields `InvalidArgument`. Claiming or
  releasing an empty value does nothing.
- A command can make up to 256 changes across both streams. Each value
  claimed or released counts once. Each `ReleaseAll` counts once and
  releases the stream's values in that namespace.
- A stream can own any number of values across successive commands. A
  command exceeding 256 operations returns `ResourceExhausted` and rolls
  back both streams, all claims and the outcome. That is no decision either.
- Once a bulk release commits, another stream can claim any released
  value immediately. Deleting a stream releases all its namespaces.
  Neither operation waits for background removal of obsolete claims.
- A stream type has one function per namespace. Registering another one
  panics. The function gets events as the upcaster returns them.
- Pass `urdr.WithClaimVersion("2")` after the function when it claims other
  values than before for a stored event. The Cell then needs a
  [change of the emission contract](#emission-contract), which rebuilds the
  claims. This includes the first `ClaimUnique` for a stream type that has
  events. The Cell cannot see a change inside the function.
- `id, ok, err := emails.Lookup(ctx, "a@example.com")` and
  `ref, ok, err := emails.LookupStream(ctx, "a@example.com")` resolve an
  owner in O(1). `LookupStream` returns an `urdr.StreamRef` with the owner's
  `Type` and `ID`. When there is no owner, the reference is empty and `ok`
  is false.

### `Envelope` and `Metadata`

```go
type Envelope[E proto.Message] struct {
	Origin     string         // source database ID when supplied
	Type       string         // stream type, e.g. "cart"
	ID         string         // stream id, e.g. "42"
	Version    uint64         // event version in its stream
	RecordedAt time.Time      // the clock of the process that appended it
	Metadata   Metadata
	Event      E
	Position   string         // opaque event identity, including its source
}
```

An event's own message needs no field for the stream's ID, the version or the
time: read them here. Other services find them in `urdr.v1.Event` (§7). A
`ClaimUnique` callback runs before the event is stored, so it gets only `Type`,
`ID`, `Version` and `Event`.

A test that makes an event can set `Position` directly.

`urdr.Metadata` records `Command`, `RunID`, `CausedBy` (the triggering event’s position, empty for a request),
`CorrelationID`, and `Actor`. Set request context with
`urdr.WithActor(ctx, actor)` and `urdr.WithCorrelationID(ctx, id)`, and
read the actor with `urdr.ActorFrom(ctx)`.

## 5. Queries

- **Stream state (`StateQuery`)**: answers directly from a stream's
  current folded state (strong consistency):

  ```go
  getCart := urdr.StateQuery(carts, (*cartv1.GetCartRequest).GetCartId, Cart.Get,
    urdr.WithResponseVersion((*cartv1.GetCartResponse).SetVersion))
  ```

- **Lists**: `list.Page` and `index.Page`, or a generated query. See
  [Lists](#lists).
- **Application queries**: pass a View to
  `urdr.AwaitQuery(view, (*Req).GetAfter, handler)`. The handler
  reads the destination after the View reaches the supplied token.
- **Queries that need evidence**: `urdr.AppliedQuery` answers from a
  [tracked View](#tracked-views) once it has applied the command, and reads in
  the snapshot that proves it.
- **Keyset pagination (`Paginate`)**: for custom SQL lists,
  `urdr.Paginate(ctx, token, size, fetch, keyFn, urdr.WithPageSize(def, max))`
  returns `urdr.Page[T]` with `Items` and `Next`.
- **Stream history & deletion**:
  - `carts.History(ctx, id, afterVersion, limit)` (ascending)
  - `carts.HistoryBefore(ctx, id, beforeVersion, limit)` (descending)
  - `carts.State(ctx, id)` reads the latest stream state and version.
  - `carts.StateAt(ctx, id, version)` (`0` for latest). The state at a
    version is built from the events the process keeps when it keeps them
    up to there, without a database call: an Action or a handler that
    asks for the state at its event's or its command's version in the
    process that appended it reads nothing. The latest state is always
    read.
  - `carts.Delete(ctx, id)` deletes events, snapshots, unique claims and
    recorded steps. Every subscriber started in the Cell must have passed
    the stream's last event, including subscribers of other Apps. The
    calling App's own subscribers count even before they start. If one is behind,
    deletion fails with `FailedPrecondition` listing up to five unread
    subscribers in name order and the number of remaining subscribers.
    Deletion is idempotent. Even an ID with no events stays reserved.
    A new command on the deleted ID returns `FailedPrecondition`.
  - `carts.Delete(ctx, id, urdr.WithIgnoredSubscribers("old_index", "old_mailer"))`
    allows just those names to miss unread events permanently for this
    deletion. It leaves their progress and all other streams protected as
    before. The Cell HTTP API takes the same names in
    `DeleteStreamRequest.ignored_subscribers`.
  - `Delete` erases in the Cell alone. It fails with `FailedPrecondition` for a
    stream that a tracked View applies, and when erasures are recorded in a
    ledger. Use [`ops.BeginErasure`](#erasing-a-stream) for these. It also fails
    while a [scheduled command](#timers-and-reservations) targets the stream or was
    scheduled by one of its events. Let it run or cancel it first.

## 6. Reacting to events

Two kinds of group follow the events in the background. A **View** keeps a
read model up to date. An **Action** does everything else: it calls other
systems, sends commands and sets timers. This section is about Actions.
[Views and Actions](#views-and-actions) has the rules that both share.

```go
fulfilment := urdr.NewAction(app, "fulfilment", urdr.WithWorkers(8))

urdr.On(fulfilment, orders, (*orderv1.OrderEvent).GetPlaced, "charge-order",
	func(ctx context.Context, a urdr.ActionContext, placed *orderv1.Placed) error {
		receipt, err := urdr.StepResult(ctx, a, "charge", func(ctx context.Context) (*paymentv1.Receipt, error) {
			return payments.Charge(ctx, a.Effect("charge"), placed.GetTotal())
		})
		if err != nil {
			return err
		}
		return recordPayment.SendAccepted(ctx, a, "record-payment", orderv1.RecordPaymentRequest_builder{
			OrderId: a.ID, ReceiptId: receipt.GetId(),
		}.Build())
	})
```

- **Handlers.** `urdr.On` handles one case of the stream's events, the one
  its accessor returns. The string is the *processing ID*. It names this work
  for good, also when the handler moves to another Action. An Action passes
  the events that none of its handlers takes. Registered upcasters run before
  event selection.
- **The event.** `a.ID`, `a.Type` and `a.Version` identify the stream and its
  version. `a.RecordedAt` is when the event was recorded, `a.Metadata` tells
  which command appended it and who acted, and `a.Position()` identifies the
  event.
- **The stream's state.** `urdr.OnWithState` also passes the stream's state
  after the event. Later events are left out, so a retry gets the same state.

  ```go
  urdr.OnWithState(checkout, orders, (*orderv1.OrderEvent).GetCancelled, "release-coupon",
  	func(ctx context.Context, a urdr.ActionContext, o Order, _ *orderv1.Cancelled) error {
  		return releaseCoupon.SendAccepted(ctx, a, "release", couponv1.ReleaseRequest_builder{
  			Code: o.CouponCode, OrderId: a.ID,
  		}.Build())
  	})
  ```

A handler can run again for the same event, after an error or a crash. There
are five ways to act from one. Each takes a name that is the same on every
run. Make the names constants of up to 512 bytes.

| To | Use | On a repeated run |
| --- | --- | --- |
| Call another system | `a.Effect(name)` as its idempotency key | The system sees the same key |
| Keep a result or a choice | `urdr.Step`, `urdr.StepResult` | The recorded result is returned |
| Run a command of this App | `cmd.Send`, `cmd.SendAccepted` | The first outcome is returned |
| Run a command of another App | `remote.Send`, `remote.SendAccepted` | The saved request gets the first decision |
| Do something later | `cmd.Schedule`, `cmd.Cancel` | The first change stays |

To use one name for several items of an event, pass an item that is the same on
every run, such as a SKU: `a.ItemEffect`, `urdr.WithStepItem`, `cmd.SendItem`
and `remote.SendItem`. The item can be any string from the event, also an empty
one. Do not use a loop index that may change on retry.

- **Steps.** `urdr.StepResult(ctx, a, name, fn)` runs `fn` and records the
  message it returns. `urdr.Step` is for work that returns only an error. The
  first successful write fixes the result, even if two attempts compute
  different ones. The function can still run twice when the process stops
  before that write, so give external writes a key too. Keep sends, timers and
  other steps outside of the function. The recorded step must fit in 64 KiB. It
  is removed once the event was passed. The type of the result is stored with it.
  See [Changing a step](#changing-a-step) before you change it.
- **Commands.** `cmd.Send(ctx, a, effect, req)` returns
  `(result, rejected, err)`. The command ID derives from the event, the
  processing ID and the effect. An effect happens once for an event, also if you
  change the handler while the event is handled again: `Send` then returns the
  outcome of the first command or request, sets `result.Adopted` and does not run
  the new one. `result.Decision` names the command that was decided. A handler
  that only needs the effect to be done can ignore this. A second send of one
  effect in one run fails with `FailedPrecondition`. So does a command of an App
  on another Cell, whose database does not have the event: send it with a
  [`RemoteCommand`](#independent-databases-and-durable-remote-commands). If both
  Apps run in one process, pass its constructor the `urdr.NewCommandService(...)`
  of the other App instead of a client. That needs no network.
  `rejected` holds only a recorded rejection. A conflict over a `Unique` value,
  a failed `Load` or an overload is `err` whatever its code is, and the handler
  runs again. `cmd.SendAccepted` is for a handler that expects no rejection. A
  rejection comes back as a `urdr.Skip` error that carries the
  `*connect.Error`. The rejection is recorded, so the event then waits for an
  operator, or an optional handler skips it. A release that corrects the request
  gets the earlier rejection too, because the handler may have acted on it. To
  have the command decided again, send it under a new effect name.
- **Remote commands.** See
  [durable remote commands](#independent-databases-and-durable-remote-commands).
- **Timers.** See [Timers and reservations](#timers-and-reservations).

**Failures**

- A failed event parks its stream. The later events of that stream wait, in
  order, and the group goes on with the other streams. `WithMaxParked(n)`
  bounds the parked streams per shard (default 16), without those that wait for a
  later release. At the bound, the shard
  waits at the next failing event of another stream. With 0, every failure
  makes its shard wait.
- The event is retried after 100 milliseconds, then after twice the last
  wait up to 30 seconds, plus up to 20% at random. `WithMaxBackoff(d)`
  changes the longest wait.
- Retries go on until the event succeeds or is skipped.
  `WithMaxRetries(n)` leaves a parked stream to an operator after `n`
  failed retries. An event at which the shard itself waits is always
  retried. `WithMaxRetries` cannot be combined with `WithGiveUpAfter`.
- Both count from the start again after a failure in which the release could not
  read a [step](#changing-a-step). `WithGiveUpAfter` also starts after a wait for a
  View.
- An event is work that has to be done, unless its handler has
  `urdr.WithOptionalProcessing()`. Such a handler can return `urdr.Skip(err)`
  for an event that can never succeed. The Action logs `err` and goes on as
  after a success. The database keeps no record of it. In a required handler
  `Skip` is a failure like any other.
- `WithGiveUpAfter(d)` skips an event that has failed for `d`, and
  `ops.SkipFailed(ctx, action, position)` lets an operator do it. Both need every
  handler of the event's case to be optional. The skip and its entry in
  `urdr requests` commit together, with the last error. See
  [Operations](OPERATIONS.md#an-event-that-keeps-failing).
- `page, next, err := ops.ListParked(ctx, action, after, limit)` lists the parked
  streams with the failed event, its error and the next retry. A page has
  at most 1000 and can be shorter than `limit`. Go on until `next` is empty.
- `ops.Pause(ctx, action)` and `ops.Resume(ctx, action)` stop and resume new grants
  across all processes. An outstanding grant may still finish. A resume retries
  every failed event at once, including those `WithMaxRetries` left.
- An error text is cut at 4096 bytes. The counter `urdr.events.skipped` counts
  all skips per group.
- A View and a relay fail, wait and pause in the same way. A View has no
  `ops.SkipFailed`.

**Limiting calls to a service.** Create one `d := urdr.NewDestination(8, 200)`
per service in a process. Pass `urdr.WithDestination(d)` to each group or
relay using that service, including those in other Apps. This example
admits up to eight concurrent calls and 200 starts in any one second.
Both arguments must be positive. A batch counts once. Each individual
attempt to isolate a rejected input counts again. A handler that performs
several operations still counts as one call. Client retries are internal
to that call. A relay defaults to its own limit of one concurrent call
per worker and 10,000 starts per second. Views and Actions opt in.

- Report a service outage with `Unavailable`, `ResourceExhausted` or
  `DeadlineExceeded`. Network errors and timeouts while the worker
  context is live also count. The Kafka and Redis publishers classify
  broker failures for you. Use a different error for invalid input.
- During an outage the worker acknowledges only completed work or
  returns its grant unchanged. It leaves a failed batch intact. The
  pause applies to everyone sharing `d`. `RemoteCommand.Send` looks up a
  command with an unknown outcome before it sends it again. Custom
  handlers must reconcile unknown outcomes themselves.

**Answering after the work.** `action.Await(ctx, token)` waits until
the Action has handled every event of a command's token, or skipped it. A
handler can run a command, await the Action and read what it did:

```go
res, err := checkout.Execute(ctx, req)
if err != nil {
	return nil, err
}
if err := fulfilment.Await(ctx, res.Token); err != nil {
	return nil, err // ctx ended while the Action was failing or paused
}
```

While the Action keeps failing or is paused, `Await` waits until `ctx` ends. The
work still happens later. Views, Actions and relays are `urdr.Awaiter`s, so
`urdr.AwaitQuery(view, (*Req).GetAfter, handler)` answers a query after the
events were handled.

## 7. Other services following the events

- **`EventService` (`urdr.ServeEvents`)**: exposes streams (raw or
  translated with `urdr.Expose` and guarded with `urdr.Authorized`) over
  Connect streaming RPC `urdr.v1.EventService/Subscribe`.
  - Subscribers pass an opaque `string cursor` (empty starts from the
    beginning) and optional `repeated uint32 shards` to fan out across
    consumer workers.
  - Each `SubscribeResponse` carries either an `event` (with `position`)
    or a checkpoint, plus an updated opaque `cursor`.
- **Go client (`subscriber`)**:
  ```go
  err := subscriber.Run(ctx, client, checkpoint,
    subscriber.Of(func(ctx context.Context, e *urdrv1.Event, ev *cartv1.CartEvent) error {
        return nil
    }),
    subscriber.Events(cartv1.CartEvent_ItemAdded_name),
    subscriber.Shards(0, 1, 2, 3), // optional shard subset
  )
  ```
  `subscriber.Checkpoint` loads and saves the opaque `string` cursor.
  `subscriber.IdempotencyKey(e, effect)` matches `Envelope.IdempotencyKey`.
- **Broker relay (`urdr.NewRelay`, `urdr.Publish`)**: publishes exposed
  streams to Kafka (`publish/kafka`) or Redis Streams (`publish/redis`)
  using sharded workers and the options of a group.
  By default a relay can publish a batch and park a failing stream.
  With `urdr.WithMaxParked(0)` the relay sends one message at a time per
  shard. It waits for the publisher to accept each message before sending
  the next, even for a different stream. A failure leaves the shard at the
  confirmed prefix. Use the same setting on every worker for this relay.
  A lost acknowledgement can repeat a send, and a call that outlives its
  grant can arrive late. A receiver that needs ordering across retries
  must also check the messages it accepts.
  Each `publish.Message` carries `Key`
  (`"<type>-<id>"`), `ID` (the event's position), `Value`
  (serialized `urdr.v1.Event`, which names the stream too), and headers (`urdr-stream-type`,
  `urdr-event`, `traceparent`).

## 8. Changing events and snapshots

- **Upcasting**: `stream.Upcast("2", func(e E) E { ... })` transforms older
  event cases once on every read (commands, queries,
  Views, Actions, subscriptions) while leaving stored bytes immutable. The first
  argument is the version of the function, a name of up to 255 bytes. Change
  it with the function. Kept state and snapshots of another version are not
  used. If the stream type has events, the new version needs a
  [change of the emission contract](#emission-contract). The function does not get an
  event that this release does not know, because it could take it for another one.
- Say which cases an upcaster changes. A change of
  [required processing](#emission-contract) then closes only the cases that
  can turn into a required one, and not the whole stream type. Without an
  option the upcaster may turn any case into any other:

  ```go
  // It changes only the content of events.
  orders.Upcast("2", fillCurrency, urdr.WithSameCases)

  // It also turns Placed into PlacedV2.
  orders.Upcast("3", splitAddress,
      urdr.WithCaseChange((*orderv1.OrderEvent).GetPlaced, (*orderv1.OrderEvent).GetPlacedV2))
  ```

  An event that the function changes into a case it does not declare fails to
  decode.
- **Snapshots**: `stream.SnapshotEvery(n, stateVersion)` persists state
  when a command crosses a multiple of `n`. The snapshot commits with
  the events. A history read can return the latest matching snapshot
  and a page of subsequent events. Commands can reuse a cached prefix
  and load only the remaining pages.
  Optional `stream.SnapshotWith(marshal, unmarshal)`
  replaces the default JSON encoding. Bump `stateVersion` whenever the
  state type, what `Apply` does or the encoding changes. If commands decide on a list
  of the stream, see
  [Changing a list that commands decide on](OPERATIONS.md#changing-a-list-that-commands-decide-on)
  first. A new version of the upcaster has its own
  snapshots.

### Adding an event

While two releases run, the new one can store an event that the former one does not
know. A state without that event is not the state of the stream, so the former
release does not decide on it:

- A command on a stream with the event fails with `Unavailable` and
  `urdr.ReasonEventUnknown`, and nothing is decided or recorded. So does one that
  decides on a [list](#deciding-on-a-list) of the stream type once any stream has
  the event, or one whose `Load` or handler reads the state of such a stream.
- The generated client sends the request again until a process of the new release
  decides it, for up to ten seconds. The server closes the connection with its answer,
  so that a balancer that chooses a server for each connection can choose another
  one. If no running process knows the event, the reason is
  `urdr.ReasonEventKnownNowhere`. The client then returns at once, and the connection
  stays open. `Execute` in the same process and a client of another kind get the error. Send
  the same request again then. One with a command ID may have been decided by an
  earlier attempt, and gets that outcome. Without an ID nothing was decided: if a commit
  of the command may have gone through, `Execute` fails with `Unknown` and no reason
  instead.
- An event of an Action or a scheduled command that meets this waits for a process of
  the new release. That is no failed attempt, and it is never given up for it.
- A query answers with the events that the release knows, and so does `State` outside
  a command. A release does not use a snapshot of one that knows other events of the
  stream.

To have no refusals at all, let every process know the event before one stores it.
Take two releases:

```go
// First. Remove this line in the second release.
urdr.ReadsOnly(orders, (*orderv1.OrderEvent).GetRefunded)
```

`ReadsOnly` says that the release knows the event and stores none. A command that
decides it anyway fails with `Internal` and stores nothing. `ops.CheckEmission`
returns an error for a release that stores an event which no release before it has
read, so a deployment that calls it first stops there.

If no decision depends on the event, one release is enough:

```go
urdr.Ignorable(orders, (*orderv1.OrderEvent).GetNoted)
```

A release without the event then decides beside it, and its states and rows lack the
event. The Cell keeps the declaration for good. It is also the way to remove an event
from the proto: declare it ignorable in one release and drop it in the next. The
release that drops it makes new snapshots, as after a change of `stateVersion`. An
event that decisions depend on has to stay as long as a stream has it. So does one
that has claimed a [unique value](#unique-cross-stream-uniqueness), because a
new version of a claim rule in its namespace or of the upcaster reads all events
again.
`ops.CheckEmission` returns an error for a release that lacks one.

### Emission contract

A Cell keeps an [emission contract](SPEC.md#emission-contract): the event
cases, upcaster versions, claim rules and required processing that all
writers agree on. It refuses a write that does not follow the contract. urdr
fills it from what your App registers, so most Apps need no code for it.
`Migrate`, `Run` and the first command add new stream types, new event cases
and [lists](#lists).

The first four of these changes need an operation if the stream type has
events, and the last one always does:

| Change | Declared by |
| --- | --- |
| Another version of the upcaster | `Upcast(version, …)` |
| Another version of a claim rule, or a new or removed rule | `ClaimUnique(…, urdr.WithClaimVersion(…))` |
| A new handler that the contract requires | `urdr.WithRequiredProcessing()` on the View or Action |
| The end of such an obligation | `ops.WithEndedProcessing(…)` on the operation |
| Another registration of a View or an Action, or a split of an Action | `ops.WithReplace(…)` or `ops.WithSplit(…)` on the operation |

Without the operation the new release runs, and logs a warning. Its commands
that store events of that stream type fail with `Unavailable`. Its
groups leave events with another upcaster version to the former release.
`ops.CheckEmission(ctx, app)` adds what needs no operation and returns the rest as
an error, so that a deployment can stop before it starts the new processes. It also
returns an error, and adds nothing, when the releases would not know each other's
[events](#adding-an-event).

Run the operation from the new release, for example in a job:

```go
change, err := ops.BeginEmissionChange(ctx, app, "orders-currency-2026-12")
if err != nil {
    return err
}
return change.Complete(ctx)
```

- `ops.BeginEmissionChange` closes the affected events for every writer.
  Commands that would store them fail with `Unavailable` and can be retried.
  All other events stay open.
- `Complete` rebuilds the claims that change and activates the contract. If
  the upcaster changes or an obligation ends, it first waits until the
  required processing has handled the events stored before. A stream that this
  processing has parked holds it back too, also when it is parked for a [later
  event](OPERATIONS.md#changing-the-emission-contract). Keep the workers
  of the former release running until it returns. A handler that has to store
  an event that the change closes [cannot
  finish](OPERATIONS.md#changing-the-emission-contract). Abort the change then.
- The ID names the change for good. A job that restarts calls both functions
  again with the same ID.
- `ops.AbortEmissionChange(ctx, app, id)` goes back to the former contract until
  the change is active. `Complete` does so itself in three cases. It returns
  `AlreadyExists` if two streams claim one value under the new rules, and
  `FailedPrecondition` if this release cannot read a stored event that may
  have claims, or if another group has taken a name or a processing ID that a
  [handover](#handing-a-group-over) needs.
- Each stage is in the [history](OPERATIONS.md#what-operators-did). Name who
  runs it with `urdr.WithActor(ctx, actor)`.
- To change a claim rule, the App registers every stream type that claims in
  the namespace and knows all of their event cases that may have been stored. `ops.BeginEmissionChange`
  fails otherwise and closes nothing.

See [changing the emission
contract](OPERATIONS.md#changing-the-emission-contract) for the order of a
rollout.

`urdr.WithRequiredProcessing()` is for work that the business cannot omit:

```go
billing := urdr.NewAction(app, "billing", urdr.WithRequiredProcessing())
urdr.On(billing, orders, (*orderv1.OrderEvent).GetPlaced, "charge", charge)
```

From then on the Cell stores `Placed` only while `charge` has an owner. A
release that takes the handler out keeps the obligation, and the old name
keeps its events. To end it, pass `ops.WithEndedProcessing("billing",
"charge", "order")` to `ops.BeginEmissionChange`. The processing ID is empty for
a View. To give the work to another Action or to another registration of this
one, hand the group over.

#### Handing a group over

A View or an Action keeps the registration of its first start. A release that
changes its handlers, event cases, revision, order or batches takes the group
over with an operation:

```go
billing := urdr.NewAction(app, "billing", urdr.WithRequiredProcessing(), urdr.WithHandlerVersion(2))
urdr.On(billing, orders, (*orderv1.OrderEvent).GetPlaced, "charge", charge)
urdr.On(billing, orders, (*orderv1.OrderEvent).GetCancelled, "refund", refund)

change, err := ops.BeginEmissionChange(ctx, app, "billing-2", ops.WithReplace(billing))
if err != nil {
    return err
}
return change.Complete(ctx)
```

`ops.WithSplit(billing, mail)` also moves the processing IDs that `mail`
registers from `billing` to the new Action `mail`. Both go on where `billing`
stopped. Each gets the streams that `billing` had parked.

- The group keeps its position, its parked streams and the records of its
  effects. An effect key contains the processing ID, so it stays the same.
  Handlers that are new in the group get the events that the group has not
  passed yet, and none from before.
- `Complete` stops new grants, waits until the workers are done or their
  grants have run out, and activates the new owner. The group handles nothing
  meanwhile, but events are stored as usual unless something else in the change
  closes them. It takes one lease at most after a worker has crashed.
- A worker of the former release that goes on later cannot acknowledge, record
  an effect or a step, or change a timer. It cannot be kept from a request that
  it has already sent, so the destination still has to deduplicate.
- An effect without a known outcome (`Send`) stays with the release that
  sent it. `Complete` waits until that one has found out.
- A skip that is recorded goes with the group. New skips are refused from the
  moment that `Complete` stops the grants until the new owner is active.
- Results of steps and timers belong to the processing ID and go with
  it. The new release reuses a recorded result for a parked event, so the step
  has to keep its name and type.
- Handlers that share timers through `WithTimersOf` stay in one Action.
  `ops.BeginEmissionChange` refuses a split that separates them, because the owner
  of a timer checks the order of its changes in one group.
- A condition on a [View](#actions-that-wait-for-a-view) goes with its handler.
  An event that waits also waits in the new Action. A condition that the
  handler did not have, or `WithPublicView` in place of `WithAppliedView`,
  holds for the events after the change only, because the handler can have run
  without it before. Its events are closed until the former release has handled
  all that are stored.
- A handler or an event case that the new registration leaves out has to be
  named with `ops.WithEndedProcessing`. Required work is different: without the
  name, the former release handles what is stored, and then nobody can store
  these events until a release takes the work up again. This is what going back
  to an older release does. A handler of required work that becomes optional
  counts as left out, so name it if the work may be omitted from now on. An
  optional handler that becomes required obliges the events that are stored
  after the change.
- An Action splits only if it handles streams on their own. One with
  `WithMaxParked(0)` keeps the order of a shard. A View cannot split. A View
  cannot become an Action, and an event union cannot change.
- One operation changes up to 16 groups, including those that split off.

Processes of both releases can run all the time. A group stands by in `Run`
while the Cell has another registration for it, and `Err` says so. It starts
once an operation gives it to this release. The former release stops taking
work then, and takes it up again if an operation gives the group back.
`Migrate` fails before the handover, so run it afterwards. A tracked View
changes by a new [generation](#tracked-views) instead.

#### Renaming a handler or an effect

The Cell finds the work of a handler by its processing ID, and an effect or a step
by its name. To give them other names in the code, tell urdr the stored ones:

```go
urdr.On(orderMail, orders, (*orderv1.OrderEvent).GetPlaced, "order-confirmation", confirm,
	urdr.WithStoredName("mail"),
	urdr.WithStoredEffect("confirmation", "mail-sent"))
```

In `confirm`, `a.Effect("confirmation")`, a send or a step with that name is then
what `mail-sent` was in the former release. The registration does not change, so
this needs no operation. Releases with the old and the new names can run together,
and you can go back. Timers go on too, and `WithTimersOf` takes the new name of
their handler. The Action keeps its own name.

- The stored name is the **first** one that the handler or the effect ever had. It
  stays the same at a second rename: only the name in the code changes.
- Keep `WithStoredName` for good. Without it the handler is another one, and the
  start is refused as for any changed registration.
- Keep `WithStoredEffect` too. Without it the effect is a new one. An event that an
  earlier release began then does it again, and a system that you gave
  `a.Effect(name)` sees a new key.
- No other handler, and no other effect or step of the handler, can use a stored
  name. Registration panics, and so does a call with the stored name of a renamed
  effect. An effect and a step with the same name are renamed together.
- Logs, `urdr pending-sends`, `urdr scheduled` and the console show both names. The
  operations of package `ops` take the stored one.

This is only for a change of the name. To have a rejected command decided again,
give the send a new effect name without `WithStoredEffect`.

#### Changing a step

A release can find a step that another one has recorded, before or after it: they
run together during an update, and you can go back. So the message that
`urdr.StepResult` records is a stored format, like an event. Keep its type **for
good**, however much the handler changes. A message that you rename or move to
another package has another type.

- **The handler needs another message.** Go on recording the former one. Convert to
  it in the function, and from it afterwards:

  ```go
  receipt, err := urdr.StepResult(ctx, a, "charge", func(ctx context.Context) (*paymentv1.Receipt, error) {
  	charge, err := payments.Charge(ctx, a.Effect("charge"), placed.GetTotal())
  	return receiptOf(charge), err
  })
  if err != nil {
  	return err
  }
  charge := chargeOf(receipt)
  ```

- **The handler needs one more field.** Add it to the same message, under the rules
  for any protobuf message. A step of a former release has it empty. Decide what
  that means: use a default, or ask the other system again with the same key.
- **The handler needs the result no more.** Keep `urdr.StepResult` and ignore what
  it returns. Do not change it to `urdr.Step`.
- **The handler needs a result of an `urdr.Step`.** Keep the `Step`, which has left
  no result. Get it with a `StepResult` of another name, from the other system with
  the same idempotency key:

  ```go
  if err := urdr.Step(ctx, a, "charge", charge); err != nil {
  	return err
  }
  receipt, err := urdr.StepResult(ctx, a, "receipt", func(ctx context.Context) (*paymentv1.Receipt, error) {
  	return payments.Receipt(ctx, a.Effect("charge"))
  })
  ```

If a release does change the type, `StepResult` fails for the events with a step of
the other one. The error names the step and both types. Nothing runs again, and the
event is not lost: it waits, whatever the handler returns and also with
`WithGiveUpAfter` or `WithMaxRetries`. Only an operator can skip it. Go back, or
deploy a release that keeps the recorded type, and the event goes on.

The wrong release may have recorded steps in its own type. The release that
replaces it must then read both. When `StepResult` fails with
`FailedPrecondition`, call it again with the same name and the wrong type. Its
function only returns the first error. It runs when no step is recorded, so the
error was the one of the other system:

```go
receipt, err := urdr.StepResult(ctx, a, "charge", charge)
if connect.CodeOf(err) == connect.CodeFailedPrecondition {
	var wrong *paymentv1.Charge
	wrong, err = urdr.StepResult(ctx, a, "charge", func(context.Context) (*paymentv1.Charge, error) { return nil, err })
	receipt = receiptOf(wrong)
}
if err != nil {
	return err
}
```

The type of a step is not part of the registration, so no start can refuse the
change. Find it in the tests of the application. For each step that a former release
records, run the handler on that record:

```go
got := urdrtest.React(t, fulfilment, orders, placed,
	urdrtest.RecordedResult("charge", paymentv1.Receipt_builder{Id: "receipt-1"}.Build()))
if got.Err != nil {
	t.Fatal(got.Err) // Another type than the recorded one.
}
```

## 9. Telemetry, Status, and Administration

Handlers need nothing from package `github.com/mashiro/urdr/ops`. It is for
whoever runs the application: a deployment job, an operator tool or a test calls
its functions on an App with the registrations of the running one. The CLI and
the console offer the common ones without code.

- **OpenTelemetry**: pass `urdr.WithExtensions(otel.New(otel.WithServiceName("cart")))`
  to emit traces (with `urdr.position`, `urdr.token`, `urdr.stream`,
  `urdr.version`), metrics, and OTLP logs. A process without an `App`, such
  as a gateway that only routes requests, sets up the same SDK with
  `stop, err := otel.Start(ctx, otel.WithServiceName("gateway"))`.
  The extension sets the SDK up when the `App` serves. To trace what runs
  before that, `app.Migrate` above all, set the SDK up first with
  `otel.Start` and pass the extension `otel.WithoutSDKSetup()`, as
  `otel.Startup` does for `urdr.Config.Telemetry`.
- **Command outcomes**: `urdr.outcome` on a command's span and metrics is
  `accepted`, `rejected` (recorded), `replayed`, `denied`, `stale` (another
  `expected_version`), `overloaded`, `undecided` (a `Lookup` without a
  decision), `prepared` (a question before a new request) or the Connect code of any
  other error. `urdr.queue_us` on the span is how long the command waited for
  its turn on the stream.
- **Status & health**: `ops.ReadStatus(ctx, app)` returns aggregated `TotalEvents`,
  `Behind`, `Lag`, `Parked`, `Paused`, `HandlerVersion`, and `Err` (with `Failing`, the event's position) for
  every View, Action and relay. It also has what is
  [unresolved](OPERATIONS.md#what-is-unresolved): the oldest open event, full
  parking, events that wait for a View, tracked sends without a result, operator
  skips, whether a handover froze the group (`Frozen`), the state of the
  audit, the operations in progress and the ledgers that the Cell requires
  (`Ledgers`). `app.Check()` checks database connectivity.
- **Admin server & web console**:
  ```go
  urdr.AdminServer("127.0.0.1:9090",
    urdr.AdminStreams(carts),
    urdr.ServeReflection(),
    admin.Console("/"),
  )
  ```
  `urdr.AdminStreams(app.Streams()...)` lets it read every stream type of
  the application.
  Or serve from a migrated Cell via `admin.Serve(ctx, addr, cell, opts...)` / `admin.Standalone(cell, opts...)` with `admin.BasicAuth` or `admin.AuthFunc`.
  For a company login, put an authenticating proxy in front, or call an OIDC library in `admin.AuthFunc`.
- **CLI (`cmd/urdr`)**: operates `AdminService` over Connect.
  Application administration commands include
  `status`, `pause`, `resume`, `handler-version <relay> <version>`,
  `skip [--event <position>]`,
  `parked <name>`, `requests [--operation <id>] [--since <time>] [--until <time>]`, `scheduled`,
  `unschedule [--give-up] <key>`, `rebook <key> --evidence <text>`, `evidence`, `streams`, `read`, `event <position>`, `state`,
  `watch [--cursor <tok>]`, `proto <dir>`, `new <dir>`.

## 10. The application & Testing

The [starter server](../examples/starter/cmd/server/main.go) passes
`urdr.Run` its database opener and a function that registers the
application. The function takes a Cell and App options and returns an App
and a `urdr.Server`. See [tasks.New](../examples/starter/tasks/tasks.go)
for the service and admin options and [cart.New](../examples/cart/cart.go)
for a local index restored by `AfterMigrate`.

```go
func main() {
    urdr.Run(urdr.Config{
        Open:      postgres.Open,
        App:       tasks.New,
        Telemetry: otel.Startup("starter"),
    })
}
```

Settings that differ between environments come from environment variables.

| Environment variable | Use |
| --- | --- |
| `DATABASE_URL` | The storage, passed to `Config.Open`. Required. |
| `ADDR` | The address to serve on. `127.0.0.1:8080` by default, which only this host reaches. Set `:8080` to serve others, as in a container. |
| `ADMIN_ADDR` | The admin server's address when `Server.Admin` is non-nil. `127.0.0.1:9090` by default. Keep it private. A malformed one stops startup even without `Server.Admin`. |
| `CORS_ORIGINS` | The browser origins to allow, separated by commas, or `*` alone. None by default. They add to those of a `urdr.CORS` in `Server.Services`; `*` in one and other origins in the other stop startup. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Where `otel.Startup` sends traces, metrics and logs. To send one signal, set its own variable instead, such as `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` or `OTEL_TRACES_EXPORTER`. A signal without a destination is not sent. The SDK reads its usual `OTEL_*` settings. |

`Run` takes the variables that are not set from files in the working
directory. `urdr new` writes `.env` for local development:

```sh
DATABASE_URL=postgres://postgres:urdr@127.0.0.1:55432/postgres?sslmode=disable&pool_max_conns=20
ADDR=127.0.0.1:8080
```

| File | Use | Git |
| --- | --- | --- |
| `.env.local` | Your own settings and secrets | Ignored |
| `.env` | Settings the team shares, without secrets | Committed |

The first to set a variable wins. `Run` also reads files for one
environment, which `APP_ENV` names (`development` by default). The order is
`.env.development.local`, `.env.local`, `.env.development`, `.env`. With
`APP_ENV=test`, `.env.local` is left out so that tests run the same for
everyone. Set `APP_ENV` in the environment, not in a file. Missing files are
skipped.

- A variable set in the environment wins over the files. One set to nothing
  counts as set and gets its default.
- [godotenv](https://github.com/joho/godotenv) reads the files, as lines
  of `KEY=value` or `KEY: value`. Put a value with a `$` in single quotes.
  Elsewhere `$NAME` stands for a variable set earlier in the same file, and
  for nothing if there is none: it sees neither the environment nor the other
  files. Write comments on lines of their own: one after a value, above all
  an empty value, may become part of it.
- A malformed file stops startup. The error names it but does not show its
  text.
- `Run` sets the variables in the process's environment, so `Config`'s
  functions can read the application's own settings there. Code in `main`
  before `Run` does not see them.

`urdr.RunContext(ctx, cfg)` returns errors and installs no signal handlers.
It reports independent configuration errors together, starts optional
telemetry, opens storage and calls `cfg.App(cell, opts...)`. Use
`urdr.New(cell, opts...)` and leave both objects open. It then calls
`app.Migrate`, `app.Check`, optional `Server.AfterMigrate` and `app.Serve`
in order. It closes the App and then the Cell, even on startup failure,
and gives telemetry ten seconds to flush independently of cancellation.
Cleanup errors join the original error. `urdr.Run` cancels on interrupt
or SIGTERM and prints errors to stderr before exiting with status 1.

`otel.Startup` instruments migration and RPCs with one SDK. The cart
example also passes a pgx tracer to its PostgreSQL driver.

### Running background work in its own processes

By default every process serves requests and runs the Views, Actions, relays
and scheduled commands. To scale or deploy them separately, register the same
application in both and choose what each one runs:

```go
// API serves requests and leaves the background work to Worker.
func API(cell urdr.Cell, opts ...urdr.Option) (*urdr.App, urdr.Server) {
    app, server := New(cell, opts...)
    server.Services = append(server.Services, urdr.RunWith(urdr.Only()))
    return app, server
}

// Worker runs all background work. It serves only GET /readyz.
func Worker(cell urdr.Cell, opts ...urdr.Option) (*urdr.App, urdr.Server) {
    app, _ := New(cell, opts...)
    return app, urdr.Server{}
}
```

Give each its own `main` that passes the function as `urdr.Config.App`, with
the same `DATABASE_URL`. On one host they also need different `ADDR`s.

- To give one slow Action its own processes, name it with
  `urdr.RunWith(urdr.Only(notifier))` there and `urdr.Except(notifier)`
  elsewhere. Work that no process runs waits, including scheduled commands.
- `Await` works in the API for a View that a worker runs. An index kept
  in memory does not, so use a shared destination.
- Separate processes do not protect events during a rolling deploy. Two
  releases of a relay still share one position. See
  [Changing what a relay publishes](OPERATIONS.md#changing-what-a-relay-publishes)
  for the deployment order.

### Adding authentication

The starter accepts requests without credentials. Before exposing it
publicly, verify requests in HTTP middleware. Here `verifySession` is
your application's session check. It returns a verified actor ID and a
boolean indicating success.

```go
func authenticate(next http.Handler) http.Handler {
    return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        actor, ok := verifySession(r)
        if !ok || actor == "" {
            http.Error(w, "unauthenticated", http.StatusUnauthorized)
            return
        }
        next.ServeHTTP(w, r.WithContext(urdr.WithActor(r.Context(), actor)))
    })
}
```

Add the middleware to `urdr.Server.Services` in `tasks.New`.

```go
Services: []urdr.ServeOption{
    tasksv1connect.ServeTaskService(server),
    urdr.Middleware(authenticate),
},
```

Read the actor with `urdr.ActorFrom(ctx)`. Use [`urdr.WithAuthorization`](#3-wiring-a-command-rpc)
to check command permissions even on replay. Check access in queries too.
The separate admin listener needs its own protection.

### Manual startup

To manage storage and the App separately, use the lower-level APIs.

```go
cell, err := postgres.Driver{Options: []postgres.Option{
    postgres.WithShards(64),
    postgres.WithOutcomeRetention(7 * 24 * time.Hour),
}}.Open(ctx, os.Getenv("DATABASE_URL"))
if err != nil {
    return err
}
defer cell.Close()
app := urdr.New(cell,
	urdr.WithExtensions(otel.New(otel.WithServiceName("cart"))),
	urdr.WithMaxAttempts(5),
	urdr.WithMaxQueued(128),
	urdr.WithStateCache(64<<20),
)
```

- `app.Migrate(ctx)`: creates urdr's tables, persists/verifies `shard_count`,
  and seeds new subscribers. Applications migrate their own databases.
- `app.Run(ctx, opts...)`: unlike `urdr.Run`, serves nothing. It runs
  Views, Actions, relays and scheduled commands (`urdr.Only(...)`,
  `urdr.Except(...)`, `urdr.Schedules`).
- `app.Serve(ctx, addr, opts...)`: starts extensions, runs `app.Run`
  (configured via `urdr.RunWith`), and serves Connect/gRPC/gRPC-Web over
  HTTP/1.1 + h2c with `GET /readyz`. Use `app.Handler` / `app.AdminHandler`
  / `httpjson.Handle` / `httpjson.HandleQuery` to integrate with custom
  HTTP servers or web frameworks.
- `app.Close()` (an `io.Closer`) stops the App and releases what it
  owns. It ends the contexts of running `Run` and `Serve` calls, waits for
  them to return, stops the status metrics and closes what
  `urdr.WithCloser(c)` handed to it, in reverse order. The caller closes
  a Cell passed to `urdr.New` after `app.Close()`, unless ownership was
  transferred with `WithCloser`. `urdr.Run` closes both for you.
  The first call returns the closers' errors joined; later calls wait for
  it and return nil, as `sql.DB.Close` does. Afterwards `Run` returns at
  once and `Serve` returns `urdr.ErrClosed`; commands and reads still go
  to the storage, which fails if `Close` closed it. Do not call it from
  the App's own handlers, which it waits for. On a nil App it returns an
  error wrapping `fs.ErrInvalid`.
- **PostgreSQL options (`store/postgres`)**:
  - `postgres.WithShards(n)` (default 64)
  - `postgres.WithOutcomeRetention(d)` retains explicit command IDs forever
    by default. Positive durations below ten seconds round up to ten seconds.
    Each outcome keeps the time that applied when it was recorded.
    Internal results expire after one hour or the shorter configured duration.
  - `postgres.WithTokenLifetime(d)` (default 24 hours) sets the query period of
    [command tokens](#command-tokens).

### Testing

- **Pure handler tests (no database)**:
  `urdrtest.Decide`, `urdrtest.DecideWith`, `urdrtest.Decide2`,
  `urdrtest.Decide2With` with `.Then(events...)` / `.ThenRejected(code)` and
  options `urdrtest.WithActor`, `urdrtest.WithNow`, `urdrtest.WithID`,
  `urdrtest.WithIDs`, `urdrtest.Upcast`.
- **Pure View and Action tests (no database)**:
  `urdrtest.React` with `urdrtest.Rejecting`, `urdrtest.Recorded`,
  `urdrtest.RecordedResult`, `urdrtest.Sent`, `urdrtest.ThenSent`,
  `urdrtest.Scheduled`, `urdrtest.Canceled`. For a handler that takes the
  state, `urdrtest.WithHistory(events...)` gives the earlier events of the
  stream.
- **The other side of a command client**: `urdrtest.Destination(handle)` wraps
  a function as the RPC of an application that remembers its decisions, for
  tests of a `CommandClient` or `RemoteCommand` without that application. It
  returns the command service, which a generated constructor takes:
  `cartv1.NewCartServiceAddItemRemote(app, urdrtest.Destination(handle))`.
- **App tests without an event database or cgo**. Pass
  `urdrtest.NewCluster()` to `urdr.New`. To configure retention
  and log width use `urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{
  Shards: 4, OutcomeRetention: time.Minute})`.
  Commands, snapshots, `History`, `HistoryBefore`,
  `Replay`, `Observe`, `ObserveTo`, `ObserveBatch`, `Await`, `ops.ReadStatus`,
  `urdrtest.Run(t, app)`, and `urdrtest.Settle(t, app)` all run in-process.
- **Starting a test from events**: `urdrtest.Given` stores events in a stream
  of the App, without the commands that lead there. A test of the service then
  covers what `urdrtest.Decide` leaves out, such as authorization and the
  stream rule of a request. Call it after `app.Migrate`. Views and Actions handle the
  events like any others.

  ```go
  urdrtest.Given(t, app, orderv1.OrderStreamType, "42", placed, paid)
  _, err := client.ShipOrder(ctx, ship("42"))
  ```
- **PostgreSQL integration tests**:
  `postgrestest.Open(t)` or `postgrestest.Pool(t)` (package
  `store/postgres/postgrestest`) creates an isolated PostgreSQL
  database per test on `URDR_TEST_POSTGRES_URL` and drops it in
  `t.Cleanup`. Open accepts PostgreSQL options. For example,
  `postgrestest.Open(t, postgres.WithShards(4))` keeps status checks
  small while exercising multiple shards.
  Use `urdrtest.Run(t, app)` and `urdrtest.Settle(t, app)`
  instead of sleeping. Use `redistest.Client(t)` + `redistest.Prefix(t)`
  for Redis publisher tests.

## 11. What the compiler checks

| Mistake | Caught by |
| --- | --- |
| Returning another stream type's event | compiler (`[]E`) |
| Handling another stream type's event in `Apply`, `Observe` or `On` | compiler (`Which…()`, `Delivery[E]`) |
| Binding a handler to a stream of another state type | compiler (`Decide[S, E, C]`, `Decide2`) |
| Answering a two-stream RPC from a one-stream command | compiler (`*Command[Both[A, B], C]`) |
| Using an admin option on `app.Serve` or a serve option on `AdminServer` | compiler (`ServeOption`, `AdminOption`) |
| Sending a command, running a step or setting a timer outside of an Action's handler | compiler (`ActionContext`) |
| Serving a query that needs evidence with one that only waits for passage | compiler (`AppliedHandler`) |
| Writing a tracked View through another kind of database transaction | compiler (`TrackedView[Tx]`) |
| Missing an event case in a `switch` | `exhaustive` linter |

## 12. Packages

One Go module: `github.com/mashiro/urdr`. Heavy dependencies (`pgx/v5`,
`go-redis`, `franz-go`, OpenTelemetry SDK) live only in the packages that
need them — never in `urdr`, `store` or `publish`.

| Package | Contents |
| --- | --- |
| `github.com/mashiro/urdr` | Core CQRS + ES API: `App`, `Stream`, `Command`, `Observe`, `ObserveTo`, `ObserveBatch`, `ApplyOnce`, `Receipts`, `NewTrackedView`, `ProjectBatch`, `AppliedQuery`, `ViewStore`, `ViewOmissionStore`, `Cell`, `CellSetup`, `CellSubscribers`, `CellInspect`, `CellState`, `CellAtomic`, `Connect`, `Run`, `RunContext`, `Config`, `Server`, `Unique`, `UniqueTx`, `StreamRef`, `NewList`, `By`, `Ascending`, `Descending`, `WithListVersion`, `WithFormerList`, `WithSameRowsAsState`, `RowsBy`, `LoadBoth`, `Loaded`, `View`, `Action`, `Relay`, `Destination`, `StateQuery`, `AwaitQuery`, `Awaiter`, `Paginate`, `ServeEvents`, `Expose`, `Authorized`, `AdminServer`, `WithCloser`, `ErrClosed`, `TokenExpired`, `BeforeRestore` |
| `github.com/mashiro/urdr/store` | Values shared by adapters including `StreamRef`, `Record`, `UniqueOp` and `Position` |
| `github.com/mashiro/urdr/store/postgres` | PostgreSQL Cell (`pgx/v5`) with `Open`, `Driver`, `NewCell`, `Option`, `WithShards`, `WithOutcomeRetention`, `WithTokenLifetime`, `OpenRecovery` |
| `github.com/mashiro/urdr/store/foundationdb` | FoundationDB cluster client (cgo and native client) with `Open`, `Driver`, `OpenDomain`, `Option`, `OpenRecovery` |
| `github.com/mashiro/urdr/ops` | For whoever runs the application, not for its handlers: `ReadStatus`, `Pause`, `Resume`, `ListParked`, `SkipFailed`, `BeginEmissionChange`, `PrepareLists`, `CheckLists`, `RetireLists`, `BeginSwitch`, `BeginRebuild`, `BeginErasure`, and the records and lookups that a restore needs: `RecordTimers`, `RecordWork`, `RecordSkips`, `ReconcileSend`, `ConfirmWork`. `CheckRemotes` tells whether a release can leave out a `RemoteCommand` |
| `github.com/mashiro/urdr/recovery` | Isolating, inspecting and resuming the storage of a Cell after a restore: `Storage`, `Report`, `Approval`, `NewEpoch`, `EpochRegistry`, `EpochDirectory`. Evidence outside the backups: `TimerLedger`, `TimerDirectory`, `ReviewTimers`, `SkipLedger`, `SkipDirectory` |
| `github.com/mashiro/urdr/store/postgres/postgrestest` | Isolated per-test PostgreSQL database helper: `Open`, `Pool`, `URL` |
| `github.com/mashiro/urdr/celltest` | Cell contract suite: `Run`, and `RunRestore` for a storage that is restored |
| `github.com/mashiro/urdr/publish/redis/redistest` | Per-test Redis helper |
| `github.com/mashiro/urdr/receipts/postgres` | Receipts of `ApplyOnce` and evidence of tracked Views (`Views`) for a read model written through `pgx/v5` |
| `github.com/mashiro/urdr/publish` | Broker publisher contract: `Publisher`, `Message`, `Header` |
| `github.com/mashiro/urdr/publish/kafka` | Kafka `Publisher` (`franz-go`) |
| `github.com/mashiro/urdr/publish/redis` | Redis Streams `Publisher` (`go-redis/v9`) |
| `github.com/mashiro/urdr/publish/publishtest` | Publisher contract test suite |
| `github.com/mashiro/urdr/urdrtest` | Unit and integration testing helpers |
| `github.com/mashiro/urdr/httpjson` | Plain HTTP+JSON adapter for external web frameworks |
| `github.com/mashiro/urdr/subscriber` | Go client for `EventService` with opaque shard cursors |
| `github.com/mashiro/urdr/admin` | Embedded web console, `Standalone`, `Serve`, `BasicAuth`, `AuthFunc` |
| `github.com/mashiro/urdr/otel` | OpenTelemetry SDK extension |
| `github.com/mashiro/urdr/cmd/protoc-gen-urdr` | Code generator for command/query wiring and event unions |
| `github.com/mashiro/urdr/cmd/urdr` | Operations CLI, `urdr proto` and `urdr new` |
| `github.com/mashiro/urdr/cluster` | HTTP storage handler for `urdr.Connect` |
| `github.com/mashiro/urdr/proto` | Embedded `.proto` files (`urdr/v1` and `buf/validate`) |
| `github.com/mashiro/urdr/gen/urdr/v1` | Generated Go protobuf and Connect bindings |
| `github.com/mashiro/urdr/examples/cart` | Shopping-cart example application |
| `github.com/mashiro/urdr/examples/orders` | Order list by customer, with a receipt mail |
| `github.com/mashiro/urdr/examples/starter` | Generated `urdr new` starter application |
| `github.com/mashiro/urdr/tests` | Integration suite across Cells, PostgreSQL crash tests and benchmarks |

## 13. The adapter contract

A Cell combines a sharded event log, command outcomes, conditional state,
subscriber grants and inspection. The operational methods use the generated
[storage messages](../proto/urdr/v1/cluster.proto). Run `celltest.Run(t, open)`,
`celltest.RunRestore` and the application suite in `tests/` for each adapter.

- A stream belongs to one shard. A position is an encoded `store.Position`
  with the source, the epoch, the shard and a key. The keys of one shard
  increase byte by byte in the order of its events, also from one epoch to the
  next. There is no global event order. An adapter chooses its keys and its
  number of shards. Keys can have gaps and different lengths, and no code
  outside the adapter depends on them.
- Every log has at most `store.MaxShards` (1024) shards, because workers and
  operator lists visit each shard and a cursor can hold a position for each. A
  source has at most `store.MaxSource` (512) bytes, an epoch at most
  `store.MaxEpoch` (13) and a key at most `store.MaxKey` (255). The longest
  position then has about 1,000 characters and the longest cursor about
  360,000. A position becomes part of other keys, whose length a database
  limits. A receipt is one position. The state key of a step holds one between
  two digests. A client refuses a Cell or a position beyond these limits. An
  adapter can have lower ones.
- An adapter converts its keys and checks their size and range itself. It
  refuses a position with a key that it could not have issued with
  `InvalidArgument`, wherever a request uses one. Before it refuses a position
  or a token because of the epoch, it makes sure that its own epoch is still the
  one of the storage, and otherwise returns `DATABASE_RESTORED`. It must accept
  a `caused_by` of any other storage. `CaptureReplay` and `ReadLatest` check
  every position in `resume_positions` before they read the log.
- A decision checks each stream's expected version and deletion marker,
  commits events, unique changes and snapshots together, and saves the
  resulting versions and token or the structured rejection. A repeated ID
  recovers that outcome. The first stream owns the ID for a pair.
- Every shard has a control record with the epoch and the version of the
  emission contract. Check it in each transaction that writes the shard, in
  the order of the shards, and check the decision against that version. An App
  sends what it knows in `CommitDecisionRequest.emission`. A decision without
  it can store events only of stream types that the contract does not have.
  `internal/emission` has the rules and the operation for every Cell.
- History, inspection, replay and delivery pages can end early at a
  byte limit. Follow the continuation position or version even when
  fewer events arrive than requested. The last replay page continues at the
  requested end. `Stream.Replay`, subscriptions and watches stop with
  `DataLoss` before they use a page that repeats or reorders events, passes
  the end, names another shard or does not advance. They cannot see that a
  page leaves out an event, because keys have gaps.
- After a stream is deleted, execution and ordinary outcome reads return
  `STREAM_DELETED`. For a matching prepared request, `Command.Lookup` can
  still reconcile a prepared decision after either target is erased, even
  after ordinary outcome retention. Keep the exact request with its original
  deadline. An erased target with no matching record cannot prove that the
  request failed. The Cell adds
  an `ErasedDecision` detail with only the epoch, versions and whether it
  rejected the request. Neither the token nor the rejection body is returned.
- `Identity` returns the source, the epoch of the database and how long
  explicit outcomes are kept. The source never changes. A restore starts a new
  epoch.
- A commit names the source and epoch it was decided for. The Cell refuses
  another source (`SOURCE_MISMATCH`) or epoch (`EPOCH_ENDED`) before it
  looks for an earlier outcome or writes anything. A lookup for an earlier
  epoch returns an outcome it finds with the epoch it was committed in, and
  refuses only a miss.
- A lookup miss may include a history page after the cached prefix.
  A snapshot is usable only with the requested state version. Reading a
  replayed result pins the fold to the original versions.
- State entries have versions. One conditional write applies a list of
  changes on one shard together. A missing entry has version zero. Step
  results, timers and the record of what operators did use these entries.
- Each Cell chooses how to keep failures. `Ack` records them, and
  `PullDelivery` returns the one that a grant retries. `ReadFailure` returns
  the first one for the status, and `ListParked` pages through the parked
  streams.
- `SkipFailure` gives up on a failed event. A skip has to hold until the
  subscriber has passed the event, whatever else fails before. `PullDelivery`
  marks the skipped events of a grant, which the worker leaves out.
- `ChangeTimer` changes a timer, its due index, its committed firing and the
  record of a reservation in one transaction. Only the events of one stream
  change a timer, in the order of their versions, and only under the grant
  that delivered them. The last change survives cancellation and firing.
  `ApplyState` refuses the entries of timers.
- Each subscriber can hold one current grant per shard. Ack advances
  through the whole grant by default. Set `through_position` to the last
  completed event to acknowledge only a prefix and release the suffix.
  Upgrade HTTP Cell servers before workers. `urdr.Connect` and HTTP
  `Migrate` require `DescribeCellResponse.supports_parked_streams` and return
  `FailedPrecondition` if it is missing or false. For a prefix or a
  failure, the HTTP client sends the grant ID in `prefix_grant_id` and
  leaves `grant_id` empty. A server that ignores the new fields cannot
  acknowledge the grant. Callers of `Cell.Ack` always use `grant_id`.
  `park` names the failed events whose streams wait, and `blocked` the one
  that stops the shard.
  If a worker disappears, another can pull the work after
  expiry. Renewals are bounded. A pause prevents new grants. Progress reads
  report the total, unacknowledged count, age of the oldest unread event
  and pause state.
- Inspection pages follow storage order. Use the supplied cursor and avoid
  ordering stream IDs across pages. Replay captures each shard's end and
  reads through those positions without advancing a live subscriber.

See [Independent storage service](#independent-storage-service) for the
configuration handshake, position functions and RPC behavior.

## Views and Actions

A View keeps a read model and an Action does external work, as in
[Reacting to events](#6-reacting-to-events). Each has its own checkpoint,
pause, retries and initial position. Use `Only` or `Except` to run them in
separate processes. The default start is `FromBeginning()`. Use
`WithStart(FromNow())` for future events only. To start at a time, read from
the beginning and return early for an event whose `RecordedAt` is before it.
The first successful start fixes the position. A restart never resets it.

A processing ID is unique across Actions in one Cell. Register up to 256
handlers per group. Use generated case getters with `On` and `ObserveTo`.
Handlers of an Action run in order. A failure can repeat earlier effects. Give
independent work separate groups. A View accepts one observer per stream type or
a single batch observer. Use `urdrtest.React` to exercise either group without a
database. Set `Envelope.Position` there for a handler that sends, sets a timer or
calls `Effect` or `ItemEffect`, since the key derives from it.

#### Operating recorded sends

The sender's Cell records every [remote send](#independent-databases-and-durable-remote-commands)
of an Action.

The operator API `ListPendingSends` lists tracked sends awaiting a decision
in the source Cell. `limit` defaults to 50 and cannot exceed 100. Pass
`next_cursor` as `cursor` on the next request. A cursor belongs to one
epoch. Results are ordered by shard and effect key. Pages can change during
delivery. The response includes the latest attempt number and its start
time but no command data. It cannot prove that the destination received or
rejected the command.

To preserve choices and tracked sends across a rollback, call
`ops.RecordWork(ctx, action, recovery.WorkDirectory(path))` before starting
and check the returned error. Use an absolute path on durable shared
storage outside the backup set. The directory holds private requests,
Step results, group contracts and decisions. All replacement owners must use the same
ledger. The Action waits for durable evidence before returning a Step
result, making an attempt or reporting a confirmed outcome. An unavailable
ledger stops processing at that point. A Step function that writes to
another system still needs its own idempotency key.

An Action that already runs gets a ledger with `ops.WithReplace`, after its tracked
sends have an outcome. Take a new backup then. An older one does not name the
ledger, and `RestoreWork` refuses it. See
[the conditions](OPERATIONS.md#begin-to-record-the-work-of-a-running-action).

During isolation, `ops.ConfirmWork(ctx, bank, ledger, source, key)` can retrieve
a lost reply from the original destination. `recovery.ReviewWork` lists the
entries whose event or Action the backup does not have, and
`recovery.ReconcileWork` records in the ledger how an operator accounted for
each. Use `recovery.RestoreWork(ctx, storage, epoch, operation, ledger)` to
restore the original choices and decisions. See [the recovery procedure](OPERATIONS.md#restore-action-work-from-a-ledger).

While the Action is paused or frozen for a handover, an operator can
record the destination's decision for a row.

```go
decision, err := ops.ReconcileSend(urdr.WithActor(ctx, "ops"), bank, action, send)
```

`action` is the registered Action on an App with the source Cell, and `bank`
the `RemoteCommand` it sends with. The App need not run. The call looks the
stored request up at the destination and records its decision. It never sends
the command, acknowledges the event or replaces a decision. It fails while a
worker holds a grant, and when the destination has no decision. The handler
gets the decision from `Send` once the Action is resumed. See
[the procedure](OPERATIONS.md#reconcile-a-send-of-a-paused-action).

If the destination forgets old decisions, pass
`urdr.WithDecisionArchive(lookup)` to the constructor of the `RemoteCommand`. The callback
has type `func(context.Context, *urdrv1.Resend) (*urdrv1.Decision, error)`.
Return the destination's original committed decision or nil if unavailable.
Only `ops.ReconcileSend` and `ops.ConfirmWork` use the archive. Authenticate the
operator and pass their name with `WithActor`. Ordinary delivery never
calls the archive.

A fixed group has an immutable registration. Use `WithHandlerVersion(n)`
to declare a code revision, including changes to upcasting or destination
semantics. A different revision refuses to start under the same name.
Batch and single-event registration cannot be interchanged. By default a
failed stream may be parked while others advance. Use `WithMaxParked(0)`
to stop the entire shard at a failure. This choice is fixed. Positive
parking limits, worker counts and retry delays can change. The Cell cannot detect changes
inside Go functions. An operation can [hand a group
over](#handing-a-group-over) to another registration.
Use `WithRequiredProcessing()` for work that no later release may leave out by
mistake. See [Emission contract](#emission-contract).

The registration also names the event cases a handler takes. `On` and
`ObserveTo` take one case. `Observe` and `ObserveBatch` take every case of
the union, so adding a case to the `.proto` changes the registration of
those Views. Hand such a View over in the release that adds the case. If its
read model needs the former events again, give it a new name and let it build
from the beginning. Adding a handler to a group also changes its
registration. For another effect, it is simpler to add an Action with its own
name, processing ID and `WithStart`.

`Migrate` fails when a registration differs. `Run` goes on with the rest,
starts the group once an operation gives it to this release, and the group's
`Err` says what differs until then. `ops.ReadStatus`
shows what the Cell knows and not whether this process runs the group. See
[operating fixed groups](OPERATIONS.md#operating-fixed-groups).

Handlers are required by default. Returning `urdr.Skip` from a required
handler counts as a failure. Pass `urdr.WithOptionalProcessing()` as the
last argument of `urdr.On` to let just that handler return `urdr.Skip`
successfully. This choice is part of the registration. It does not remove
an existing emission obligation. For a new Action with
`WithRequiredProcessing`, only the required handlers become obligations.

The other handlers still run. If one fails or the Ack is lost, the optional
handler can run again. A pending tracked send must still be resolved.
For a failed event, `ops.SkipFailed(ctx, action, position)` and the admin
service can skip the event only if **all** handlers of its case in that
Action are optional. A required handler for another case does not prevent
a skip. Use `WithGiveUpAfter(d)` on the Action to make the same decision
after repeated failures for at least `d`. The duration is part of the
registration. A pending send blocks either operation.

A skip revokes the grant. The next worker sees the mark, passes over the
event and can repeat earlier work from the grant. A skip cannot retract
an external write. By default the mark and operation history are local
to the Cell.

Call `ops.RecordSkips(ctx, action, recovery.SkipDirectory(path))` before startup
to retain operator and automatic skips outside the backup, and check its
error. All owners of these processing IDs must use the same ledger. The
registration fixes the ledger's stable `Identity`. Implementations of
`recovery.ActionSkipLedger` and `recovery.SkipLedger` receive the expected
identity after the context on every write and scan. Check it against the
storage opened for that operation, even on an empty scan. A restart, a
replacement owner and a group split from a protected Action are refused
with another ledger or without one. An Action without a ledger can adopt one
in a replacement. The Cell cannot compare the ledger of a new group with
that of a former owner that gave up a processing ID. Use `ops.SkipFailed` with the exact
position. A standby process with a different contract cannot prepare a
skip. The Cell checks the contract and ledger again when committing it.
The admin service cannot supply this ledger and refuses the
skip. Retry an interrupted operation with the same position and actor.
After a restore, registration reads the ledger once and remembers the
confirmed positions for its processing IDs. A different handler at the
same position can still run.

`WithGiveUpAfter` on a View and `FromRelay` on a View or an Action panic at
registration. Pause stops new
grants and allows outstanding work to finish.

## Timers and reservations

A timer sends a command of the same Cell at a later time. The name of a timer
is its owner, the command and an ID that you choose. Set and cancel it from the
handlers of events:

```go
orderTimers := urdr.NewAction(app, "order-timers")
urdr.On(orderTimers, orders, (*orderv1.OrderEvent).GetPlaced, "expire-unpaid",
	func(ctx context.Context, a urdr.ActionContext, _ *orderv1.Placed) error {
		return cancelUnpaid.Schedule(ctx, a, "unpaid/"+a.ID, a.RecordedAt.Add(30*time.Minute),
			orderv1.CancelUnpaidRequest_builder{OrderId: a.ID}.Build())
	})
urdr.On(orderTimers, orders, (*orderv1.OrderEvent).GetPaid, "keep-paid",
	func(ctx context.Context, a urdr.ActionContext, _ *orderv1.Paid) error {
		return cancelUnpaid.Cancel(ctx, a, "unpaid/"+a.ID)
	}, urdr.WithTimersOf("expire-unpaid"))
```

- **Owner.** In an Action the owner is the processing ID, so the name does not
  depend on the group. `urdr.WithTimersOf` lets another handler of the same
  Action use the timers of an earlier one. The Cell stores this in the contract
  of the group.
- **One stream.** The first event that schedules or cancels a timer decides
  which stream owns it. An event of another stream fails with
  `FailedPrecondition`. When several streams should share a due time, send a
  command to one of them and let its events set the timer. The scheduled
  command can run on any stream of the Cell.
- **Order.** Changes apply in the order of the stream's versions, also when a
  cancellation is stored before an earlier event schedules the timer. The last
  change that an event makes to a timer counts. A redelivered event changes
  nothing. The time of its first delivery stays, and another command fails with
  `FailedPrecondition`. Derive the command from the event.
- **Firing.** When the command is due, the Cell commits that it fires and
  detaches it from the name. A cancellation that commits before this stops the
  command. A later one does not, and neither does a new schedule of the timer.
  Only a process that has the command and chooses its streams in the same way
  commits the firing. Until one runs, the command waits and can still be canceled.
  The command is tried until it is accepted, its rejection is recorded or its
  stream was deleted. Every attempt has the same command ID, so it takes effect
  once. The Cell keeps the outcome of a fired command without a time limit.
- **Skips.** A skip of a failed event keeps the timers that its handlers
  already set, and those of earlier events. Afterwards a worker that still
  handles the event can neither schedule nor cancel. If the event was meant to
  cancel a timer, cancel that timer yourself.

Outside of these handlers, make a reservation. Save it before the first call,
because it identifies the schedule in every later one:

```go
r, err := remind.NewReservation(ctx, "reminder/"+orderID)
// Save r, for example with the request that asks for the reminder.
status, err := remind.ScheduleAt(ctx, r, 0, due, req)
status, err = remind.Reserved(ctx, r, req)   // what became of it
status, err = remind.Unschedule(ctx, r, req) // cancels r and nothing else
```

One reservation holds a name at a time. Its generation grows with every
schedule, cancellation and firing. `ScheduleAt` takes the generation that the
caller expects: 0 for a new name, and otherwise `status.Current`. A call that
got no answer can be repeated with the same arguments. It then returns what
became of the reservation, such as `ReservationFired`, and never schedules it
again. Take the time from the request or from stored data, not from the clock.

| `ScheduleAt` returns | Meaning |
| --- | --- |
| `Aborted` | The name has another generation. Look at it again before you decide. |
| `AlreadyExists` | Another reservation holds the name. Cancel that one first. |
| `FailedPrecondition` | The reservation was made with another command or time, or was canceled before it was scheduled. |
| `FailedPrecondition` with `ReasonOutcomeUnknown` | The reservation is from before a restore, and the Cell has no record of it. It does not schedule it. |

`Unschedule` succeeds also when it comes too late, so read `status.State`. After
`ReservationFiring` or `ReservationFired` the command was not stopped. An
`Unschedule` that arrives before the `ScheduleAt` cancels the reservation for
good. All calls pass `WithAuthorization`, which gets the scheduled command. A
reservation gives nobody a permission. After a restore the same calls still
find the reservation and change nothing. `Unschedule` of a held one fails with
`FailedPrecondition`. See
[scheduled commands after a restore](OPERATIONS.md#scheduled-commands-after-a-restore).

The Cell keeps a small record of every timer name and every reservation ID for
good. Without it a late event or a late call could bring a canceled command
back.

A backup forgets what fired or was canceled after it was taken. To carry
commands over a restore, keep the evidence outside every backup and open the
Cell with it:

```go
cell = ops.RecordTimers(cell, recovery.TimerDirectory("/srv/urdr/timers"))
app := urdr.New(cell)
```

`Migrate` binds the Cell to the ledger. From then on the Cell refuses to
schedule, cancel or fire a command without it, so pass the same ledger to every
App and to `admin.Standalone`. A cancellation is in the ledger before
`Unschedule` confirms it, and a firing is there before the command first runs.
While the ledger is unavailable, handlers that change timers fail and are
retried, and nothing fires. Commands from before the ledger go on, but they
cannot be rebooked if they have not changed since then.

`recovery.TimerDirectory` needs a shared filesystem and keeps a few small files
per scheduled command for good. Implement `recovery.TimerLedger` over replicated
storage when that is not enough. A Cell without a ledger works too. After a
restore its held commands can only be canceled. See
[operating the ledger](OPERATIONS.md#the-ledger-of-scheduled-commands).

## Application-owned read models

The PostgreSQL connection passed to urdr is for urdr's state. An application
can keep a read model anywhere that can accept a write, including a remote
service. Register a handler on a View before migration. Only the handler
needs access to the destination.

```go
indexer := urdr.NewView(app, "cart-search")
index := func(ctx context.Context, d urdr.Delivery[*cartv1.CartEvent]) error {
    return search.Apply(ctx, d.Position, d.ID, d.Event)
}
urdr.Observe(indexer, carts, index)
```

Here `search.Apply` is application code. It must durably apply the
change once per position in this index, for example by committing a
receipt and the change together. A current-state index can instead reject
older or equal stream versions. See
[Choosing how to handle repeats](#choosing-how-to-handle-repeats).
`Position` is an opaque source-scoped event identity, stable across retries
and replay. Never sort it. Handlers for different shards can run
concurrently.

The View handles worker placement, retries and checkpoints. Return an error to
retry. `indexer.Await(ctx, result.Token)` and generated queries with an `after`
field wait for progress. Events that the View filters out count as handled. A
command from before the View started returns `OutOfRange`. This wait cannot
verify the contents of the destination. If the handler enqueues work, the wait
covers enqueueing only. A [tracked View](#tracked-views) can prove what it
applied.

To handle a single event case without writing a `switch`, use `ObserveTo`:

```go
urdr.ObserveTo(indexer, carts, (*cartv1.CartEvent).GetItemAdded,
    func(ctx context.Context, d urdr.Delivery[*cartv1.CartEvent], ev *cartv1.ItemAdded) error {
        return index.AddLine(ctx, d.Position, d.ID, ev.GetSku(), ev.GetQuantity())
    })
```

For batches, use a dedicated View with one handler.

```go
indexer := urdr.NewView(app, "cart-index")
apply := func(ctx context.Context, batch []urdr.Delivery[*cartv1.CartEvent]) error {
    return index.Apply(ctx, batch)
}
urdr.ObserveBatch(indexer, carts, apply)
```

Each nonempty batch follows one shard in sequence order. Concurrent calls
may cover different shards. After a failure, the handler gets the events of
the batch one at a time, which finds the failed one and parks its stream.
An event of a failed batch can so reach the handler twice. Batch boundaries can
change, so use individual positions as receipts.

A handler can combine concurrent calls into a destination transaction
when their effects are independent. The [load application](../tests/load/target/server.go)
combines queued SKU increments across shards. It deduplicates positions
within the transaction and against earlier receipts. Each caller waits for
commit. Keep separate queues for unrelated destinations. Acknowledgement follows the handler's commit.

Use `carts.ReplayBatch(ctx, apply)` for a bounded
rebuild into a separate index. The application decides when to switch reads.

For a bounded replay, call `carts.Replay(ctx, index)`. It reads all cart
IDs through the shard heads captured at the start, in order within each
shard, using the stream's upcaster. It stops at the first error. It does
not change the View's checkpoints or run other handlers. See the
[recovery procedure](OPERATIONS.md#rebuilding-an-application-owned-read-model).

### Choosing how to handle repeats

A delivery can repeat after a crash or a failed batch. Choose by what one
row of the read model holds, whatever database it is in:

| A row or document holds | Apply an event by | Extra data |
| --- | --- | --- |
| Data of one stream | Writing only when `d.Version` is newer than the stored version | A version per row |
| Data of many streams, such as a total per SKU | `urdr.ApplyOnce` | A receipt per event |
| Data in a service without transactions | A conditional write on `d.Version`, or an idempotency key made from the model's name and `d.Position` | Whatever the service keeps |

**One stream per row.** Store `d.Version` with the data and make the check
part of the write, so that an older worker cannot overwrite newer data:

```sql
UPDATE carts SET status = $1, version = $2 WHERE id = $3 AND version < $2
```

Do the same when inserting the row. This drops an event that arrives after a
newer one of its stream, which happens when a replay runs beside the
View. That is right when each write replaces the
whole row. When a write depends on earlier ones, such as adding to a count,
use receipts or rebuild into a separate destination.

**Many streams per row.** Versions of different streams cannot be compared,
so record each event. `urdr.ApplyOnce` leaves out events that already have a
receipt and passes on the rest in order. It gets the transaction and the
receipts from an `urdr.Receipts`. For a model written through `pgx`, that is
the `receipts/postgres` package, whatever Cell the App uses:

```go
import pgreceipts "github.com/mashiro/urdr/receipts/postgres"

// CREATE TABLE sku_receipts (position text COLLATE "C" PRIMARY KEY)
receipts := pgreceipts.New(pool, "sku_receipts")
apply := urdr.ApplyOnce(receipts,
    func(ctx context.Context, tx pgx.Tx, batch []urdr.Delivery[*cartv1.CartEvent]) error {
        return addToSkus(ctx, tx, batch) // write through tx only
    })
urdr.ObserveBatch(totals, carts, apply)
```

For another database, implement `urdr.Receipts` once. The
[source](../receipts/postgres/postgres.go) of `receipts/postgres` can serve as a
sample. It needs two operations: a transaction, and an insert that reports
which positions were new. Two concurrent transactions must not both commit one
position as new. A unique key usually ensures this. Positions can differ in
case alone, so the column must compare them byte for byte. Some databases
ignore case by default, and would lose events.

The receipts must be in the same database as the model, and each model needs
its own. Keep them as long as the model: positions are unordered, so there is
no point below which they can be deleted. A replay into the same model adds
only the events it lacks. To build it again from nothing, start with empty
receipts too.

Handlers for different shards run at once and can update the same rows. Add up
the batch first and update the rows in a fixed order, such as by SKU, to
avoid deadlocks. `receipts/postgres` runs the transaction again after one.

**No shared transaction.** Do not save a receipt separately from the write. A
crash between the two loses or repeats the change. If the service offers
neither a conditional write nor an idempotency key, keep the model in a
database with transactions and copy finished rows to the service. An
Action's `Effect` is not a key for this. It depends on the processing ID, so a
replay under another one makes another key for the same event.

To change the shape of a model, build it under a new View name with new
tables and new receipts, then
[switch reads](OPERATIONS.md#rebuilding-an-application-owned-read-model).

## Independent databases and durable remote commands

Events and unique claims commit together. Application handlers run asynchronously.

For commands with a proto `command_id`, code generation provides
`New<Service><Method>Remote(app, commands, ...urdr.RemoteOption)`. Pass the client of
the destination's [command service](#sending-a-command-again), which has to
name the RPC in `urdr.ServeCommands`. Send from the handler of an Action:

```go
addItem := cartv1.NewCartServiceAddItemRemote(app, urdrv1connect.NewCommandServiceClient(conn))

// In a handler, with its context and its ActionContext:
decision, err := addItem.Send(ctx, a, "add-item", request)
if err != nil {
	return err // the event is retried, also when the outcome is unknown
}
if decision.GetOutcome() == urdrv1.Decision_OUTCOME_REJECTED {
	return handleRejection(ctx, a)
}
return nil
```

`addItem.SendAccepted(ctx, a, "add-item", request)` is for a handler that
expects no rejection. It returns only an error, and a rejection is a `urdr.Skip`
error. That error does not have the reason, because the recorded `Decision` has
none. The worker that gets the answer logs it. `addItem.SendItem` takes an item.

A send works like this:

- The command ID derives from the event, the processing ID and the effect. The
  request is cloned and never modified in place.
- The request is [prepared](#sending-a-command-again) for the destination, which
  costs one more round trip. The sender's Cell records it, up to 1 MiB with its
  metadata, before the destination is asked to run it. A retry sends the
  recorded request with its original deadline, whichever process does it.
- The decision is recorded too. A later run gets it without a call.
- The first recorded request is the one of the effect, also for the `Send` of
  another release.
  See [below](#change-or-remove-a-remote-send). A second send of one effect in
  one run fails with `FailedPrecondition`.
- A decision is an acceptance or a final business rejection. Everything else is
  `err`, whatever its code is. A timeout does not prove a rejection. Return the
  error, and the same send is tried again. If a handler ignores the error and
  returns nil, the event still fails.
- `WithRemoteTimeout` bounds an attempt (default 10 seconds).
- A destination that forgets outcomes decides a request until the deadline that
  its contract gave at preparation, even for an old event. After that the
  send fails with `ReasonResendExpired` and needs an operator.
- A retry is refused when the destination was restored or changed its target
  rules since the request was prepared, and needs an operator (`urdr.ReasonOf`).
  urdr does not prepare it again by itself, because a refusal does not prove
  that no attempt was decided. See
  [Operations](OPERATIONS.md#tracked-action-sends).
- Several sends of different effects may run at once. Wait for all of them before
  the handler returns. Do not send in the function of a `Step`.

`WithRemoteContract(contract)` prepares every send for the contract that
`CommandClient.Contract` returned once and saves the round trip. Keep the
contract in the application's configuration, the same for all of its processes.
The destination then refuses every send after a restore or a change of its
rules, also of new events, until an operator has resolved the unfinished events
and configured the new contract.

The remote name must identify one destination and authorization scope, also in
later releases.
The destination must be an urdr application or answer `urdr.v1.CommandService`
and `urdr.v1.Resend` like one, and persist command outcomes. Credentials are
application configuration and are never copied into the record. Review
[recovery and retention](OPERATIONS.md#tracked-action-sends) before using this
with sensitive data.

### Change or remove a remote send

A release can get an event again after an earlier one has begun to send for it.
The request may have been decided, or it may still arrive. So urdr goes on with
that request, whatever the new handler does, and sends no other one for the
effect:

- If the handler sends something else under the effect name, it gets the decision
  about the first request, and urdr logs a warning. The decision names the
  operation.
- If the handler does not send any more, urdr finishes the send once all handlers
  of the event have succeeded. A rejection has no handler that could act on it.
  urdr logs it, and the event goes on. If the outcome cannot be found out, the
  event waits as it does for a send of the handler.

The constructor registers the `RemoteCommand` with the App, so urdr knows every
destination before the first event. Registering one twice, or after `app.Run`
started, panics. A change of the request, or of which items are sent, needs
nothing in the code. If you send to another destination, or not at all, keep the
constructor of the former one for the sends that are under way:

```go
mail := mailv1.NewMailServiceSendRemote(app, newMail)
postv1.NewPostServiceSendRemote(app, post) // No handler sends with it now.
```

Without it, an event with such a send waits for a release that has it. A warning
names the destination, and so do the error of the parked stream and
`urdr pending-sends`. In a job of the release that leaves the constructor out,
call `ops.CheckRemotes(ctx, app)` once no process sends with it any more. It
returns nil when no send without a decision needs it.

A failure of the former destination belongs to the event. It does not slow down
the other events of an Action with `urdr.WithDestination`.

A `Command` of the App has the same effects. If you change a send between a
`Command` and a `RemoteCommand` under one effect name, in either direction, the
first one to begin has the effect:

- If the command was decided, the `RemoteCommand` sends nothing and returns the
  decision about the command.
- If the request has begun, the command does not run. `Command.Send` finishes the
  request, and returns its decision with `result.Adopted`. The token is empty,
  because the events are of another application, and a rejection does not have
  the reason. Keep the `RemoteCommand` in the App for this, as above.

An effect with another name is another effect. A send that an earlier release has
begun under the former name is finished too, so the effect can happen twice for
the events that are under way. urdr logs a warning with both names when it
finishes a send and the handler has begun new ones. To change only the name in the
code, [keep the stored name](#renaming-a-handler-or-an-effect).

In `urdrtest.React`, pass a fake command service to the remote constructor.
Remote calls are not intercepted by `urdrtest.Sent`.

### Independent storage service

Mount `cluster.Handler` in your own server. This local example opens a
PostgreSQL Cell. Set `DATABASE_URL` before starting it.

```go
package main

import (
    "context"
    "log"
    "net/http"
    "os"
    "os/signal"
    "syscall"
    "time"

    "github.com/mashiro/urdr/cluster"
    "github.com/mashiro/urdr/store/postgres"
)

func main() {
    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
    defer stop()
    cell, err := postgres.Open(ctx, os.Getenv("DATABASE_URL"))
    if err != nil {
        log.Fatal(err)
    }
    defer cell.Close()
    if err := cell.Migrate(ctx); err != nil {
        log.Print(err)
        return
    }
    srv := &http.Server{
        Addr: "127.0.0.1:8080", Handler: cluster.Handler(cell),
        ReadHeaderTimeout: 10 * time.Second,
    }
    done := make(chan error, 1)
    go func() { done <- srv.ListenAndServe() }()
    select {
    case err := <-done:
        log.Print(err)
    case <-ctx.Done():
        if err := srv.Shutdown(context.Background()); err != nil {
            log.Print(err)
        }
    }
}
```

To serve a FoundationDB domain, import `store/foundationdb`, use
`foundationdb.Open` and supply its [URL](#choosing-a-database-by-import).
Allow only trusted clients. On interrupt or SIGTERM the server waits for
active requests to finish before closing the Cell.

The handler exposes the
[storage RPCs](../proto/urdr/v1/cluster.proto), a read-only
[configuration and progress service](../proto/urdr/v1/cell.proto),
and a readiness probe (`GET /readyz`) that calls `cell.Check`.

```go
cell, err := urdr.Connect(ctx, endpoint, httpClient)
if err != nil {
    return err
}
defer cell.Close()
app := urdr.New(cell, opts...)
```

A nil HTTP client selects the default client. Connect fetches the log
configuration once and returns an error if that fails. Register the
streams your App uses, their generated commands, state queries
and observers on the App, then use `app.Run(ctx)`. Call `app.Check(ctx)` for
readiness. Over HTTP, `Migrate` checks the original configuration and
readiness. Schema changes run only on the server.

`urdr.Cell` embeds `urdrv1connect.ClusterServiceClient`, `io.Closer`, `CellSetup`,
`CellSubscribers`, `CellInspect`, `CellState` and `CellAtomic`. It also exposes
`Check` and `SubscriberProgress`.
`CommitAtomic` accepts one or two decisions with a common command identity
and optional unique changes. `LookupAtomic` recovers the versions, token
or rejection before an App reloads external inputs or repeats a decision.
`LookupUnique` checks the current generation and returns the stream
type and ID of a live claim owner. `SweepUnique` processes one page of
obsolete claims and returns `progress` if the worker should continue.
Only background workers set `poll`, allowing an idle Cell to reuse a
watch or wait before checking again. Apps run this worker only when
they have registered a `Unique` namespace.
`GetState` reads keys in request order, with version zero for absence.
`ScanState` reads a prefix on one shard in byte order, starting after a
key. Only workers set `poller` on the first page of the due index.
A worker can receive an empty page while waiting for a deadline, a change
or another worker's lease to expire. Omit the hint for an exact read.
`ApplyState` checks and applies a list of changes on one shard in
order, committing all or none. A condition of -1 accepts any version.
A request can name a subscriber and require its generation. A pause, a
resume or a new handler version advances the generation. A request can also
name the epoch that its changes come from. After a restore it fails with
`FailedPrecondition`. An operator's change is recorded in the same transaction.
`SkipFailure` marks the failed event as skipped, records the operator's
request and makes the shard or the parked stream due, in one transaction. The
mark is part of the failure and goes with it, once the subscriber has passed
the event or its stream is deleted. For `WithGiveUpAfter`, a worker passes the
generation of its grant, so that a pause in between refuses the skip.
The call also succeeds, without another record, when someone else skips the
event at the same time.
`Shards()` returns the log width. `ShardOf(position)` checks that a position
is undamaged, of this source and on a shard of this log, and returns the
shard. `ComparePositions(a, b)` returns -1, 0 or 1 and true for positions on
the same shard, or false for invalid or unrelated positions. An HTTP client
answers both locally from `PositionInfo()`, the source and the number of
shards that it fetched when it connected. The client needs no database driver
to compare positions. These methods perform no I/O. They do not
tell whether the event exists or whether the storage issued the key. The Cell
checks that when it uses the position. Keep event positions opaque in
applications.
To test a Cell implementation, pass `celltest.Run(t, open)` a function
of type `func(*testing.T) urdr.Cell`. Each call must return a fresh Cell.
Register cleanup with the supplied test's `t.Cleanup`.
The cases need independent logs, claims, subscribers and deletion markers.
`celltest.RunRetention(t, open)` checks how long the Cell keeps outcomes. Its
function also gets the retention. `celltest.RunDeadline(t, open)` checks that
nothing is decided after the Cell said that a request has expired. Its function
gets a clock for the Cell's processes and returns a `celltest.Deadline`, which
can also put the clock of the storage ahead.

```go
func TestCell(t *testing.T) {
    celltest.Run(t, func(t *testing.T) urdr.Cell {
        return urdrtest.NewCluster()
    })
}
```

On a Cell, `Migrate` seeds each subscriber once. `Run` seeds any selected
subscriber still missing. `FromNow` starts at the first seed's
shard ends, and a relay with `FromRelay` at the positions another relay has
acknowledged by then. `Migrate` copies positions before it raises any
handler version. Pausing or resuming before that seed leaves the choice of
starting position open. Seeding preserves the pause. `Pause` prevents
new grants and allows workers to finish and acknowledge grants they hold.
`Resume` restarts delivery at the durable checkpoints. Repeating either
transition returns `FailedPrecondition`. A client that calls
`PullDelivery` without seeding starts every shard from its beginning with
its first grant.

`StartSubscriber` raises the subscriber's handler version and returns the
current one. `ops.SetHandlerVersion` can also lower it. Either change gives
outstanding grants a new ID, so their holders can neither renew nor
acknowledge them, and leaves the leases in place. `PullDelivery` at any
other version returns an empty grant with `superseded` set.

`AdminServer` and `AdminHandler` expose application metadata, status,
activity, pause and resume, and the streams named by `AdminStreams`.
`ListStreams` follows storage order. Pass `next_id` as `after_id` for the
next page. `WatchEvents` starts at the captured ends of all shards and can
send the latest events first. `ServeEvents` uses audited replay to deliver
events to external consumers. Restrict the storage endpoint to trusted
clients. Operator reads can access the log during a delivery audit halt.

An App runs one `PullDelivery` loop per View, Action or relay by default.
This subscriber RPC returns the grant, its control generation, any recorded
failure and the indexes of skipped records from one transaction. A failed
event is retried under a later grant, which reads that state again.
Use `urdr.NewView(app, "reports", urdr.WithWorkers(2))` to run two
loops for that subscriber in each App. The handler and its dependencies
must support concurrent calls. Each loop finishes one batch and waits for
its Ack before pulling again. While a slow handler runs, the client periodically calls `RenewGrant`
(retrying transient errors before the lease deadline) to keep its lease alive
up to the five-minute maximum grant age, and cancels the batch context if
renewal aborts or reaches the deadline or maximum duration. The server
assigns available shards.
Different shards can finish in either order. After half the grant budget
has elapsed, a worker acknowledges any completed prefix before starting
another event. After a failure, the worker leaves out the later events of
that stream and handles the rest. Its Ack moves the checkpoint past them all
and marks the stream as parked, in one transaction. A later grant holds the
unread events of one parked stream, up to the checkpoint. A shard with both
new events and a due retry takes turns between them. If the shard has no room
for another parked stream, the worker acknowledges the events before the
failed one and the shard waits there.
If the event at the prefix boundary was deleted during the grant,
the Cell returns `Aborted` and leaves the checkpoint unchanged. A shorter server renewal
budget is advertised in `PullResponse.max_age_millis`. A single handler
(including an `ObserveBatch` callback) must finish within its grant.
Handler errors, including `Aborted`, use retry backoff. Losing the grant
before Ack can repeat every event in it, also one whose handler returned
`urdr.Skip`. `WithGiveUpAfter` commits its skip before Ack.

Use the complete `Delivery.Position` for receipt keys. The
[FoundationDB client](FOUNDATIONDB.md)
returns a scoped opaque position. Use `Envelope.Position` in history and `ActionContext.Position` in Actions. Stream versions still start at one.

Supply stable stream IDs and command IDs for caller retries. Without an
ID, only retries inside the current call share a generated ID marked
`ephemeral_outcome`. Its lifetime is the shorter of one hour and the configured
retention. Once an outcome expires, a retry with the same command ID executes
the command again, so size explicit retention above the longest time that
callers retry. This does not concern `Send`: the Cell keeps its outcome until
the Action is done with the event, however long the event waits. A commit
of a prepared request carries `decide_before`. The Cell refuses to decide it from
then on, with the reason `RESEND_UNDECIDED` for one minute and
`RESEND_EXPIRED` after that. `RESEND_EXPIRED` promises that no attempt commits
from then on. An attempt that passed the check of its time may still be running,
so the Cell makes sure of it first, for both `CommitDecision` and `LookupDecision`:
it serializes with such an attempt over what every attempt reads or writes, or
answers `RESEND_UNDECIDED`. The Cell keeps an outcome until its retention is over
or until `decide_before` if that is later, returns it to the matching prepared
request also after that, and removes it no earlier than one minute later. It
keeps the outcome of a prepared request without `decide_before` forever. The time
is stored with the decision, so another retention does not change it. When a
prepared request finds the outcome of the same command that was decided without
preparing it, or for an earlier `decide_before`, the Cell first stores the later
time and answers after that. It never makes the time earlier. A
lookup with `prepared` that finds no outcome is answered with the command ID in
`undecided_command_id`, which says that all of this was checked. The App
takes an answer without it as `Unavailable`. A client that
reaches a Cell over HTTP puts the command ID of a prepared request or an effect
into `guarded_command_id` and leaves `command_id` empty, so that a Cell server
from before these rules refuses it. The
request fingerprint excludes the ID. A commit carries the source and epoch that
the App read from `Identity`, and a lookup the epoch of the request's first
attempt.
The App folds paginated history, updates its local cache after committed
decisions, and retries conflicts within WithMaxAttempts. When a stream
configures `SnapshotEvery` (requiring a valid 1–512 byte UTF-8
`stateVersion`), `CommitDecision` persists the encoded snapshot atomically
whenever a commit crosses a multiple of `n` (under a per-stream `snap` key up to 64 KiB on FoundationDB;
larger snapshots on FoundationDB are skipped without failing the commit),
and cold reads (`after_version == 0`) load the latest matching snapshot
together with only the tail events after it.
`WithStateCache` bounds the local event cache (64 MiB by default, zero
disables it). Current reads ask the owner for the tail after a cached
prefix. Each fold starts with fresh state and decodes the original bytes
before upcasting. Reads of an explicit version, such as those of
`ReactWithState`, also start from cached events when there are some, and read
only the rest. Keep the endpoint bound to the same immutable
domain throughout the App lifetime.

For a keyed command without an input loader or an explicit version,
the client asks `LookupDecision` for the first history page after its
cached version. A server may return that page on a miss. The client
uses it only for that attempt and prefix, and not after waiting for its
turn on the stream, then reads any remaining
pages through the same version. When the prefix changes or the server
omits the page, the client calls `ReadHistory`. The experimental FDB
Gateway supplies pages.

`State` / `StateAt` read the current state or a particular version. Apps
support `History`, `HistoryBefore`, `Replay`, `ReplayBatch`, `Observe`,
`ObserveTo`, `ObserveBatch`, broker relays (`NewRelay`, `Publish`,
`Relay.Await`), Actions (`Command.Send`, `RemoteCommand.Send`,
`Step`), and `Await`.
`ops.ReadStatus`, `urdrtest.Settle` and OpenTelemetry lag metrics read each
subscriber's progress. A Cell supports administration, steps,
commands, timers, unique claims and commands on any two streams of that Cell. Use a new
subscriber name to consume the log from the beginning.

### In-process Cells

`urdr.New(cell, opts...)` accepts a caller-owned Cell. Declare each type
once on the App, with `urdr.NewStream` or its generated function. A type name must be nonempty,
valid UTF-8, at most 512 bytes and free of NUL bytes. Registering the
same type twice on one App panics. To add a type, register it when
building the App and reopen the same database.
Only types registered on that App can be exposed through its admin server,
subscriptions or relays. The standalone console uses the App registrations
recorded in the Cell.
Requests and records carry both `stream_type` and `stream_id`. See the
[FoundationDB example](FOUNDATIONDB.md) for
`foundationdb.OpenDomain(clusterFile, domain, source, shards)`.
The returned Cell also implements [`foundationdb.Inspector`](FOUNDATIONDB.md#local-diagnostics)
for local audits, subscriber counts and storage placement.

### Choosing a database by import

Import `github.com/mashiro/urdr/store/postgres` or
`github.com/mashiro/urdr/store/foundationdb` and set `urdr.Config.Open`
to `postgres.Open` or `foundationdb.Open`.
`urdr.Run` passes the context and `DATABASE_URL` to that function. Each
opener checks the URL before connecting. `Run` labels URL validation
errors with `DATABASE_URL`. Connection errors come from the database client.

The [starter](../examples/starter/cmd/server/main.go) sets a pool limit of
20 with `pool_max_conns` in the URL in `.env`. Put it in the production
URL too, or pgxpool's default applies. To set one in Go, pass
`postgres.Driver{MaxConns: 20}.Open`. To use FoundationDB, install
the [native client](FOUNDATIONDB.md) and change `cmd/server/main.go`.

```diff
-// Command server serves TaskService on PostgreSQL. Its settings are environment
+// Command server serves TaskService on FoundationDB. Its settings are environment
@@
-    "github.com/mashiro/urdr/store/postgres"
+    "github.com/mashiro/urdr/store/foundationdb"
@@
-        Open:      postgres.Open,
+        Open:      foundationdb.Open,
```

```sh
go mod tidy
DATABASE_URL='fdb://tasks?source=tasks-east&shards=2&cluster_file=/etc/foundationdb/fdb.cluster' go run ./cmd/server
```

Put the URL in `.env` to keep it for local runs.

- PostgreSQL accepts `postgres://` and `postgresql://`. The URL's
  `pool_max_conns` overrides `Driver.MaxConns`. Zero uses pgxpool's default.
  Queries are not traced unless you set `Driver.Tracer`.
- `fdb://domain?source=identity&shards=count` requires an explicit
  source and shard count (1–256). Omit `cluster_file` for the native
  client's default. URL-encode query values. Unknown, empty or repeated
  settings fail validation. Reopen with the same source and shard count.
  Never reuse the source for another log.
- Both drivers take store options in `Driver.Options`. Changing the URL
  does not move any data.

For PostgreSQL in local development and FoundationDB in production, put
the shared configuration in `internal/start/start.go`. In this example
the module is `example.com/app`. Each main imports one database opener.

```go
package start

import (
    "example.com/app/tasks"
    "github.com/mashiro/urdr"
    "github.com/mashiro/urdr/otel"
)

func Run(open urdr.OpenCell) {
    urdr.Run(urdr.Config{
        Open: open, App: tasks.New, Telemetry: otel.Startup("app"),
    })
}
```

```go
// cmd/dev/main.go
package main

import (
    "example.com/app/internal/start"
    "github.com/mashiro/urdr/store/postgres"
)

func main() { start.Run(postgres.Open) }
```

```go
// cmd/server/main.go
package main

import (
    "example.com/app/internal/start"
    "github.com/mashiro/urdr/store/foundationdb"
)

func main() { start.Run(foundationdb.Open) }
```

`go run ./cmd/dev` uses the local PostgreSQL URL in `.env`.
It builds with `CGO_ENABLED=0`. Build `./cmd/server` with the native client
and supply the production FoundationDB URL when running it.

### Opening storage directly

Open a Cell with a store package and pass it to `urdr.New(cell)`.
Defer `cell.Close()` first, then `app.Close()` so the App stops its
workers before storage closes. Alternatively, pass `urdr.WithCloser(cell)`
to `urdr.New` to transfer ownership to the App. An HTTP cell leaves the
caller's HTTP client open.

- `store/postgres.Open(ctx, url)` opens a dedicated pool. Set options, a
  pool limit or a tracer with `postgres.Driver{...}.Open(ctx, url)`. The URL
  begins with `postgres://` or `postgresql://`. What it leaves out comes
  from `PG*` variables and pgx's defaults. Canceling the context
  after opening leaves the pool open. Closing waits for connections in use.
  `postgres.NewCell(ctx, pool, opts...)` takes ownership of an
  existing pool on success. Both bind the shard count and reject
  a former cluster member and a database of another schema version. No data
  conversion runs on startup.
- `store/foundationdb.OpenDomain(clusterFile, domain, source, shards, opts...)`
  binds a domain synchronously. It accepts `WithOutcomeRetention`,
  `WithTokenLifetime` and `WithMaxGrantAge`. `foundationdb.Open(ctx, url)` takes the cluster
  file, domain, source and shards from a URL, and
  `foundationdb.Driver{Options: ...}.Open` the options too. Both check the
  context before binding. Cancellation cannot interrupt the bind.
  Closing cancels queue watches and leaves the process-wide database handle
  and domain binding intact.

After a restore from a backup, `postgres.OpenRecovery` and
`foundationdb.OpenRecovery` open the database for the
[`recovery`](OPERATIONS.md#restoring-an-earlier-state) package. Pass the
same durable `recovery.EpochRegistry` to every recovery of that source.
It must survive rollback of all the participating databases. The Cell stays
closed until `Resume`. From then on every subscriber starts paused until
`Resume` is called on it, also one with a new name.

Both stores accept `WithOutcomeRetention` to set command outcome retention, and
`WithTokenLifetime` for the query period of command tokens.
App options carry no storage policy.
Both databases and the in-memory Cell raise positive values below 10s to
10s and retain generated outcomes for at most an hour.
Choose a duration longer than callers retry. After expiry the same command ID
can execute again. The outcome of a `Send` also stays until the Action is done
with the event, so a parked event or a paused Action never repeats a command.

Both databases support single-stream commands
(`Execute`, `ExecuteSpeculative`), `State` and `StateAt`, `History`,
`Replay`, observers (`Observe`, `ObserveTo`, `ObserveBatch`), relays,
`Await`, `Check`, `Status`, `Run` and `Serve` with the application's
services, as [Independent storage service](#independent-storage-service)
lists. A Cell also runs Actions with `Command.Send`, `Step` and
`StepResult`. Timers, `WithGiveUpAfter` and skipping are
available on both databases. A keyed command with a generated stream ID
derives the ID deterministically so a retry reaches the same stream.
Two-stream commands and unique claims work across shards of one Cell. `Stream.Delete`
checks subscribers across Apps on both databases.

A successful `Await` means the subscriber acknowledged the event. A crash
after the handler's own write can deliver the event again, so
deduplicate by `Delivery.Position`.

### Position scope

`Delivery.Position` is the permanent ID of an event. It names the database's
source, the epoch in which the event was committed, the shard and the place in
the shard. Every way to see the event gives the same position: delivery, replay,
subscriptions, relays, the admin API and `caused_by`. It is the same through a
direct Cell and over HTTP. A restore of the database starts another epoch, and
only events committed afterwards have it. Treat positions as opaque, including
failure positions. Compare them with `Cell.ComparePositions`, which orders two
events of one shard. Never order epochs. Positions and cursors have a checksum,
so a value that was cut or changed by accident is refused. The checksum is no
signature, and a position gives no right to read an event. A subscription
therefore lets the Cell check every position in its cursor before it sends an
event, including those of shards that it leaves out. This takes no extra call.
It refuses a key that the storage could not have issued and an event that a
restore removed, but does not look for each event, which may have been deleted
since.

Command tokens and subscription cursors also hold the source and an epoch.
`Await` and subscriptions reject what another database issued with
`InvalidArgument`, and also what they issued before a
[restore](OPERATIONS.md#restoring-an-earlier-state). Separate read-model
databases need their own durable consumed-source checkpoints; local `Await` is
not a cross-DB barrier.

A process that opened the Cell before a restore knows no later epoch. It cannot
tell a new token, cursor or position from one that a restore made useless. So it
asks the database before it refuses one because of its epoch, and answers with
`FailedPrecondition` and the reason `DATABASE_RESTORED`, or with the error of a
database that it cannot reach. Keep the token, cursor or position after both, and
send it again when the process was restarted. Only a process of the current
epoch says `COMMAND_TOKEN_RESTORED` or `CURSOR_RESTORED`. Accepted requests need
no extra call.

A running subscription ends with `DataLoss` when a shard ends before the position
that its cursor has there, or has no end any more. It sends no event that it
finds after that. When `subscriber.Run` connects again with such a cursor, it
returns `InvalidArgument`. Deleting a stream does not move the end of its shard.
A shard that never had events and one that a subscription leaves out and that is
not in its cursor cause no error.

### Tracked Views

A tracked View records which events it applied, in the same transaction as its
updates. A query can then prove that a list includes a command before it reads
the list. An ordinary View stores nothing extra. Use a tracked one when passing
an event is not proof enough, for example when a customer must see an order that
was just placed.

```go
import pgreceipts "github.com/mashiro/urdr/receipts/postgres"

type OrderDB struct {
    *pgreceipts.Views // the evidence
    pool *pgxpool.Pool
}

list := urdr.NewTrackedView(app, "order-list", "v1", db)
urdr.ProjectBatch(list, orders, updateList)

func updateList(ctx context.Context, tx pgx.Tx, batch []urdr.Envelope[*shopv1.OrderEvent]) error {
    // write through tx only
}
```

The database is the application's own and can be another one than the Cell's.
Create the tables of `pgreceipts.ViewSchema` in it with your migrations, before
`Migrate`. The handler gets events that have no evidence yet, in the order of
their shard. Its updates and the evidence commit together, or neither does. A
repeated delivery therefore changes nothing, with any batch boundaries. The
handler can run again after a failure, so it must write through `tx` only. It
gets an `Envelope` and nothing to send commands with.

Without an option the View applies every case of the union.
`urdr.WithCase((*shopv1.OrderEvent).GetPlaced)` limits it, and can be repeated.
The case counts after the stream's upcaster ran. An event that a later release
wrote can have a case that this one does not know. With `WithCase` and without an
upcaster it is none of the selected ones, and the View passes it. Otherwise the
View may need the event, so it fails and waits for a release that knows the
case. Deploy such a release
[before anybody writes the case](OPERATIONS.md#adding-an-event-case-to-a-tracked-view).
A View can project
several stream types, each with one `ProjectBatch`. Events of one grant share a
transaction and reach the handlers in shard order.

**A generation never changes.** The third argument names it. It fixes the
stream types, the event cases, the version of each stream's upcaster,
`WithHandlerVersion` and `WithMaxParked(0)`. A process that registers anything
else is refused, also one that only answers queries. To change the handler, add
a generation with tables of its own, which starts empty and reads the log from
the beginning. urdr cannot see a change inside a Go function, an upcaster
included, so give an upcaster another version and use a new generation for that
too. In the Cell, in metrics and in the console the group is named
`order-list@v1`.

A new upcaster version also needs a change of the
[emission contract](#emission-contract). Until that is complete, the new
generation gets no events of the stream type, and afterwards the old one gets
none. Queries read the old generation until you
[make the new one public](#switching-the-public-generation), so new events are
missing from them while it catches up. The old generation can never reach a cut
with the new one, so use `ops.BeginRebuild` and not `ops.BeginSwitch` here.

A tracked View cannot have `WithRequiredProcessing()`. `NewTrackedView` panics
with it, because each generation is another owner and the obligation could not
move from one to the next.

The first start stores the generation in the application's database under a
random ID, and binds the View's progress in the Cell to that ID. After the Cell
has accepted it, the generation becomes public unless another one already is. A
start that was interrupted goes on with the same ID. If the
database is lost, replaced or belongs to another Cell, the View refuses to start
instead of going on in empty tables. See
[operating tracked Views](OPERATIONS.md#operating-tracked-views).

**A restore of the Cell ends every generation.** The tables can hold events that
the Cell no longer has, and evidence cannot tell. A generation therefore belongs
to the epoch in which it was registered. After the Cell was
[restored](OPERATIONS.md#restoring-an-earlier-state), queries, `Applied`,
`Migrate` and the worker of an old generation fail with an error that
`urdr.BeforeRestore` recognizes, in old processes and in new ones. Register
another generation with new tables and make it public with `ops.BeginRebuild`.
[Restoring the Cell under tracked Views](OPERATIONS.md#restoring-the-cell-under-tracked-views)
has the steps.

**Asking for the evidence.** Mark the token in the query's request with
`applied`, and pass the generated constructor the View and a function that reads
it:

```proto
message ListOrdersRequest {
  string email = 1;
  string after = 2 [(urdr.v1.applied) = true];
}
```

```go
listOrders := shopv1.NewOrderServiceListOrdersQuery(list,
    func(ctx context.Context, tx pgx.Tx, q *shopv1.ListOrdersRequest) (*shopv1.ListOrdersResponse, error) {
        // read through tx
    })
```

The query looks which generation is public and asks the Cell about that one alone.
It waits until the evidence is there. It then checks the evidence and the
public generation and calls the function, all in one snapshot. Before it answers
it asks the Cell once more, because the token can expire and the Cell can be
restored while the function reads. `Applied` does the same. The query holds no
transaction while it waits. The function's result includes the command's
updates, and later ones too: a row that the command inserted can be gone after a
cancellation. When the state of a row matters, check it in the same function.

`list.Applied(ctx, token)` looks once and returns a status. The query returns an
error for every status that waiting cannot change, and
`urdr.AppliedStatusOf(err)` reads the status from it, also in a Connect client.

| Status | Meaning | The query |
| --- | --- | --- |
| `AppliedAll` | every event that the View applies has evidence | answers |
| `AppliedWaiting` | an event is not applied yet | waits until `ctx` ends |
| `AppliedNoTargets` | the View applies none of the events | `FailedPrecondition` |
| `AppliedNoWrites` | the command wrote no events | `FailedPrecondition` |
| `AppliedOutOfRange` | the View started after one of the events | `OutOfRange` |
| `AppliedOmitted` | the update of an event was ruled out for good | `FailedPrecondition` |
| `AppliedLost` | the View passed an event, and its evidence is gone, or the record of the public generation is | `DataLoss` |
| `AppliedDeleted` | one of the streams was deleted | `FailedPrecondition` |
| `AppliedNotPublic` | no generation is public, or one that the query does not read | `FailedPrecondition` |

A token that is not valid is `InvalidArgument`. An application's database that
cannot be read is `Unavailable`, because no answer is not a loss. That includes a
connection that breaks while the function reads, also inside `Paginate`. A token
past its query period and one from before a restore keep
[their own reasons](#command-tokens), also when the wait has begun. That the
token expired says nothing about the evidence, which stays. A
Connect error that the function itself returns keeps its code. Every one of
the command's events counts, on both streams, and not just the last. An empty
token asks for no evidence. The query then reads the public generation at once,
which must still be registered in the application's database. It still asks the
Cell once whether it was restored, and returns `Unavailable` while the Cell is
away. With a token it waits for the Cell until `ctx` ends.
Send none when a command's result says that it changed nothing the list shows.

`list.Await` only waits until the View has passed the events. It is no
evidence, and `AppliedQuery` never falls back to it.

**Generations and the public one.** The first generation of a View that the Cell
accepts is public from then on, and `AppliedQuery` reads only the public one. A
generation that the Cell refuses never becomes public. A later generation
builds its tables beside it, and `Applied` tells how far it is. A release that
knows two generations can answer from whichever is public:

```go
urdr.AppliedQuery(v2, (*shopv1.ListOrdersRequest).GetAfter, readV2,
    urdr.WithGeneration(v1, readV1))
```

`Migrate` fails while the release registers a generation that is refused, for
example one whose tables were lost. Leave such a generation out of the release
that [rebuilds the View](OPERATIONS.md#operating-tracked-views).

The query notices a change of the public generation, also while it waits. The
trouble of the other generation, such as a halted lane, does not reach it. Only an
opted-in public generation can [omit a failed update](OPERATIONS.md#operator-skips-for-tracked-views).

#### Switching the public generation

A switch makes another generation public while commands, Views and Actions go on.
Run both generations in the release, let the new one catch up, and make sure that
every process with the query knows both (`WithGeneration`). Then one process or
an administrative command calls:

```go
sw, err := ops.BeginSwitch(ctx, v2, "order-list-v2")
if err != nil {
    return err
}
err = sw.Complete(ctx, func(ctx context.Context, tx pgx.Tx) error {
    var before, after int
    if err := tx.QueryRow(ctx, `SELECT (SELECT count(*) FROM order_list_v1),
        (SELECT count(*) FROM order_list_v2)`).Scan(&before, &after); err != nil {
        return err
    }
    if before != after {
        return fmt.Errorf("the list has %d orders and would have %d", before, after)
    }
    return nil
})
```

`ops.BeginSwitch` finds a common cut of the log at which both generations stop.
`Complete` waits until they and the Actions that need the public generation have
handled what lies before it. It then calls the function with one snapshot in
which both generations are at the cut. If that returns nil, the new generation
becomes public in one transaction of the application's database, and the Cell
follows. Commands and the other groups never stop. The two generations stand still
from the cut to the end of the operation, so a query with a newer token waits
until then. A query without a token reads the list as of the cut.

Events for which an Action has [`WithPublicView`](#actions-that-wait-for-a-view)
on this View are closed meanwhile. A command that would store one gets
`Unavailable`.

An error of the function aborts the switch for good, and the former generation
goes on. The function decides what must be equal. Leave out what the new
generation changes on purpose. An erasure in the View's tables while they are
compared aborts the switch too.

The operation ID names one switch forever. Every step can be repeated with it
from any process, also after a crash or a lost answer. The Cell runs one operation
at a time, those of `ops.BeginEmissionChange` included. `Complete` without an end
leaves the operation running. `ops.AbortSwitch(ctx, view, id)` ends it as long as the new
generation is not public. After that only `Complete` can.

| Function | What it does to the View it gets |
| --- | --- |
| `ops.BeginSwitch` | begins to replace the public generation by the one it gets |
| `ops.BeginRebuild` | the same when the public one cannot go on: its tables or evidence are lost, the Cell was restored, or an upcaster was replaced |
| `ops.AbortSwitch` | ends either without its change |
| `ops.Retire` | ends a generation that is not public for good, so that its tables can be dropped |

To go back, switch to the former generation. That needs its workers to keep
running and the queries to know both generations. After `ops.Retire` there is no way
back. `ops.BeginRebuild` compares nothing with the lost generation, so its function
checks the new one alone. The Actions that need the public generation stop during
a rebuild, because their evidence is gone, and go on with that of the new one under
the same keys. If they have events left, the new one must have the same handlers,
cases, revision and order, and start before the first of these events.

The two databases never commit together. The record in the application's database
decides, and the Cell keeps its limits until it has learned the decision.

#### Actions that wait for a View

An Action can depend on a View. A mail that links to the list should not go out
before the list shows the order:

```go
urdr.On(notify, orders, (*shopv1.OrderEvent).GetConfirmed, "confirmation", sendMail,
    urdr.WithPublicView(list))
```

`WithPublicView` calls the handler once a public generation has applied the event.
`WithAppliedView` is satisfied by any of the generations that it names, whether
public or not. Both take several generations of one View, so that a release can run
through a switch: `urdr.WithPublicView(v2, v1)`. A handler can wait for several
Views, with one option each. All conditions of an event are checked before its first
handler runs.

The check comes before the handler and is no lock. A generation can lose its place
while the handler runs. A switch waits for the Actions with `WithPublicView`, but
not for a handler whose grant expired.

An event that waits gives back its grant. The worker, the grant and the connection
are free for the View, so an App with one worker and one connection makes progress.
The stream is parked, and its later events wait. Other streams go on, up to
`WithMaxParked`. The event is checked again within two seconds.
`ops.ListParked` has `Waiting`, and the console and `urdr parked` say `waiting`.
Waiting counts as no failure and ends no retry limit. An application's database
that is away also makes events wait. An event that the View omitted, or whose
evidence is lost, fails, because waiting cannot help.

The Action has to start after the View or together with it, and the View must
apply every event of the handler. Registration refuses it otherwise. The condition
belongs to the contract of the group. To add one, change it or take it away,
[hand the Action over](#handing-a-group-over).

**Another database.** Implement `urdr.ViewStore` for its transaction type. The
[source](../receipts/postgres/views.go) of `receipts/postgres` can serve as a
sample. The interface says what each method guarantees. `Register` stores a
generation without making it public. `Lock` and `Save` read and change the
`ViewAuthority` of a View, one record that says which generation is public,
which are retired and how far a switch is. `Advance` keeps the epoch in which the
database accepts updates from a Cell. `Claim` must fail for a generation of
another epoch, or one that the authority does not let write, and hold both records
against changes until the transaction ends. A snapshot must
include every commit that finished before it began, so do not point it at a
replica that lags behind.

The optional `urdr.ViewOmissionStore` extends `ViewStore` with `Omit`
and `RestoreOmission`.
In the public generation, `Omit` and `Claim` compete for the same record.
The first transaction to commit decides the result. Retrying `Omit` returns
that result, even if an update won. Use the View to coordinate this with
the Cell and a durable record outside both backups.

Call `ops.AllowOmissions(ctx, view, ledger)` before registration, only for a View whose
events the business allows an operator to discard. Every process must agree
on the option and use the same `recovery.SkipLedger`. For example, pass
`recovery.SkipDirectory("/srv/urdr/skips")` on a shared, durable filesystem.
Check the error of the call. Registration fixes the ledger's stable `Identity`
and checks its records before starting workers. Once the public generation has a
ledger, a new generation and a switch must keep the same one. This also
refuses a way back to a generation from before the ledger. For a new
generation after a Cell restore this option chooses exclusion of confirmed
omissions. `RestoreOmission` can restore the prohibition while the tables
are still private. It must preserve existing evidence and share the lock
and epoch checks of `Claim`.
See [operator skips](OPERATIONS.md#operator-skips-for-tracked-views).

In a trusted operator tool, authenticate the caller and persist a fresh
operation ID, the actor and the failed position. Call
`ops.OmitFailed(ctx, view, position, operationID, actor)` on the started public
generation. Repeat the same call after an uncertain answer. `urdr.ViewApplied`
means the update committed first. `urdr.ViewOmitted` means that generation
can never apply the event. In both cases a worker still has to advance
progress. Neither result tells you that a later event has been applied.

The optional `urdr.ViewErasureStore` extends `ViewStore` with `Erase`, which
[an erasure](#erasing-a-stream) needs. To remove other data from the tables of a
View, call `Lock` in the transaction that does it, add one to `Erasures` and
`Save`. A switch that has compared the tables before is then aborted.

The evidence takes one record per event and generation. Keep it as long as the
generation's tables.

#### Erasing a stream

`ops.BeginErasure` erases a stream from the Cell and from the tables of every
tracked View that applies it. Say once per View and stream type how the View does
that:

```go
urdr.OnErase(ledger, accounts, func(ctx context.Context, tx pgx.Tx, generation, id string) error {
	_, err := tx.Exec(ctx, `DELETE FROM `+tables[generation]+` WHERE account_id = $1`, id)
	return err
})

op, err := ops.BeginErasure(ctx, accounts, "42", "forget-42") // The ID is yours.
if err != nil {
	return err
}
return op.Complete(ctx)
```

The function gets each generation that the database holds, also those that this
release no longer has. It must remove what the generation has of the stream, only
through `tx`. The evidence of the events changes in the same transaction, and
`Applied` returns `AppliedDeleted`.

- `ops.BeginErasure` closes the stream. Its commands return `Unavailable`, reads go
  on, and other streams are not affected. Switches of these Views wait, and
  so does a new subscriber that would get events of this stream type. It fails
  when a View of this App has no `OnErase` or a subscriber has not started yet.
- `Complete` waits until every subscriber has handled the stream. It
  first runs each function in a transaction that it rolls back, so one that
  cannot work fails while the operation can still be aborted. Then it decides,
  erases and returns `nil` when the stream is gone everywhere. A View in another
  App is erased when that App calls `Complete` for the same operation.
- From the decision on, `Stream.Replay`, `EventService` and the console's event
  log leave the events out, although the Cell still has them for the Views. A
  cursor or position of such an event stays valid. A read of the stream itself
  can find the events until `Complete` returns.
- `Abort` opens the stream again. It fails once the operation is decided
  (`Decided`).

A subscriber can still have an event whose handling sends a command to the same
stream, for example an `Action` that writes back to it. The command waits for the
end of the operation, and `Complete` waits for the subscriber. Neither goes on.
Call `Abort`, let the subscriber finish and begin again with a new ID, or begin
with `WithIgnoredSubscribers`. Better let the event that asks for the erasure be
the last one that such an `Action` acts on.

The operation also waits for every scheduled command that targets the stream or
that one of its events scheduled. While the stream is closed, `Schedule` for it
returns `Unavailable`. An event of the stream itself can still schedule one, which
the operation then waits for. A command that comes due meanwhile does not run on
the closed stream. The operation also waits for a command that another release
has tried to run on this stream. If a release only then chooses the stream for a
command, the command ends without running once the stream is erased. Cancel it,
give up on a committed firing, or `Abort`. Once the stream is erased, `Schedule`
returns `FailedPrecondition`, and a handler of an event of another stream goes on
without scheduling anything on it.

An operation outlives its process. `ops.ListErasures` returns the ones that run, and
`ops.FindErasure(ctx, app, id)` finds one by its ID, also after its end. Repeating any
call is safe.

If totals or other rows include the stream and cannot be corrected, pass
`urdr.WithRebuildAfterErase()` and empty the tables. The View then has no public
generation until [a rebuild](#switching-the-public-generation) publishes a new one. Before the
decision, the operation holds back the events of the Actions that need the public
generation and waits until they have handled the earlier ones. Several erasures
can share one rebuild: the ones after the first hold back no events and wait only
for what the Actions still have of their own streams. Start the rebuild when none
of them runs. A release that
adds or removes the option cannot complete an operation that another one has
decided. Complete it from the release that decided it.

A backup from before an erasure still has the stream. An App with
`urdr.WithErasureLedger` records every erasure in a `recovery.ErasureLedger`
outside all backups, and [a restore](OPERATIONS.md#erasures-after-a-restore)
erases again what it says:

```go
app := urdr.New(cell, urdr.WithErasureLedger(recovery.ErasureDirectory("/mnt/recovery/shop-erasures")))
```

With the ledger, `Migrate` fails with `FailedPrecondition` on a Cell that was
restored to before an erasure and not reconciled, and `Run` starts no worker
there. Give it to every App on the Cell.

Without a ledger, a restored backup brings erased streams back. Decide before the
first erasure. Once one is recorded, the Cell refuses `Delete` and erasures
without a ledger.

Handlers without a tracked View have to erase what they keep themselves, for
example when they observe an event that says so. urdr cannot retract what
somebody has read or what was sent.

### Command tokens

`Result.Token` names everything that one command wrote. For each stream with
new events, at most two, it has the first and the last version and the position
of the last event. It also has the source, its epoch at the commit and the end of
the token's query period. A command without events gets a token
too. Repeating a command ID returns the same token for as long as the Cell keeps
the outcome.

A token has a query period, by default 24 hours from the commit. Set it with
`WithTokenLifetime` of the `postgres` or `foundationdb` package. Afterwards the
Cell refuses the token, also when the subscriber handled the events, and a wait
that has begun ends. Repeating the command returns the same token and does not
extend the period. The period is independent of how long the Cell keeps the
outcome (`WithOutcomeRetention`): a token can expire first, and it stays valid
until its deadline when the outcome is gone.

| Token | Error | Reason in `google.rpc.ErrorInfo` | What to do |
| --- | --- | --- | --- |
| After its query period | `FailedPrecondition`, `urdr.TokenExpired(err)` | `COMMAND_TOKEN_EXPIRED` | The command stays committed. Drop the token and read without waiting. |
| From before a restore | `InvalidArgument`, `urdr.BeforeRestore(err)` | `COMMAND_TOKEN_RESTORED` | Send the same command ID again to learn whether the database still has the command. |
| Changed, incomplete or of another database | `InvalidArgument` | none | Fix the caller. |

The domain of these reasons is `urdr`. The errors reach a caller of a generated
query with an `after` token, so a browser can read them too. A cursor from
before a restore has the reason `CURSOR_RESTORED`. When the process must reopen
the Cell, commands, queries and `Await` return `Aborted` with `DATABASE_RESTORED`.
The Cell, event subscription and admin event reads return `FailedPrecondition`
with that reason. An App that got work of a handler from before a restore
returns `Aborted` with `EMISSION_RESTORED`. A tracked View
from before a restore gives `FailedPrecondition` with `VIEW_RESTORED`.
`urdr.BeforeRestore` recognizes them all. To decide what to drop, look at the
code or the reason: after `DATABASE_RESTORED` the token or cursor can still be
good, and only the process is old.

A token is not a position. `Delivery.Position` identifies one event, for
receipts, `ops.SkipFailed` and `caused_by`. `Await` takes only tokens, and nothing
that takes a position accepts a token.

The Cell signs its tokens with a key that it never sends. It refuses one that
was changed, lost a stream or came from another database or epoch with
`InvalidArgument`. The signature hides nothing. Anyone who holds a token can
read its stream types and IDs, and a token gives no access to a stream.

`View.Await`, `Action.Await`, `Relay.Await` and `AwaitQuery` check both streams
at one read version:

| The subscriber | `Await` |
| --- | --- |
| handled or skipped every event of the command | returns nil |
| has an event left, also one of a parked stream | waits until `ctx` ends |
| has not started | waits until `ctx` ends |
| started after one of the events and never gets it | `OutOfRange` |
| any, and the command wrote no events | returns nil |
| any, and one of the streams was deleted | `FailedPrecondition` |
| any, and the query period of the token is over | `FailedPrecondition` |

A relay that starts with `FromRelay` also gets the unread events of the
streams that were parked for the other one. Those stay in its range after it
catches up. An empty string is no token, and `Await` returns nil for it at once.

`Applied` and `AppliedQuery` of a [tracked View](#tracked-views) take the same
tokens and check what the View has applied.

`Cell.Passed` answers the question of `Await` without waiting and gives the
reason as a status. It also names the versions that the command wrote on each
stream, which is how a tracked View finds the events without reading the token. `Cell.PassedEvent` takes a position and says whether the checkpoint is
at or after that event and its stream is not parked before it. It does not
look at where the subscriber started. urdr uses it for its own progress.

### Batch reads and typed RPC forwarding

Bound public key lists and check ownership of each item before returning it.
The starter uses individual stream reads. For bulk access, implement a
batch query against your own index.

Use `urdr.Forward(client.Method)` when a local handler deliberately exposes a
trusted remote RPC's error contract. It returns a typed `Handler[C, R]` and
preserves the remote Connect code, message and protobuf details. Without that
explicit adoption, Connect v2 hides a returned remote verdict as an internal
error. For a command whose clients
[prepare requests](#sending-a-command-again), also pass the generated
`Forward<Service><RPC>` to `urdr.ServeCommands`. Headers/trailers are not forwarded; local errors and causes remain
unchanged. Forward makes one call and adds no retry or persistence. Use
`RemoteCommand.Send` for durable effects from Actions. Authentication and
actor propagation remain the application's responsibility.

Neither helper requires a new proto option or generator convention. Batch
queries are ordinary proto-defined RPCs with handwritten typed handlers;
forwarded handlers can be used wherever generated bindings take a handler.
