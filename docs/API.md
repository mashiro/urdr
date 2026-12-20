# urdr — Developer API

The Go API an application developer uses, designed from [SPEC.md](SPEC.md).
The example application in [examples/cart](../examples/cart) exercises the
main features end to end.

**Starting an application**: `urdr new <dir>` (`go run
github.com/mashiro/urdr/cmd/urdr@latest new <dir>`) writes a Go module
(`--module`, the directory's name by default) with a task service on
PostgreSQL: commands with ids and expected versions, a query from stream
state, a task list with keyset pagination,
a reactor, a bearer-token check setting the actor, handler tests and HTTP
tests on `postgrestest.Open(t)`, and a server configured from environment
variables (`DATABASE_URL`, `USERS`, `CORS_ORIGINS`, `ADMIN_ADDR`). It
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
  sharded log (default 64 shards) with per-shard contiguous sequences
  `(shard, seq)`. Commands return a compact string consistency `Token`
  scoped to the database source instead of a global monotonic counter.

## 1. Proto

Commands, responses, events, and query messages are defined in `.proto`.
Each stream type's events live in one message with a `oneof`. Every RPC
has its own request and response messages, as Buf's standard lint expects.
A command's response carries `version` and `token` (a string consistency
token) for queries to wait on (§5).

```proto
syntax = "proto3";
package cart.v1;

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
    option (urdr.v1.query) = {stream_id: "cart_id"};
  }
  rpc GetTotals(GetTotalsRequest) returns (GetTotalsResponse);
  rpc GetSkuTotals(GetSkuTotalsRequest) returns (GetSkuTotalsResponse) {
    option (urdr.v1.query) = {after: "after"};
  }
  rpc ListCarts(ListCartsRequest) returns (ListCartsResponse);
}

message AddItemRequest     { string cart_id = 1; string sku = 2; int32 quantity = 3; string command_id = 4; }
message RemoveItemRequest  { string cart_id = 1; string sku = 2; string command_id = 3; uint64 expected_version = 4; }
message AddItemResponse    { uint64 version = 1; string token = 2; }
message RemoveItemResponse { uint64 version = 1; string token = 2; }

message CartEvent {
  option (urdr.v1.events) = true;
  oneof event {
    ItemAdded   item_added   = 1;
    ItemRemoved item_removed = 2;
    Created     created      = 3;
  }
}
message Created     {}
message ItemAdded   { string sku = 1; int32 quantity = 2; }
message ItemRemoved { string sku = 1; int32 quantity = 2; }

message GetCartRequest    { string cart_id = 1; }
message GetCartResponse   { map<string, int32> lines = 1; uint64 version = 2; }
message GetTotalsRequest  { string cart_id = 1; string after = 2; }
message GetTotalsResponse { int32 items = 1; }
message GetSkuTotalsRequest { string sku = 1; string after = 2; }
message GetSkuTotalsResponse { int64 items = 1; }
message CartSummary       { string cart_id = 1; int32 lines = 2; int32 items = 3; }
```

`GetTotals` reads `cart_summaries` directly. An empty cart has no row and
returns zero. Its optional `after` is checked for token format and source
only, since the cart write already committed the summary.
`GetSkuTotals` counts units of a SKU across carts. The generated query
waits for the positions in `after` when provided. Other shards may still
have work to do.

## 2. State, decisions, evolution

The state is a plain Go value type. Its `Apply` method folds one event
into the next state; command handlers decide events from the state.

```go
type Cart struct {
	Created bool
	Lines   map[string]int32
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
		c.Created = true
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
`option (urdr.v1.events) = true`. Wrapping a nil event panics.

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
- Any other error reaches the client as `Internal` (keeping the original
  as cause for logs and traces) and is not recorded.
- Returning `(nil, nil)` is a valid no-op that succeeds without appending
  an event.

**Loading external input (`Load` / `DecideWith`)**: when a decision needs
data from outside the stream (an index, another stream's `StateAt`, a
remote service), load it once in a `Load` function before deciding:

```go
type Load[C proto.Message, I any] func(ctx context.Context, cmd C) (I, error)
type DecideWith[S State[S, E], E, C proto.Message, I any] func(state S, ctx context.Context, cmd C, in I) ([]E, error)
```

`Load` runs once per execution, not on retries of optimistic concurrency
conflicts. A command that is sent again with its `command_id` is
authorized, loaded and decided again before the append finds the id taken
and the first result is returned, whatever `Load` or the handler return
then: `Load` reads, and a handler decides, and neither does anything else.
A `*connect.Error` decision code from `Load` is recorded like a rejection;
any other error is
returned as `Unavailable` and not recorded.

## 3. Wiring a command RPC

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
| `Token` | Opaque, source-scoped consistency token; pass to `AwaitQuery` |
| `State` | Post-command state `S` (`urdr.Both[A, B]` for `NewCommand2`) |

**Two-stream atomic commands (`NewCommand2` / `NewCommand2With`)**:
decides on two streams and appends to both in one PostgreSQL
`SERIALIZABLE` transaction (locking shards in ascending order to avoid
deadlocks):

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
generated by `WithNewID`).

**Command options**:

- `urdr.WithCommandID(get func(C) string, set func(C, string))`: deduplicates
  retries under an optional client-supplied command ID; replays accepted results
  and recorded rejections. The deterministic protobuf payload hash excludes the
  command-ID field. Reusing an ID with a different payload on the same
  owner returns `InvalidArgument`. In a [cluster](#storage-clusters),
  always retry with the same stream ID. Generated bindings supply both accessors. Outcomes created
  before payload hashing cannot safely match new requests; no compatibility
  fallback is provided.
- `urdr.WithExpectedVersion(func(C) uint64)`: rejects with `Aborted` (not
  recorded) when the stream's current version differs from a non-zero
  expected version. For `Send`/scheduled commands, returns
  `FailedPrecondition` (recorded).
- `urdr.WithNewID[C](urdr.NewID)`: generates a UUIDv7 stream ID when the
  request's stream ID is empty. Retryable cluster commands require an explicit ID.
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

**`Command.Execute` and `Command.ExecuteWith`**:

`cmd.Execute(ctx, req)` runs a command directly in Go.
`cmd.ExecuteWith(ctx, req, also)` also runs
`also(ctx, tx store.Tx, res urdr.Result[S]) error` inside the same
PostgreSQL transaction before commit (for application writes that must
commit atomically with the command). Use `postgres.Tx(tx)` if native
`pgx.Tx` features are needed.

### Speculative execution

`cmd.ExecuteSpeculative(ctx, req)` can save a lookup for an identified
single-stream command on a connected App. Use it only when the decision
is pure, accepts a possibly empty or stale state, and can be discarded
even for a duplicate. Authorization still runs. The server checks the
command identity, payload and expected stream version before appending.
A conflict triggers a lookup and a fresh fold. A replay returns the
recorded result. Keep side effects in observers.

Use a stable command ID. Without a request hash or state cache, with an
input loader or expected-version accessor, or on a local App, this follows
`Execute`. Generated bindings and normal RPC calls continue to use
`Execute` by default.

### Validating requests

`app.Serve` and `app.Handler` validate every RPC request against its
`buf.validate` rules (`connectrpc.com/validate`) before the handler runs;
pass `urdr.WithoutValidation()` to disable. Commands sent by reactors or
timers bypass RPC interceptors, so domain invariants still belong in
handlers.

### Generating the wiring (`protoc-gen-urdr`)

Mark command and query RPCs with `(urdr.v1.command)` and `(urdr.v1.query)`:

```proto
service CartService {
  rpc CreateCart(CreateCartRequest) returns (CreateCartResponse) {
    option (urdr.v1.command) = {stream_id: "cart_id", command_id: "command_id", new_id: true};
  }
  rpc GetCart(GetCartRequest) returns (GetCartResponse) {
    option (urdr.v1.query) = {stream_id: "cart_id"};
  }
  rpc GetTotals(GetTotalsRequest) returns (GetTotalsResponse);
  rpc GetSkuTotals(GetSkuTotalsRequest) returns (GetSkuTotalsResponse) {
    option (urdr.v1.query) = {after: "after"};
  }
}
```

`protoc-gen-urdr` generates:

- `New<Service><RPC>Command` and `New<Service><RPC>CommandWith`
- `Respond<Service><RPC>` when the response has `uint64 version` and
  `string token` (or fields named by the option's `version` and `token`),
  plus optional `string` ID fields (`id`, second stream ID)
- `<Service>Commands` and `Bind<Service>Commands`
- `New<Service><RPC>Query` (`urdr.StateQuery` for `stream_id`;
  `urdr.AwaitQuery` taking `urdr.Awaiter` for `after`)
- `<Service>Queries` and `Bind<Service>Queries`
- `Serve<Service>` in `<pkg>connect`
- Event wrapper helpers on `(urdr.v1.events) = true` unions

All response coordinate fields (`version`, `token`, `id`, second stream
ID) must be distinct fields outside the same `oneof`.

**No BSR dependency**: keep `protoc-gen-go`, `protoc-gen-connect-go`,
`protoc-gen-urdr`, and `urdr` as `tool` dependencies in `go.mod`, run
`go tool urdr proto third_party/proto` to vendor urdr's protos and
`buf/validate/validate.proto`, and run `buf generate`.

## 4. Read models and uniqueness

See [Application-owned read models](#application-owned-read-models) for
delivery, retries and replay.

### `Unique` (cross-stream uniqueness)

`Unique` enforces unique values across streams (such as email addresses or
slugs) atomically inside command transactions, backed by
`urdr_unique` with zero dummy tables.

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
  `connect.CodeAlreadyExists`.
- Re-claiming a value already owned by the same stream is idempotent.
- `id, ok, err := emails.Lookup(ctx, "a@example.com")` and
  `ref, ok, err := emails.LookupStream(ctx, "a@example.com")` resolve an
  owner in O(1).

### `Envelope` and `Metadata`

```go
type Envelope[E proto.Message] struct {
	Origin     string         // source database ID for imported history
	Type       string         // stream type, e.g. "cart"
	ID         string         // stream id, e.g. "42"
	Version    uint64         // event version in its stream
	RecordedAt time.Time      // the clock of the process that appended it
	Metadata   Metadata
	Event      E
}

func (e Envelope[E]) Key() store.EventKey // sharded log key "<shard>:<seq>"
```

A test that makes an event gives it a key with `e.WithKey(key)`.

`urdr.Metadata` records `Command`, `RunID`, `CausedBy` (`store.EventKey`),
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

- **Application queries**: pass a reactor to
  `urdr.AwaitQuery(reactor, (*Req).GetAfter, handler)`. The handler
  reads the destination after the reactor reaches the supplied token.
- **Keyset pagination (`Paginate`)**: for custom SQL lists,
  `urdr.Paginate(ctx, token, size, fetch, keyFn, urdr.WithPageSize(def, max))`
  returns `urdr.Page[T]` with `Items` and `Next`.
- **Stream history & deletion**:
  - `carts.History(ctx, id, afterVersion, limit)` (ascending)
  - `carts.HistoryBefore(ctx, id, beforeVersion, limit)` (descending)
  - `carts.State(ctx, id)` reads the latest stream state and version.
  - `carts.StateAt(ctx, id, version)` (`0` for latest). The state at a
    version is built from the events the process keeps when it keeps them
    up to there, without a database call: a reaction or a handler that
    asks for the state at its event's or its command's version in the
    process that appended it reads nothing. The latest state is always
    read.
  - `carts.Delete(ctx, id)` deletes events, snapshots, and recorded
    steps once all reactors have passed
    the stream's last event; future commands fail with `FailedPrecondition`.

## 6. Reacting to events

A reactor runs side effects and sends/schedules follow-up commands in the
background, sharded across the PostgreSQL event log (default
`min(shards, 8)` worker groups; configure with `urdr.WithWorkers(n)`):

```go
fulfilment := urdr.NewReactor(app, "fulfilment",
	urdr.WithWorkers(8),
	urdr.WithGiveUpAfter(time.Hour),
	urdr.WithNewEventsOnly(),
)

urdr.ReactTo(fulfilment, orders, (*orderv1.OrderEvent).GetPlaced,
	func(ctx context.Context, r urdr.Reaction[*orderv1.OrderEvent], placed *orderv1.Placed) error {
		receipt, err := urdr.StepResult(ctx, r, "charge", func(ctx context.Context) (*paymentv1.Receipt, error) {
			return payments.Charge(ctx, r.IdempotencyKey("charge"), placed.GetTotal())
		})
		if err != nil {
			return err
		}
		_, rejected, err := recordPayment.Send(ctx, r, orderv1.RecordPaymentRequest_builder{
			OrderId: r.ID, ReceiptId: receipt.GetId(),
		}.Build())
		if err != nil || rejected != nil {
			return err
		}
		return cancelUnpaid.Schedule(ctx, r, "unpaid/"+r.ID, r.RecordedAt.Add(30*time.Minute),
			orderv1.CancelUnpaidRequest_builder{OrderId: r.ID}.Build())
	})
```

- **The events a reactor takes**: `urdr.ReactTo` is a handler of one case
  of the stream's events, the one its accessor returns, and `urdr.React` a
  handler of every case. A reactor passes the events none of its handlers
  takes: its position moves past them, `Await` returns for them, and no
  handler runs. Those its own process appended it passes in one statement,
  without a round. It passes none of a stream type
  that has an upcaster, which may give a stored event another case. An
  accessor that is another function takes the cases whose message is of the
  type it returns, and those it returns a message for when the event holds
  the case's empty message; every case when there is none.
- **Idempotency & steps**: `r.IdempotencyKey(effect)` derives a
  deterministic UUID from `(run_id, stream_type, stream_id, version, effect)`.
  `urdr.Step` and `urdr.StepResult` record completed side effects in
  `urdr_steps` keyed by `(reactor, shard, seq, step_name)` so retries do
  not repeat completed effects; steps are deleted when the reaction
  commits its shard progress.
- **Commands & timers**: `cmd.Send(ctx, r, req)` returns
  `(result, rejected, err)` with a deterministic idempotency key derived
  from `(reactor, r.Key(), ordinal)`. `cmd.SendAccepted(ctx, r, req)` returns
  only an error, for a reaction that expects no rejection: a rejection is
  recorded under that key and a retry would get it again, so it comes back
  as a `urdr.Skip` error carrying the `*connect.Error` and the reactor
  gives up on the event. `cmd.Schedule(ctx, r, timerID, due, req)`
  and `cmd.Cancel(ctx, r, timerID)` manage per-reactor timers atomically
  with shard progress. Requests outside a reactor use
  `cmd.ScheduleAt(ctx, key, due, req)` and `cmd.Unschedule(ctx, key)`.
- **Failure handling & operations**:
  - Return `urdr.Skip(err)` to give up on an event immediately on a direct
    store (on a connected App via `urdr.Connect` / `urdr.ConnectClient`,
    `urdr.Skip` is treated as a regular delivery error and retried without
    acking because `ClusterService` has no skip table).
  - `WithGiveUpAfter(d)` automatically skips an event after failing for
    `d` (panics on a connected App).
  - `reactor.Pause(ctx)` / `reactor.Resume(ctx)` pause/resume across all
    processes. Another process reacts to the events it appends itself until
    the notice of the pause reaches it, at the latest by its next poll.
  - `reactor.SkipFailed(ctx, key)` skips a failing event (`store.EventKey{}`
    skips the first failing shard).
  - `reactor.Skipped(ctx)` and `reactor.Retry(ctx, key)` inspect and
    re-run skipped events.
- **Answering after a reaction**: `reactor.Await(ctx, token)` waits until
  the reactor has handled the events named in a command's token (its
  reaction returned, or the event was skipped or given up on), so a handler
  can run a command, await the reactor and read what the reaction did:

  ```go
  res, err := checkout.Execute(ctx, req)
  if err != nil {
  	return nil, err
  }
  if err := fulfilment.Await(ctx, res.Token); err != nil {
  	return nil, err // ctx ended while the reaction was failing or paused
  }
  ```

  While the reaction keeps failing or the reactor is paused, `Await` waits
  until `ctx` ends; the reaction still happens later. `*urdr.Reactor` is a
  `urdr.Awaiter`, so `urdr.AwaitQuery(reactor, (*Req).GetAfter, handler)`
  answers a query after the reaction.

## 7. Other services following the events

- **`EventService` (`urdr.ServeEvents`)**: exposes streams (raw or
  translated with `urdr.Expose` and guarded with `urdr.Authorized`) over
  Connect streaming RPC `urdr.v1.EventService/Subscribe`.
  - Subscribers pass an opaque `string cursor` (empty starts from the
    beginning) and optional `repeated uint32 shards` to fan out across
    consumer workers.
  - Each `SubscribeResponse` carries either an `event` (with `event_key`)
    or a checkpoint, plus an updated opaque `cursor`.
- **Go client (`subscriber`)**:
  ```go
  err := subscriber.Run(ctx, client, checkpoint,
    subscriber.Of(func(ctx context.Context, e *urdrv1.Event, ev *cartv1.CartEvent) error {
        return nil
    }),
    subscriber.Events("cart.item_added"),
    subscriber.Shards(0, 1, 2, 3), // optional shard subset
  )
  ```
  `subscriber.Checkpoint` loads and saves the opaque `string` cursor.
  `subscriber.IdempotencyKey(e, effect)` matches `Envelope.IdempotencyKey`.
- **Broker relay (`urdr.NewRelay`, `urdr.Publish`)**: publishes exposed
  streams to Kafka (`publish/kafka`) or Redis Streams (`publish/redis`)
  using sharded workers (`WithWorkers`, `WithGiveUpAfter`,
  `WithNewEventsOnly`). Each `publish.Message` carries `Key`
  (`"<type>-<id>"`), `ID` (source-scoped `event_key`), `Value`
  (serialized `urdr.v1.Event`), and headers (`urdr-stream-type`,
  `urdr-event`, `traceparent`).

## 8. Changing events and snapshots

- **Upcasting**: `stream.Upcast(func(e E) E { ... })` transforms older
  event cases on every read (commands, queries,
  reactors, subscriptions) while leaving stored bytes immutable.
- **Snapshots**: `stream.SnapshotEvery(n, stateVersion)` persists state
  every `n` versions so `LoadFromSnapshot` loads the latest snapshot and
  tail events in 1 round trip. The command whose events pass a multiple
  of `n` stores the snapshot with them, in the append's round trip. The
  state cache keeps the latest snapshot and the events after it, so a
  process's next command on the stream reads neither. Optional `stream.SnapshotWith(marshal, unmarshal)`
  replaces the default JSON encoding. Bump `stateVersion` whenever the
  state type, encoding, or upcaster changes.

## 9. Telemetry, Status, and Administration

- **OpenTelemetry**: pass `urdr.WithExtensions(otel.New(otel.WithServiceName("cart")))`
  to emit traces (with `urdr.event_key`, `urdr.token`, `urdr.stream`,
  `urdr.version`), metrics, and OTLP logs. A process without an `App`, such
  as a gateway that only routes requests, sets up the same SDK with
  `stop, err := otel.Start(ctx, otel.WithServiceName("gateway"))`.
  The extension sets the SDK up when the `App` serves. To trace what runs
  before that, `app.Migrate` above all, set the SDK up first with
  `otel.Start` and pass the extension `otel.WithoutSDKSetup()`, as
  `examples/cart` and the starter do.
- **Status & health**: `app.Status(ctx)` returns aggregated `TotalEvents`,
  `Behind`, `Lag`, `Skipped`, `Paused`, and `Failure` (with `Key`) for
  every reactor and relay. `app.Check()` checks database connectivity.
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
  Or serve standalone directly from PostgreSQL via `admin.Serve(ctx, addr, s, opts...)` / `admin.Standalone(s, opts...)` with `admin.BasicAuth`, `admin.OIDCAuth`, or `admin.AuthFunc`.
- **CLI (`cmd/urdr`)**: operates `AdminService` over Connect. The same binary serves
  PostgreSQL storage with `server` and manages membership with `cluster`.
  Application administration commands include
  `status`, `pause`, `resume`, `skip [--event <shard:seq>]`,
  `skipped`, `retry <name> <shard:seq>`, `requests`, `scheduled`,
  `unschedule`, `streams`, `read`, `event <shard:seq>`, `state`,
  `watch [--cursor <tok>]`, `proto <dir>`, `new <dir>`.

## 10. The application & Testing

```go
pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
s := postgres.New(pool,
	postgres.WithShards(64),               // default 64
	postgres.WithOutcomeRetention(7*24*time.Hour), // default forever
	postgres.WithSignal(urdrredis.Signal(rc)), // optional Redis pub/sub
	postgres.WithLeases(urdrredis.Leases(rc)), // optional Redis leases
)
app := urdr.New(s,
	urdr.WithExtensions(otel.New(otel.WithServiceName("cart"))),
	urdr.WithMaxAttempts(5),
	urdr.WithStateCache(64<<20),
)
```

- `app.Migrate(ctx)`: creates urdr's tables, persists/verifies `shard_count`,
  and seeds new reactors. Applications migrate their own databases.
- `app.Run(ctx, opts...)`: runs
  reactors, relays, and scheduled commands (`urdr.Only(...)`,
  `urdr.Except(...)`, `urdr.Schedules`).
- `app.Serve(ctx, addr, opts...)`: starts extensions, runs `app.Run`
  (configured via `urdr.RunWith`), and serves Connect/gRPC/gRPC-Web over
  HTTP/1.1 + h2c with `GET /readyz`. Use `app.Handler` / `app.AdminHandler`
  / `httpjson.Handle` / `httpjson.HandleQuery` to integrate with custom
  HTTP servers or web frameworks.
- `app.Close()` (an `io.Closer`) stops the App and releases what it
  owns. It ends the contexts of running `Run` and `Serve` calls, waits for
  them to return, stops the status metrics and closes what
  `urdr.WithCloser(c)` handed to it, in reverse order. The App closes only
  what it opened: a store passed to `urdr.New` and a client passed to
  `urdr.Connect` or `urdr.ConnectClient` stay the caller's, to close after
  `app.Close()`. An App from `backend` owns the storage it opened
  ([Choosing a database at startup](#choosing-a-database-at-startup)).
  The first call returns the closers' errors joined; later calls wait for
  it and return nil, as `sql.DB.Close` does. Afterwards `Run` returns at
  once and `Serve` returns `urdr.ErrClosed`; commands and reads still go
  to the storage, which fails if `Close` closed it. Do not call it from
  the App's own handlers, which it waits for. On a nil App it returns an
  error wrapping `fs.ErrInvalid`.
- **PostgreSQL options (`store/postgres`)**:
  - `postgres.WithShards(n)` (default 64)
  - `postgres.WithOutcomeRetention(d)` keeps explicit command outcomes for
    `d` (default forever). Apps on the store and a `cluster.Service` over
    it pass it to every command and purge what expired.
  - `postgres.WithCheckpointWriters(n)` limits concurrent checkpoint-only
    transactions per reactor in this store, including individual retries.
    Omit it or pass zero to use `ceil(GOMAXPROCS / 4)`. A positive value
    fixes the limit. Both modes respect the pool's maximum connection
    count. Negative values panic. This setting is independent of
    `urdr.WithWorkers`, which controls shard assignments.
  - `postgres.WithSignal(coord.Signal)` (optional; defaults to in-proc +
    shard/control-table polling)
  - `postgres.WithLeases(coord.Leases)` (optional; defaults to row-based
    `urdr_leases`)
  - `postgres.WithLeaseTTL(d)` (default 15s)
  - `postgres.WithPollInterval(d)` (default 100ms)
  - `postgres.Pool(s)` and `postgres.Tx(tx)` unwrap `*pgxpool.Pool` and
    `pgx.Tx` for raw SQL escape hatches.

### Testing

- **Pure handler tests (no database)**:
  `urdrtest.Decide`, `urdrtest.DecideWith`, `urdrtest.Decide2`,
  `urdrtest.Decide2With` with `.Then(events...)` / `.ThenRejected(code)` and
  options `urdrtest.WithActor`, `urdrtest.WithIDs`, `urdrtest.Upcast`.
- **Pure reactor tests (no database)**:
  `urdrtest.React` with `urdrtest.Rejecting`, `urdrtest.Recorded`,
  `urdrtest.RecordedResult`, `urdrtest.Sent`, `urdrtest.ThenSent`,
  `urdrtest.Scheduled`, `urdrtest.Canceled`.
- **Connected / FoundationDB app tests (no database or cgo)**:
  `urdrtest.NewCluster("cart", "order")` creates an in-memory
  `urdr.ClusterClient` and `urdr.ClusterStatus` that you pass to
  `urdr.ConnectClient`. Commands, snapshots, `History`, `HistoryBefore`,
  `Replay`, `Observe`, `ObserveTo`, `ObserveBatch`, `Await`, `App.Status`,
  `urdrtest.Run(t, app)`, and `urdrtest.Settle(t, app)` all run in-process.
- **PostgreSQL integration tests**:
  `postgrestest.Open(t)` or `postgrestest.Pool(t)` (package
  `store/postgres/postgrestest`) creates an isolated PostgreSQL
  database per test on `URDR_TEST_POSTGRES_URL` and drops it in
  `t.Cleanup`. Use `urdrtest.Run(t, app)` and `urdrtest.Settle(t, app)`
  instead of sleeping. Use `redistest.Client(t)` + `redistest.Prefix(t)`
  for Redis coordination/publish tests.

## 11. What the compiler checks

| Mistake | Caught by |
| --- | --- |
| Returning another stream type's event | compiler (`[]E`) |
| Handling another stream type's event in `Apply`, `Project`, `On`, or `React` | compiler (`Which…()`, `Envelope[E]`, `Reaction[E]`) |
| Binding a handler to a stream of another state type | compiler (`Decide[S, E, C]`, `Decide2`) |
| Answering a two-stream RPC from a one-stream command | compiler (`*Command[Both[A, B], C]`) |
| Using an admin option on `app.Serve` or a serve option on `AdminServer` | compiler (`ServeOption`, `AdminOption`) |
| Sending or scheduling a command without a `Cause` | compiler (`Cause`) |
| Missing an event case in a `switch` | `exhaustive` linter |

## 12. Packages

One Go module: `github.com/mashiro/urdr`. Heavy dependencies (`pgx/v5`,
`go-redis`, `franz-go`, OpenTelemetry SDK) live only in the packages that
need them — never in `urdr`, `store`, `coord`, or `publish`.

| Package | Contents |
| --- | --- |
| `github.com/mashiro/urdr` | Core CQRS + ES API: `App`, `Stream`, `Command`, `Observe`, `ObserveTo`, `ObserveBatch`, `ClusterClient`, `ClusterStatus`, `Unique`, `UniqueTx`, `Reactor`, `Relay`, `StateQuery`, `AwaitQuery`, `Awaiter`, `Paginate`, `ServeEvents`, `Expose`, `Authorized`, `AdminServer`, `WithCloser`, `ErrClosed` |
| `github.com/mashiro/urdr/store` | Adapter contract: `Store`, `Database`, `Events`, `Uniques`, `Log`, `Followers`, `Steps`, `Overview`, `Timers`, `RequestQueue`, `Notices`, `Tx`, `EventKey`, `Cursor`, `TokenFor` |
| `github.com/mashiro/urdr/store/postgres` | PostgreSQL native adapter (`pgx/v5`): `Open`, `New`, `Store`, `Option`, `WithShards`, `WithOutcomeRetention`, `WithCheckpointWriters`, `WithSignal`, `WithLeases`, `WithLeaseTTL`, `WithPollInterval`, `Pool`, `Tx` |
| `github.com/mashiro/urdr/store/foundationdb` | FoundationDB cluster client (`-tags=fdb`, cgo): `Open`, `OpenWithOptions`; its `Option`s build in every build |
| `github.com/mashiro/urdr/backend` | Opening an App on a database chosen at startup: `Opener`, `Postgres`, `FoundationDB` |
| `github.com/mashiro/urdr/store/postgres/postgrestest` | Isolated per-test PostgreSQL database helper: `Open`, `Pool`, `URL` |
| `github.com/mashiro/urdr/store/storetest` | Store contract test suite: `TestStore`, `Harness` |
| `github.com/mashiro/urdr/coord` | Coordination contract: `Signal`, `Leases`, `Lease`, `Notice` |
| `github.com/mashiro/urdr/coord/redis` | Redis `Signal` and `Leases` (`go-redis/v9`) |
| `github.com/mashiro/urdr/coord/redis/redistest` | Per-test Redis helper |
| `github.com/mashiro/urdr/coord/coordtest` | Coordination contract tests and fault injectors |
| `github.com/mashiro/urdr/publish` | Broker publisher contract: `Publisher`, `Message`, `Header` |
| `github.com/mashiro/urdr/publish/kafka` | Kafka `Publisher` (`franz-go`) |
| `github.com/mashiro/urdr/publish/redis` | Redis Streams `Publisher` (`go-redis/v9`) |
| `github.com/mashiro/urdr/publish/publishtest` | Publisher contract test suite |
| `github.com/mashiro/urdr/urdrtest` | Unit and integration testing helpers |
| `github.com/mashiro/urdr/httpjson` | Plain HTTP+JSON adapter for external web frameworks |
| `github.com/mashiro/urdr/subscriber` | Go client for `EventService` with opaque shard cursors |
| `github.com/mashiro/urdr/admin` | Embedded web console, `Standalone`, `Serve`, Basic/OIDC auth |
| `github.com/mashiro/urdr/otel` | OpenTelemetry SDK extension |
| `github.com/mashiro/urdr/cmd/protoc-gen-urdr` | Code generator for command/query wiring and event unions |
| `github.com/mashiro/urdr/cmd/urdr` | Operations CLI, `urdr proto`, and `urdr new` |
| `github.com/mashiro/urdr/proto` | Embedded `.proto` files (`urdr/v1` and `buf/validate`) |
| `github.com/mashiro/urdr/gen/urdr/v1` | Generated Go protobuf and Connect bindings |
| `github.com/mashiro/urdr/examples/cart` | Shopping-cart example application |
| `github.com/mashiro/urdr/examples/starter` | Generated `urdr new` starter application |
| `github.com/mashiro/urdr/examples/backend` | Server choosing PostgreSQL or FoundationDB at startup |
| `github.com/mashiro/urdr/tests` | Integration, crash, outage, and benchmark suite on PostgreSQL |

## 13. The adapter contract

`store.Store` is composed of focused interfaces: `Database`, `Events`,
`Uniques`, `Log`, `Followers`, `Steps`, `Overview`,
`Timers`, `RequestQueue`, and `Notices`.

Key invariants every adapter satisfies (verified by `store/storetest`):

- **Sharded gap-free sequences**: `ShardCount()` logical shards
  (`ShardOf(ref)`), with per-shard contiguous sequences assigned inside
  `Append`'s `SERIALIZABLE` transaction so readers never skip or reorder
  within a shard.
- **Atomic command commit**: `Append` atomically checks deleted streams,
  expected versions, and `Outcome.Key` deduplication; increments shard
  sequences; inserts events; applies `Uniques` and any
  raw SQL callback on `store.Tx`; stores `Snapshots`; and records
  `Outcome` with its compact consistency `Token`. A store may call the
  callback before the append is confirmed, with records whose `Seq` is 0,
  so that what it executes travels with the append; a callback that needs
  the sequences returns `store.ErrUnconfirmed` and is called again, and the
  callback of an append without an event is called only once it is
  confirmed. Whenever it is called, what it executes is stored with the
  events or not at all.
- **Outcome retention**: `OutcomeRetention()` is the store's configured
  retention. urdr passes it to `Append`, `Reject`, `Outcome` and `Purge`.
- **Rejections**: `Reject(ctx, outcome, at, retention)` records a rejected
  command under its key, on the condition that the streams in `at` are at
  the versions given: a rejection decided on a state the process kept is
  recorded only if that state is still the stream's (`ErrVersionConflict`
  otherwise), and a key already taken answers with its recorded outcome
  (`*store.DuplicateCommandError`).
- **Two times**: a `Record` has `RecordedAt`, the appending process's
  clock, and `StoredAt`, the store's at the append. `StoredAt` orders what
  has no sequence to go by: the shard heads `ReadAfter` merges and a
  timer's changes by events of different shards (`TimerChange.StoredAt`).
- **Sharded followers**: `BehindShards`, `ReactShard`,
  `Reached(ctx, name, token)`, `Progress`, `Pause`/`Unpause`,
  `ReportFailure`/`Failures`, `SkipReaction`/`Skipped`,
  `RetryReaction`, and `AcquireLease`. What a reaction records
  with its progress (`Skip`, `ChangeTimer`, `ForgetSteps`) it writes through
  a `store.Writer`, which executes and reads nothing, so that a store can
  send the statements with the progress and its commit. `ReactShard` gives
  the reaction the steps recorded for the events it read. `ReactRecords`
  is the round for events the caller has, as an append returned them,
  from the position it gives: it reads nothing, and records progress as
  `ReactShard` does. `Append` returns its events as a read does, with the
  time the store gave them (`Record.StoredAt`). `PassShard`
  moves a reactor's position from one given to another with no reaction,
  for a caller that knows the events between and that the reactor reacts
  to none.
- **1-RT snapshot loading**: `LoadFromSnapshot` returns the latest
  snapshot and all subsequent events in a single round trip.
- **Transient retries**: `store/postgres` automatically retries
  PostgreSQL `SERIALIZABLE` conflicts (`SQLSTATE 40001`) with jittered
  backoff inside every transaction.


### Follower placement and progress snapshots

Direct database connections default to `min(shards, 8)` lease groups.
`WithWorkers(n)` sets the group budget across all processes.
Processes running the same follower and group count register membership,
rebalance groups, and retain SQL or Redis leases for exclusion. More processes
than groups do not add follower parallelism. Use consistent group counts across
a deployment; serializable transactions remain authoritative during transitions.

`store.Followers.AdvanceShards` applies a bounded, sorted multi-shard batch in
one transaction, and reports whether the shards may have events after the
batch's. Callbacks may run again after rollback and must keep writes in
the supplied transaction. `AdvanceShard` remains the per-shard failure-isolation
path; it applied fewer events than its limit when the shard had no more. `HeartbeatWorker` registers expiring placement hints, and
`FollowerPositions` returns shard heads and committed follower positions, and
whether the follower is paused, in one snapshot for only the requested shards.
Unknown shards are omitted. The engine
coalesces concurrent worker progress checks and queued await reads without
retaining results for later callers; each token retains its own unknown-position
and cancellation semantics.

`Log.ReadAfter` preserves increasing sequences within each shard. It chooses
among shard heads by event time, but does not promise global timestamp order:
wall clocks and concurrent transaction serialization can disagree.
See [DISTRIBUTION.md](DISTRIBUTION.md) for cell boundaries and deployment limits.


## Application-owned read models

The PostgreSQL connection passed to urdr is for urdr's state. An application
can keep a read model anywhere that can accept a write, including a remote
service. Register a handler on a reactor before migration. Only the handler
needs access to the destination.

```go
indexer := urdr.NewReactor(app, "cart-search")
index := func(ctx context.Context, d urdr.Delivery[*cartv1.CartEvent]) error {
    return search.ApplyOnce(ctx, d.Position, d.ID, d.Event)
}
urdr.Observe(indexer, carts, index)
```

Here `search.ApplyOnce` is application code. It must durably apply the
change once per position in this index, for example by committing a
receipt and the change together. A current-state index can instead reject
older or equal stream versions. `Position` is an opaque source-scoped event
identity, stable across retries and replay. Never sort it. Handlers for
different shards can run concurrently.

The reactor handles worker placement, retries and checkpoints. Return an
error to retry. `indexer.Await(ctx, result.Token)` and generated queries
with an `after` field can wait on this reactor. The wait covers the
handler's acknowledgement, including any skips. If the handler enqueues
work, the wait covers enqueueing only. Do not skip failed writes when a
query requires every change.

To handle a single event case without writing a `switch`, use `ObserveTo`:

```go
urdr.ObserveTo(indexer, carts, (*cartv1.CartEvent).GetItemAdded,
    func(ctx context.Context, d urdr.Delivery[*cartv1.CartEvent], ev *cartv1.ItemAdded) error {
        return index.AddLine(ctx, d.Position, d.ID, ev.GetSku(), ev.GetQuantity())
    })
```

For batches, use a dedicated reactor with one handler:

```go
indexer := urdr.NewReactor(app, "cart-index")
apply := func(ctx context.Context, batch []urdr.Delivery[*cartv1.CartEvent]) error {
    return index.ApplyOnce(ctx, batch)
}
urdr.ObserveBatch(indexer, carts, apply)
```

Each nonempty batch follows one shard in sequence order. Concurrent calls
may cover different shards. A failed batch retries from its first pending
event. Batch boundaries can change, so use individual positions as receipts.
A skip or give-up policy can invoke the handler on individual events to
identify the failure.

A handler can combine concurrent calls into a destination transaction
when their effects are independent. The [load application](../tests/load/server.go)
combines queued SKU increments across shards. It deduplicates positions
within the transaction and against earlier receipts. Each caller waits for
commit. Keep separate queues for unrelated destinations. The PostgreSQL
store groups checkpoint writes independently of the handler.

Use `carts.ReplayBatch(ctx, apply)` for a bounded
rebuild into a separate index. The application decides when to switch reads.

For a bounded replay, call `carts.Replay(ctx, index)`. It reads all cart
IDs through the shard heads captured at the start, in order within each
shard, using the stream's upcaster. It stops at the first error. It does
not change the reactor's checkpoints or run other handlers. See the
[recovery procedure](OPERATIONS.md#rebuilding-an-application-owned-read-model).

## Independent databases and durable remote commands

Events and unique claims commit together. Application handlers run asynchronously.

For commands with a proto `command_id`, code generation provides
`New<Service><Method>Remote(call, ...urdr.RemoteOption)`. Pass a typed Connect
client method (or `routing.Bind` around one). In a reactor:

```go
addItem := cartv1.NewCartServiceAddItemRemote(cartClient.AddItem)
// Inside the reaction, with a typed request and its triggering reaction:
response, rejected, err := addItem.Send(ctx, reaction, "add-item", request)
if err != nil { return err } // durable reactor retry, including unknown outcomes
if rejected != nil { /* handle the business rejection */ }
_ = response
```

`addItem.SendAccepted(ctx, reaction, "add-item", request)` is the same send for
a reaction that needs no response and expects no rejection: it returns only an
error, and a rejection is a `urdr.Skip` error that carries the `*connect.Error`.

The effect name is stable across retries and deployments. The request and
the successful response are recorded when the reaction fails or gives up on its
event, so that the retries send the request it sent and do not call the
destination again once it answered; a reaction that finishes writes nothing for
them, and one that runs again before its progress was recorded (a process that
stopped) sends its request again, which the destination answers from its record
(explicit outcomes remain indefinitely by default, subject to the
[backend retention policy](#choosing-a-database-at-startup)). Changing a request under the same
effect is an error (`FailedPrecondition`, never a rejection): before delivery
when the request was recorded or sent in the same reaction, and otherwise from
an urdr destination, which holds a command id for the request it took. A
destination of another kind that does not compare requests answers a changed one
with the first one's outcome, so a reaction that sends to one makes its request
from its event alone. The destination must persist command outcomes;
its idempotency key includes the triggering run, stream/version, reactor, remote
operation, and effect name. Requests are cloned, never modified in place. Use
`WithRemoteTimeout` to bound an attempt (default 10 seconds). A timeout does not
prove rejection: retry with the same identity, then compensate a late success if
necessary. Do not wrap `RemoteCommand.Send` in `Step`; it manages its own steps.
A reaction may send remote commands of different effects at once, each from
a goroutine of its own, and wait for them all: an effect's identity is its
name, not the order of the sends, so a reaction that runs again sends none
of those delivered a second time. A local command's `Send` takes its
identity from the order of the reaction's sends, which must stay the same
from one run to the next.
Business decisions and delivery errors occupy separate return values.
For an isolated `urdrtest.React` test, supply the event version and `Metadata.RunID`
and inject a fake typed RPC method into the remote constructor; remote callbacks
are not intercepted by `urdrtest.Sent`.

`routing.New(directory, domain, map[string]TypedClient)` assigns each new partition
key to one configured cell. `postgres.Store` implements the durable `Directory`.
`routing.Bind(router, requestKeyGetter, ClientInterface.Method)` produces a typed
method suitable for remote commands or a gateway. `BindAtomic` checks two keys
and refuses a cross-cell operation before invoking a destination. The ordinary
`NewCommand2` contract remains local to its application's database.

Cell names are permanent logical identities. Endpoints can change. Static routers keep
existing assignments when adding cells. They cache placements and need the
directory on misses. Global lists need a dedicated read model.

### Independent storage service

`urdr.Connect(endpoint, httpClient, opts...)` returns an App for one stream
type. Pass nil for the default HTTP client. Register the same generated
single-stream commands, state queries, `History` / `HistoryBefore`,
`Replay` / `ReplayBatch`, `Observe` or `ObserveBatch` and use
`app.Run(ctx)`. Use `app.Check(ctx)` for readiness. Migrate runs on the
server. See the [cart application](../examples/cart/cmd/cluster/main.go)
and [wire protocol](../proto/urdr/v1/cluster.proto).

A connected App runs one Pull loop per active observer by default.
Use `urdr.NewReactor(app, "reports", urdr.WithWorkers(2))` to run two
loops for that subscriber in each App. The handler and its dependencies
must support concurrent calls. Each loop finishes one batch and waits for
its Ack before pulling again. While a slow handler runs, the client periodically calls `RenewGrant`
(retrying transient errors before the lease deadline) to keep its lease alive
up to the five-minute maximum grant age, and cancels the batch context if
renewal aborts or reaches the deadline or maximum duration. The server
assigns available shards.
Different shards can finish in either order. Because `ClusterService` has
no durable skip store, returning an error (including `urdr.Skip`) leaves
the batch unacknowledged so the shard retries after the grant expires;
`WithGiveUpAfter` panics on a connected App. To isolate a poison record on
a connected App without stalling its shard, record the failed
`Delivery.Position` and payload in an application-owned dead-letter table
(deduplicated by `Delivery.Position`) inside the observer and return `nil`
so the batch acknowledges.

Use the complete `Delivery.Position` for receipt keys. The
[FoundationDB client](FOUNDATIONDB.md)
returns a scoped opaque position. Its `Envelope.Key().IsZero()` is true
because it has no numeric sequence. Stream versions still start at one.

Supply stable stream IDs and command IDs for caller retries. Without an
ID, only retries inside the current call share a generated ID marked
`ephemeral_outcome`; both the PostgreSQL cluster server and the
FoundationDB client prune ephemeral outcomes older than one hour in bounded
background batches, and honor optional outcome retention
(`outcome_retention` in cluster YAML for PostgreSQL, or
`foundationdb.OpenWithOptions(..., foundationdb.WithOutcomeRetention(d))`
for FoundationDB) for explicit keys. Once an outcome expires, a subsequent
retry or redelivery with the same command ID executes the command again, so
size explicit retention above the longest retry and redelivery window. The
request fingerprint excludes the ID.
The App folds paginated history, updates its local cache after committed
decisions, and retries conflicts within WithMaxAttempts. When a stream
configures `SnapshotEvery` (requiring a valid 1–512 byte UTF-8
`stateVersion`), `CommitDecision` persists the encoded snapshot atomically
whenever a commit crosses a multiple of `n` (in `urdr_snapshots` on
PostgreSQL and under a per-stream `snap` key up to 64 KiB on FoundationDB;
larger snapshots on FoundationDB are skipped without failing the commit),
and cold reads (`after_version == 0`) load the latest matching snapshot
together with only the tail events after it.
`WithStateCache` bounds the local event cache (64 MiB by default, zero
disables it). Current reads ask the owner for the tail after a cached
prefix. Each fold starts with fresh state and decodes the original bytes
before upcasting. Explicit versions and command retries read the pinned
history from storage. Keep the endpoint bound to the same immutable
domain throughout the App lifetime.

For a keyed command without an input loader or an explicit version,
the client asks `LookupDecision` for the first history page after its
cached version. A server may return that page on a miss. The client
uses it only for that attempt and prefix, then reads any remaining
pages through the same version. When the prefix changes or the server
omits the page, the client calls `ReadHistory`. The experimental FDB
Gateway supplies pages. The PostgreSQL service uses separate reads.

`State` / `StateAt` read the current state or a particular version. Connected
Apps support `History`, `HistoryBefore`, `Replay`, `ReplayBatch`, `Observe`,
`ObserveTo`, `ObserveBatch`, broker relays (`NewRelay`, `Publish`,
`Relay.Await`), idempotent saga follow-ups (`Delivery.EffectKey`,
`Command.SendDelivery`, `RemoteCommand.SendDelivery`), and `Await` (plus
`App.Status`, `urdrtest.Settle`, and OpenTelemetry lag metrics when the
`ClusterClient` implements `urdr.ClusterStatus`, such as FoundationDB and
`urdrtest.NewCluster`).
Administrative history, transactional callbacks, multi-stream commands,
`Unique`, step-recorded reactions, and timers require other modes. Use a new
subscriber name to consume the log from the beginning. See the
[operations guide](CLUSTER_SERVER.md).

### In-process cluster clients

`urdr.ConnectClient(client, opts...)` accepts a caller-owned `urdr.ClusterClient`.
It embeds the generated `urdrv1connect.ClusterServiceClient` and adds
`StreamTypes() []string` and `Check(context.Context) error`. Clients that also
implement `urdr.ClusterStatus` (`SubscriberProgress`) enable `App.Status`,
`urdrtest.Settle`, and OpenTelemetry `urdr.lag.events` / `urdr.stopped` metrics. Register any
of the advertised types on the same App. An undeclared type panics.
Requests and records carry both `stream_type` and `stream_id`. Each command
still targets one stream. The HTTP endpoint serves one type. See the
[FoundationDB example](FOUNDATIONDB.md) for
`foundationdb.Open(clusterFile, domain, source, shards, streamTypes...)`.

### Choosing a database at startup

Package [`backend`](../backend) opens an App on a database the application
chooses when it starts. `backend.Postgres` and `backend.FoundationDB` are
configurations, and both are a `backend.Opener`:

```go
type Opener interface {
    Open(ctx context.Context, opts ...urdr.Option) (*urdr.App, error)
}
```

The [server example](../examples/backend/cmd/server/main.go) chooses with
a switch. The code after `Open` uses only features both databases have;
FoundationDB lacks several (see the list below), so an application that
uses them runs on PostgreSQL only:

```go
func chooseBackend(name string) (backend.Opener, error) {
    switch name {
    case "postgres":
        return backend.Postgres{
            ConnString: os.Getenv("DATABASE_URL"),
            Options:    []postgres.Option{postgres.WithOutcomeRetention(retention)},
        }, nil
    case "foundationdb":
        domain := cmp.Or(os.Getenv("FDB_DOMAIN"), "tasks")
        return backend.FoundationDB{
            ClusterFile: os.Getenv("FDB_CLUSTER_FILE"),
            Domain:      domain, Source: domain, Shards: 2,
            StreamTypes: []string{"task"},
            Options:     []foundationdb.Option{foundationdb.WithOutcomeRetention(retention)},
        }, nil
    }
    return nil, fmt.Errorf("URDR_BACKEND %q: want postgres or foundationdb", name)
}

func run(ctx context.Context) (err error) {
    opener, err := chooseBackend(cmp.Or(os.Getenv("URDR_BACKEND"), "postgres"))
    if err != nil {
        return err
    }
    app, err := opener.Open(ctx)
    if err != nil {
        return err
    }
    defer func() { err = errors.Join(err, app.Close()) }()
    // Register streams, commands and observers; then Migrate, Check and Serve.
}
```

Both types exist in every build, so the file needs no build tag.
`FoundationDB.Open` needs a binary built with `-tags=fdb`, cgo and the
[native client](FOUNDATIONDB.md). In any other build it returns an error
wrapping `errors.ErrUnsupported`, which `errors.Is` detects. A build
without the tag needs neither cgo nor the FoundationDB binding, so
`CGO_ENABLED=0` builds work.

The App that `Open` returns owns what `Open` opened, and `App.Close`
(§10) releases it. Defer it right after a successful `Open`, so that it
also runs when registration, `Migrate` or `Check` fails. On failure
`Open` returns a nil App and has released what it opened. `Open` passes
the App options through and returns the database's errors.

- **PostgreSQL**: `ConnString` is a pgx connection string, a URL or
  keyword/value settings. Empty uses pgx's defaults and the `PG*`
  environment variables, as `pgxpool.New` does. Its `pool_max_conns`
  sizes the pool (pgxpool's default is the greater of 4 and the number of
  CPUs); size it for the requests and the background work. `Options` are
  the store options of `postgres.Open`. `Open` connects and pings with
  `ctx`; canceling `ctx` afterwards does not close the pool. `Close`
  closes the pool after the App stops, waiting for connections in use. To
  share a pool, use `postgres.New` and `urdr.New` and close the pool
  yourself after `App.Close`.
- **FoundationDB**: the first open binds the domain to its `Source`,
  `Shards` (1–256) and `StreamTypes`; later opens must use the same
  values. `Options` are `foundationdb.WithOutcomeRetention` and
  `foundationdb.WithMaxGrantAge`. `Open` checks `ctx` before the
  synchronous bind, which cancellation cannot interrupt. Its errors begin
  with `foundationdb:` and wrap the cause. The Go binding keeps one handle
  per cluster file for the whole process, so `Close` releases no storage
  and leaves the domain binding as it is.

Command outcome retention is a store option with the same name and meaning
on both databases: `postgres.WithOutcomeRetention` in
`backend.Postgres.Options` and `foundationdb.WithOutcomeRetention` in
`backend.FoundationDB.Options`. App options carry no storage policy.
FoundationDB raises positive values below 10s to 10s.
Choose a duration longer than the retry and redelivery window. After
expiry the same command ID can execute again.

FoundationDB returns a connected App. It has single-stream commands
(`Execute`, `ExecuteSpeculative`), `State` and `StateAt`, `History`,
`Replay`, observers (`Observe`, `ObserveTo`, `ObserveBatch`), relays,
`Await`, `Check`, `Status`, `Run` and `Serve` with the application's
services, as [Independent storage service](#independent-storage-service)
lists. It lacks the following, which need PostgreSQL:

- **Panics when registered or served**: reactions (`React`, `ReactTo`,
  and with them `Step` and `StepResult`), the reactor options
  `WithNewEventsOnly` and `WithGiveUpAfter`, two-stream commands
  (`NewCommand2`, `NewCommand2With`), `NewUnique` and `ClaimUnique`,
  `AdminServer` (the admin API and web console) and `ServeEvents`
  (`EventService`).
- **Returns `FailedPrecondition`**: `ExecuteWith` with a transactional
  callback, `Command.Send`, timers (`Schedule`, `ScheduleAt`,
  `Unschedule`, `Cancel`), `Stream.Delete`, and the reactor operations
  `Retry`, `SkipFailed`, `Skipped`, `Pause` and `Resume`.
- **Behaves differently**: `Migrate` does nothing and `Store` returns nil,
  so there is no SQL access (`postgres.Pool`). A command with a command ID
  must name its stream ID: `new_id` generates one only for a command
  without a command ID, and otherwise the command is `InvalidArgument`.

A successful `Await` means the observer acknowledged the event. A crash
after the observer's own write can deliver the event again, so
deduplicate by `Delivery.Position`.

### Storage clusters

The rest of this section covers direct connections.

Use this mode to scale the number of application servers independently of
the number of event databases. Each server opens its own handle with the
same domain, stream type and mapping from stable names to PostgreSQL stores.
The directory is a separate database. No service URLs or RPC router are needed.

```go
// directory and first are caller-owned *postgres.Store values.
// ctx lasts for the service lifetime.
cluster, err := postgres.OpenCluster(ctx, directory, postgres.ClusterConfig{
    Domain: "carts", StreamType: "cart",
}, map[string]*postgres.Store{"east": first})
if err != nil {
    return err
}
defer cluster.Close()

app := urdr.NewCluster(cluster)
carts := urdr.NewStream[cart.Cart, *cartv1.CartEvent](app, "cart")
add := cartv1.NewCartServiceAddItemCommand(carts, cart.Cart.AddItem)
get := cartv1.NewCartServiceGetCartQuery(carts, cart.Cart.Get)
totals := urdr.NewReactor(app, "sku_index")
urdr.ObserveBatch(totals, carts, index.apply)
```

Bind `add` and `get` as usual. Call `app.Migrate(ctx)` to seed registered
observers, then start `app.Run` or `app.Serve`. For a complete shared index
with transactional receipts see [the load server](../tests/load/server.go).
A service can omit the index entirely.

Add a store to the startup map or call the following from deployment code
on **each** running server. The first enrollment starts redistribution.
An instance missing the destination fails requests to that destination.
See [operations](OPERATIONS.md#storage-clusters) for rollout and recovery.

```go
if err := cluster.Add(ctx, "west", second); err != nil {
    return err
}
// Optional deployment barrier. Use a deadline separate from the service context.
return cluster.WaitRebalanced(waitCtx)
```

- `OpenCluster` and `Add` migrate stores. Use the same shard count throughout.
  `ClusterConfig.Buckets` is fixed at enrollment (default 1024, range 1–65536).
  Close the App (`App.Close`) before closing the cluster, then close the pools.
- Commands, including `NewCommandWith`, state queries, `StateAt`, `History`
  and `HistoryBefore` use the stream ID. A command pins one store for
  the entire attempt including optimistic retries and outcome lookup.
  Supply a domain-wide unique command ID and the same explicit stream ID and
  payload on every retry. A command ID with a missing stream ID is
  `InvalidArgument` even with `new_id`. A generated ID without a command ID
  works but cannot resolve a lost response. Deduplication and payload checks
  happen on the owner. Reuse across unrelated databases cannot be detected
  globally. Keep the default unlimited retention for unbounded retries.
- `Observe` and `ObserveBatch` share work across App instances. `WithWorkers`
  applies per source. A batch contains one source and shard. Deduplicate each
  `Delivery.Position` in the shared destination, including after restarts.
  `Await` and generated after-queries select the token's original source.
  Unknown sources are rejected. A wait covers acknowledgement (including
  skips), without a guarantee about any other log or a replica's visibility.
- `Replay` and `ReplayBatch` capture heads for the attached sources before
  delivering any event. They scan each original log once. There is no
  cluster-wide snapshot or ordering across sources, even for a moved stream.
  Rebuild order-sensitive indexes by stream version or buffer gaps.
  `Status` reports each reactor separately by `Progress.Source`. These
  explicit operations read all attached databases. Avoid them on request paths.
- `App.Store()` returns nil. A cluster accepts one stream type, single-stream
  commands and observers. Registration rejects two-stream commands, unique
  claims, `React`/`ReactTo`, relays, `WithNewEventsOnly`, the embedded admin
  service and event subscriptions. Scheduling, reaction sends, inline
  transaction callbacks, deletion and unscoped reactor controls return
  `FailedPrecondition`. Use per-database operator tools for local progress.

### Starting a self-registering cell

For a dedicated stream type, create a shared directory database and a
separate event database for each cell. Each service reads its own YAML
document. Keep the file with the service's secrets.

```yaml
directory: postgres://directory/urdr
cell:
  name: tokyo-1
  endpoint: https://tokyo-1.example.org
  database: postgres://localhost/urdr
```

Use the same domain and registered stream type in every instance. In this
example `config` is an `io.Reader`, `ctx` lasts until service shutdown, and
`newOrdersClient` takes a service URL and returns a typed client.

```go
cell, err := postgres.OpenCell(ctx, "orders", "order", config)
if err != nil {
    return err
}
defer cell.Close()
app := urdr.New(cell.Store())
router := routing.Discover(cell, newOrdersClient)
```

Register local commands, queries and workers on `app` as usual. Bind the
gateway's calls using `routing.Bind` or call `router.Resolve(ctx, orderID)`.
The endpoint must serve the local handlers directly. Sending the same call
back through the gateway would recurse. Clients are created on demand and
replaced when an address changes. Use a shared HTTP transport.

Start another instance with a different name, endpoint and fresh local
database. Existing routers keep running with their original configuration.
The new cell requests automatic redistribution by bucket count. Optional
`cell.WaitRebalanced(ctx)` waits for its expansion. Use a deadline.

The first cell owns all 1024 buckets by default. To choose a different count
before enrollment, set YAML `cell.buckets` or `CellConfig.Buckets` to 1–65536.
Zero selects the default. Use the same count on every cell and restart.
The count is independent of log shards. It limits the number of cells that
can own data. A bucket moves as one unit, including all its streams.

The router hashes every stream ID locally, even on the first request during
a directory outage. Missing assignments and inactive local guards return
`postgres.ErrMoving`. A stale address or an unavailable owner can fail a call.
Keep the same command ID across retries. The store checks ownership on
stream reads and fences writes. Custom application read models need their
own freshness rules.

`OpenCell` normally opens and migrates both stores with default options.
During an outage an enrolled cell can reopen with the same local database,
domain, stream type, bucket count, name and endpoint. After an offline restart,
`WaitRebalanced` returns `postgres.ErrDirectoryUnavailable` until the worker
verifies the directory identity again. `Close`
stops workers and closes those pools. For existing migrated stores, use
`postgres.JoinCell(ctx, directory, local, postgres.CellConfig{Domain: "orders",
StreamType: "order", Name: name, Endpoint: endpoint})`. The caller owns
these pools. Use one stable service URL per logical cell across replicas.
The [operational requirements](OPERATIONS.md#self-registering-cells) include
initial enrollment, trust, temporary directory storage and recovery.

Both cell modes require one stream ID per key, single-stream commands,
domain-wide command IDs and equal shard counts. Keep timers, schedules,
unique claims, two-stream commands and custom transaction writes outside
these cells. The application manages its read models.

### Moving existing streams

`OpenPartitions` is the alternative for deployments with an explicitly
configured set of stores. Keep each domain in one mode.

Use a separate directory database and dedicated cell databases with equal
shard counts. Migrate all stores first. Follow the [enrollment procedure](OPERATIONS.md#moving-streams-between-cells)
before enabling traffic. Each key must equal the ID of one stream of the
declared type. Use the same domain, names and typed clients on every router.

```go
cells := map[string]*postgres.Store{"east": east, "west": west}
partitions, err := postgres.OpenPartitions(ctx, directory, "orders", "order", cells)
if err != nil {
    return err
}
defer partitions.Close()
router := routing.New(partitions, "orders", clients)
```

Use `router` with `routing.Bind` for reads and writes. The router checks cached
ownership on the cell and resolves stale entries again through the directory.
Pass the service lifetime context. The first open establishes the baseline.
If only `east` was enrolled, opening the expanded map above starts moving
existing keys to `west` in the background. Use a new router with the new
map. An existing router keeps its configuration. No separate call to
`Rebalance` is required. A normal restart only resumes unfinished work.

`partitions.WaitRebalanced(ctx)` optionally waits for this worker. Use a
deadline when checking readiness. Canceling the wait leaves the worker
running. `Close` or canceling the service context stops it. Close the
database pools after the worker stops.

Pass `postgres.WithAutoRebalance(false)` as the final argument to
`OpenPartitions` to suppress this worker. Other enabled processes can still
move keys. For manual placement, disable automatic execution everywhere,
then preview up to ten moves and execute the reviewed list.

```go
plan, err := partitions.Plan(ctx, "west", 10)
if err != nil {
    return err
}
for _, move := range plan {
    if err := partitions.Move(ctx, move); err != nil {
        return err
    }
}
```

`Rebalance(ctx, "west", 10)` plans and executes in one call and returns the
completed moves even on error. It balances assigned key counts and prioritizes
unfinished moves. To move a known hot key, call `Move` with
`postgres.Move{Key: "42", From: "east", To: "west"}`. `Advance` commits one
phase and returns true when complete. Retry the same move after interruption.
The destination must never have owned that key. Concurrent plans can become stale.

Enrolled cells support single-stream commands only. Keep uniqueness, timers,
schedules, two-stream operations and custom transactional writes outside these
cells. Use domain-wide unique command IDs. Route retries with the same ID after
`postgres.ErrMoving` or a rejected stale write. Direct reads from old owners
can return stale state. `History` retains the original log coordinates, so
interpret `Envelope.Key()` with `Origin` (the serving database when empty).
`Replay` and subscriptions read each database's own log only.

Command tokens, subscription cursors, and exported event keys contain a persistent
database source ID. `Await` and subscriptions reject another database's position
with `InvalidArgument`. Positions are opaque to applications. Local store rows,
failure positions, and SQL span keys still use local shard/sequence coordinates.
`store.LocalPosition` validates source identity; diagnostic parsers such as
`ParseToken` do not establish ownership. Separate read-model databases need their
own durable consumed-source checkpoints; local `Await` is not a cross-DB barrier.

### Batch reads and typed RPC forwarding

Bound public key lists and check ownership of each item before returning it.
The starter uses individual stream reads. For bulk access, implement a
batch query against your own index.

Use `urdr.Forward(client.Method)` when a local handler deliberately exposes a
trusted remote RPC's error contract. It returns a typed `Handler[C, R]` and
preserves the remote Connect code, message and protobuf details. Without that
explicit adoption, Connect v2 hides a returned remote verdict as an internal
error. Headers/trailers are not forwarded; local errors and causes remain
unchanged. Forward makes one call and adds no retry or persistence. Use
`RemoteCommand.Send` for durable effects from reactors. Authentication and
actor propagation remain the application's responsibility.

Neither helper requires a new proto option or generator convention. Batch
queries are ordinary proto-defined RPCs with handwritten typed handlers;
forwarded handlers can be used wherever generated bindings take a handler.
