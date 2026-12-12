# urdr — Developer API

The Go API an application developer uses, designed from [SPEC.md](SPEC.md).
The example application in [examples/cart](../examples/cart) exercises the
main features end to end.

**Starting an application**: `urdr new <dir>` (`go run
github.com/mashiro/urdr/cmd/urdr@latest new <dir>`) writes a Go module
(`--module`, the directory's name by default) with a task service on
PostgreSQL: commands with ids and expected versions, a query from stream
state, a list from an indexed inline `StreamView` with keyset pagination,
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
- **Proto-first read models before raw SQL**: most read models are typed
  protobuf messages managed by `StreamView` (inline, batched writes,
  derived from post-command state) or `View` (inline or background, event-driven with
  automatic batch coalescing and blue-green rebuilds), plus `Unique` for
  cross-stream uniqueness. Raw SQL projections (`NewInline`,
  `NewBackground`) remain available via `store.Tx` and `postgres.Pool` /
  `postgres.Tx` when complex SQL is needed.
- **PostgreSQL-native, sharded event log**: events are stored in a
  sharded log (default 64 shards) with per-shard contiguous sequences
  `(shard, seq)`. Commands return a compact string consistency `Token`
  scoped to the database source instead of a global monotonic counter.

## 1. Proto

Commands, responses, events, and read-model views are defined in `.proto`.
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
data from outside the stream (another view, another stream's `StateAt`, a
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
| `Token` | Opaque, source-scoped consistency token; pass to `View.Get(..., urdr.After(token))` or `AwaitQuery` |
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
  command-ID field. Reusing an ID with a different payload returns
  `InvalidArgument`. Generated bindings supply both accessors. Outcomes created
  before payload hashing cannot safely match new requests; no compatibility
  fallback is provided.
- `urdr.WithExpectedVersion(func(C) uint64)`: rejects with `Aborted` (not
  recorded) when the stream's current version differs from a non-zero
  expected version. For `Send`/scheduled commands, returns
  `FailedPrecondition` (recorded).
- `urdr.WithNewID[C](urdr.NewID)`: generates a UUIDv7 stream ID when the
  request's stream ID is empty.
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

## 4. Read models: Views, Uniqueness, and SQL Projections

urdr provides three layers of read models so applications write zero SQL
for standard CQRS views while retaining full PostgreSQL SQL when needed.

### Layer 1A: `StreamView` (inline, derived from stream state)

A `StreamView` materializes a stream's post-command state `S` directly
into a protobuf message `V` inside the command's PostgreSQL transaction
with **zero view read-before-write**. View mutations are batched; the
command also validates and appends events and commits its transaction. A
single-stream append without a command id, uniqueness claims or a stateful
inline callback uses one CTE followed by the view batch in the same
transaction. Any other single-stream command sends its command-id claim,
validation, events, unique claims, view writes and outcome as one batch
between BEGIN and COMMIT. Returning `nil` deletes the row.

```go
var ownerIndex = urdr.StringIndex("owner", (*tasksv1.Task).GetOwner)

views := urdr.NewStreamView(app, tasks, "tasks",
	func(id string, t Task) *tasksv1.Task {
		if !t.Created {
			return nil
		}
		return tasksv1.Task_builder{TaskId: id, Title: t.Title, Owner: t.Owner, Done: t.Done}.Build()
	},
	urdr.WithIndexes(ownerIndex),
)
```

Typed secondary index declarations:

- `urdr.StringIndex[V](name, func(V) string)`
- `urdr.IntIndex[V](name, func(V) int64)`
- `urdr.BoolIndex[V](name, func(V) bool)`
- `urdr.TimeIndex[V](name, func(V) time.Time)`

Querying a `StreamView`:

```go
// Point lookup by primary key (stream ID):
task, ok, err := views.Get(ctx, id)

// Indexed query with built-in keyset pagination:
page, err := views.List(ctx,
	ownerIndex.Eq(owner),
	urdr.PageToken(req.GetPageToken()),
	urdr.PageSize(req.GetPageSize()),
)
```

Index query options: `idx.Asc()`, `idx.Desc()`, `idx.Eq(v)`, `idx.Gt(v)`,
`idx.Gte(v)`, `idx.Lt(v)`, `idx.Lte(v)`, plus top-level `urdr.Desc()`,
`urdr.PageToken(tok)`, `urdr.PageSize(n)`.

Options on `NewStreamView`:

- `urdr.WithIndexes[V](idxs...)`: creates backing secondary indexes on
  PostgreSQL automatically during `app.Migrate`.
- `urdr.WithViewVersion[V](n)`: schema version (default 1). Raising `n`
  rebuilds the view from existing events during `app.Migrate`.

Call `views.Rebuild(ctx)` to rebuild a `StreamView` explicitly.

### Layer 1B: `View` (event-driven, inline or background)

A `View[V]` materializes a protobuf message `V` from one or more stream
types, either synchronously inside command transactions
(`urdr.InlineMode[V]()`, default) or asynchronously per shard across
application processes (`urdr.BackgroundMode[V]()`).

```go
totals := urdr.NewView[*cartv1.GetSkuTotalsResponse](app, "sku_totals",
	urdr.BackgroundMode[*cartv1.GetSkuTotalsResponse](),
	urdr.WithViewVersion[*cartv1.GetSkuTotalsResponse](1),
	urdr.WithViewWorkers[*cartv1.GetSkuTotalsResponse](8),
)

urdr.Project(totals, carts, func(_ context.Context, w *urdr.ViewTx[*cartv1.GetSkuTotalsResponse], e urdr.Envelope[*cartv1.CartEvent]) error {
	var sku string
	var delta int64
	switch e.Event.WhichEvent() {
	case cartv1.CartEvent_ItemAdded_case:
		added := e.Event.GetItemAdded()
		sku, delta = added.GetSku(), int64(added.GetQuantity())
	case cartv1.CartEvent_ItemRemoved_case:
		removed := e.Event.GetItemRemoved()
		sku, delta = removed.GetSku(), -int64(removed.GetQuantity())
	case cartv1.CartEvent_Created_case:
		return nil
	}
	w.Update(sku, func(cur *cartv1.GetSkuTotalsResponse) *cartv1.GetSkuTotalsResponse {
		cur.SetItems(cur.GetItems() + delta)
		return cur
	})
	return nil
})
```

`urdr.ProjectEvent(view, stream, getter, fn)` handles a single event case
without a `switch`.

`ViewTx[V]` methods:

- `w.Put(key, val)`: sets the row (nil deletes it).
- `w.Update(key, func(cur V) V)`: read-modify-write (receives a fresh
  empty `V` if absent; returning nil deletes).
- `w.UpdateIfExists(key, func(cur V) V)`: modifies only if the row exists.
- `w.Delete(key)`: deletes the row.

For each batch of events, urdr automatically prefetches every key touched
by `Update`/`UpdateIfExists` in **one** PostgreSQL query, coalesces all
mutations in memory in event order, and flushes all upserts and deletes in
one batched write.

Querying a `View[V]` with optional read-your-writes consistency:

```go
v, ok, err := totals.Get(ctx, sku, urdr.After(req.GetAfter()))
page, err := totals.List(ctx, urdr.AfterToken(req.GetAfter()), urdr.PageSize(20))
```

`*urdr.View[V]` implements `urdr.Awaiter` (`Await(ctx, token)`), so it can
be passed directly to `urdr.AwaitQuery` and generated
`New<Service><RPC>Query` helpers.

**Zero-downtime blue-green rebuilds**: raising `WithViewVersion[V](n)` on
a background `View` keeps the previous active version (`v(n-1)`) serving
all queries while workers backfill `v(n)` in a versioned table
(`urdr_view_<name>_v<n>`). Once `v(n)` catches up across all shards, urdr
atomically flips `active_version` in `urdr_views` to `n`.

Operating a background `View`: `Await(ctx, token)`, `Rebuild(ctx)`,
`Resume(ctx)`, `SkipFailed(ctx, key)`, `Skipped(ctx)`, `Retry(ctx, key)`,
`Err()`.

### Layer 2: `Unique` (cross-stream uniqueness)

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

### Layer 3: Raw SQL projections (escape hatch)

For arbitrary relational schemas, joins, or PostgreSQL-specific queries,
register a raw SQL projection with `urdr.NewInline` or
`urdr.NewBackground`:

```go
ledger := urdr.NewBackground(app, "ledger",
	urdr.WithSchema(`CREATE TABLE ledger (shard INT2, seq INT8, account_id TEXT, amount INT8, PRIMARY KEY (shard, seq))`, "ledger"),
	urdr.WithVersion(1),
	urdr.WithProjectionWorkers(8), // or urdr.SingleWriter() for 1 sequential worker
)

urdr.On(ledger, accounts, func(ctx context.Context, tx store.Tx, e urdr.Envelope[*accountv1.AccountEvent]) error {
	// tx.Exec / tx.Query / tx.QueryRow, or postgres.Tx(tx) for native pgx.Tx
	return nil
})
```

- `urdr.On`, `urdr.OnEvent`, and `urdr.OnBatch` receive `store.Tx`
  (`Exec`, `Query`, `QueryRow`).
- In an inline projection prefer `tx.Exec`: the handler runs before the
  command's events are appended, and what it gives `Exec` is sent together
  with them, so that the projection costs the command no round trip. `Exec`
  returns nil there, and a statement that fails fails the command once it
  is sent. A read through `tx` sends the append and the statements before
  it first, and the commit becomes a round trip of its own. A handler that
  calls `e.Key()` is run again once the events have their keys, in the
  append's transaction, and so are its stream's handlers from then on: one
  more round trip. After `postgres.Tx(tx)`, and in `ExecuteWith`'s
  function, every statement is sent as it is executed. A handler can run
  more than once for an event, and for a command that is then refused: do
  nothing in it but through `tx`.
- A background projection's round is two round trips whatever its handlers
  execute: one that begins its transaction and reads its events, and one
  that sends what the handlers gave `tx.Exec` with the round's checkpoint
  and COMMIT. `Exec` returns nil there too. A statement PostgreSQL
  refuses fails the round once it is sent, and the round is run once more
  with every statement sent as it is executed, so that the failure is
  returned by the `Exec` of the event it belongs to and the projection stops
  on that event: a handler runs twice for such a round. A read through `tx`
  sends the statements before it first; after `postgres.Tx(tx)` every
  statement is sent as it is executed.
- A rebuild, the first build of an inline projection and the retry of a
  skipped event send what the handlers execute the same way: a rebuild with
  its next read of events, 200 at a time, or with its COMMIT for the
  last of them, and a retry before its COMMIT.
  One that has a statement that fails is run once more from its start
  with every statement sent as it is executed. What a projection's reset
  or schema (`WithReset`, `WithSchema`) executes is kept too: its
  statements without arguments, a schema of several among them, are sent
  as one query, and the others as a batch.
- To use native `pgx/v5` APIs (`CopyFrom`, `SendBatch`, `pgx.CollectRows`),
  unwrap `postgres.Pool(app.Store())` for queries or `postgres.Tx(tx)`
  inside projection callbacks.
- `urdr.WithSchema(ddl, tables...)`, `urdr.WithReset(fn)`,
  `urdr.WithVersion(n)`, `urdr.WithProjectionWorkers(n)`, and
  `urdr.SingleWriter()` configure lifecycle and parallelism.
- A unique constraint violation in an inline SQL projection fails the
  command with `AlreadyExists`.
- The statements of a projection callback run with PostgreSQL's
  `enable_seqscan` off, so that changing one row of a small table by its key
  does not lock all of the table under SERIALIZABLE and fail the commands
  and rounds that change other rows. A statement no index serves still
  scans the table, and conflicts with every change of it; give the tables a
  projection changes by key an index on that key.
- A statement that finds a row by its key (`UPDATE ... WHERE key = $1`,
  `DELETE ... WHERE key = $1`) reads the index page the key is on, and under
  SERIALIZABLE a command that adds a row to that page conflicts with it. In
  an inline projection whose commands both change rows and add them, two
  such commands can fail each other and are sent again. An upsert (`INSERT
  ... ON CONFLICT (key) DO UPDATE`) changes the row without the read. Look
  for serialization failures that name read/write dependencies before
  rewriting a statement: in the EC example the cart service had them in 10
  of 261 sampled commands, and the order service, with an UPDATE by key as
  well, once in a run (docs/COMMAND_APPEND_BENCHMARK.md).
  An upsert inserts the row when there is none, where the UPDATE would
  change nothing: it needs a value for every column that has no default,
  and suits a row the projection is certain to have written. A row every command writes,
  such as a total, fails one of two commands that write it at once either
  way.

### `Envelope` and `Metadata`

```go
type Envelope[E proto.Message] struct {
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
  current folded state (strong consistency, no projection required):

  ```go
  getCart := urdr.StateQuery(carts, (*cartv1.GetCartRequest).GetCartId, Cart.Get,
    urdr.WithResponseVersion((*cartv1.GetCartResponse).SetVersion))
  ```

- **Typed Views**: call `StreamView.Get` / `StreamView.List` or
  `View.Get` / `View.List` directly. For a background `View`, pass
  `urdr.After(token)` / `urdr.AfterToken(token)` or wrap the RPC in
  `urdr.AwaitQuery(view, (*Req).GetAfter, handler)`.
- **Raw SQL queries**: read via `postgres.Pool(app.Store())`. Wrap
  background SQL projection queries with `urdr.AwaitQuery(proj, (*Req).GetAfter, handler)`
  (`*urdr.Background`, `*urdr.View[V]` and `*urdr.Reactor` implement
  `urdr.Awaiter`).
- **Keyset pagination (`Paginate`)**: for custom SQL lists,
  `urdr.Paginate(ctx, token, size, fetch, keyFn, urdr.WithPageSize(def, max))`
  returns `urdr.Page[T]` with `Items` and `Next`.
- **Stream history & deletion**:
  - `carts.History(ctx, id, afterVersion, limit)` (ascending)
  - `carts.HistoryBefore(ctx, id, beforeVersion, limit)` (descending)
  - `carts.StateAt(ctx, id, version)` (`0` for latest). The state at a
    version is built from the events the process keeps when it keeps them
    up to there, without a database call: a reaction or a handler that
    asks for the state at its event's or its command's version in the
    process that appended it reads nothing. The latest state is always
    read.
  - `carts.Delete(ctx, id)` deletes events, snapshots, and recorded
    steps once all background views, projections, and reactors have passed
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
  - Return `urdr.Skip(err)` to give up on an event immediately.
  - `WithGiveUpAfter(d)` automatically skips an event after failing for
    `d`.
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
  event cases on every read (commands, queries, views, projections,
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
  every background view, SQL projection, reactor, and relay. `app.Check()`
  reports any stopped projection/view for `/readyz`.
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
- **CLI (`cmd/urdr`)**: operates `AdminService` over Connect (links no
  database driver):
  `status`, `rebuild`, `pause`, `resume`, `skip [--event <shard:seq>]`,
  `skipped`, `retry <name> <shard:seq>`, `requests`, `scheduled`,
  `unschedule`, `streams`, `read`, `event <shard:seq>`, `state`,
  `watch [--cursor <tok>]`, `proto <dir>`, `new <dir>`.

## 10. The application & Testing

```go
pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
s := postgres.New(pool,
	postgres.WithShards(64),               // default 64
	postgres.WithSignal(urdrredis.Signal(rc)), // optional Redis pub/sub
	postgres.WithLeases(urdrredis.Leases(rc)), // optional Redis leases
)
app := urdr.New(s,
	urdr.WithExtensions(otel.New(otel.WithServiceName("cart"))),
	urdr.WithMaxAttempts(5),
	urdr.WithCommandIDRetention(7*24*time.Hour),
	urdr.WithStateCache(64<<20),
)
```

- `app.Migrate(ctx)`: creates urdr's tables, persists/verifies `shard_count`,
  creates view tables and secondary indexes, seeds `WithNewEventsOnly`
  reactors, and builds new/upgraded inline views and SQL projections. The
  schema and what a database starts with are one query; on a migrated
  database the views cost one read for them all, the reactors one call and
  the projections' versions one read, however many there are of each, and
  no view's table is locked. A projection built on a database without
  events reads no shard.
- `app.Run(ctx, opts...)`: runs background views, SQL projections,
  reactors, relays, and scheduled commands (`urdr.Only(...)`,
  `urdr.Except(...)`, `urdr.Schedules`).
- `app.Serve(ctx, addr, opts...)`: starts extensions, runs `app.Run`
  (configured via `urdr.RunWith`), and serves Connect/gRPC/gRPC-Web over
  HTTP/1.1 + h2c with `GET /readyz`. Use `app.Handler` / `app.AdminHandler`
  / `httpjson.Handle` / `httpjson.HandleQuery` to integrate with custom
  HTTP servers or web frameworks.
- **PostgreSQL options (`store/postgres`)**:
  - `postgres.WithShards(n)` (default 64)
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
| Querying a view index with the wrong value type (e.g. `intIndex.Eq("foo")`) | compiler (`Index[V, T]`) |
| Passing an inline `*StreamView` or `*Inline` to `urdr.AwaitQuery` | compiler (`Awaiter` implemented only by `*View[V]`, `*Background` and `*Reactor`) |
| Reading a `StreamView` or `View` into the wrong protobuf type | compiler (`*StreamView[S, E, V]`, `*View[V]`) |
| Using an admin option on `app.Serve` or a serve option on `AdminServer` | compiler (`ServeOption`, `AdminOption`) |
| Sending or scheduling a command without a `Cause` | compiler (`Cause`) |
| Missing an event case in a `switch` | `exhaustive` linter |

## 12. Packages

One Go module: `github.com/mashiro/urdr`. Heavy dependencies (`pgx/v5`,
`go-redis`, `franz-go`, OpenTelemetry SDK) live only in the packages that
need them — never in `urdr`, `store`, `coord`, or `publish`.

| Package | Contents |
| --- | --- |
| `github.com/mashiro/urdr` | Core CQRS + ES API: `App`, `Stream`, `Command`, `StreamView`, `View`, `ViewTx`, `Index`, `Unique`, `UniqueTx`, `Inline`, `Background`, `Reactor`, `Relay`, `StateQuery`, `AwaitQuery`, `Awaiter`, `Paginate`, `ServeEvents`, `Expose`, `Authorized`, `AdminServer` |
| `github.com/mashiro/urdr/store` | Adapter contract: `Store`, `Database`, `Events`, `Views`, `Uniques`, `Log`, `Followers`, `Steps`, `Rebuild`, `Overview`, `Timers`, `RequestQueue`, `Notices`, `Tx`, `EventKey`, `Cursor`, `TokenFor` |
| `github.com/mashiro/urdr/store/postgres` | PostgreSQL native adapter (`pgx/v5`): `New`, `Store`, `Option`, `WithShards`, `WithSignal`, `WithLeases`, `WithLeaseTTL`, `WithPollInterval`, `Pool`, `Tx` |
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
| `github.com/mashiro/urdr/tests` | Integration, crash, outage, and benchmark suite on PostgreSQL |

## 13. The adapter contract

`store.Store` is composed of focused interfaces: `Database`, `Events`,
`Views`, `Uniques`, `Log`, `Followers`, `Steps`, `Rebuild`, `Overview`,
`Timers`, `RequestQueue`, and `Notices`.

Key invariants every adapter satisfies (verified by `store/storetest`):

- **Sharded gap-free sequences**: `ShardCount()` logical shards
  (`ShardOf(ref)`), with per-shard contiguous sequences assigned inside
  `Append`'s `SERIALIZABLE` transaction so readers never skip or reorder
  within a shard.
- **Atomic command commit**: `Append` atomically checks deleted streams,
  expected versions, and `Outcome.Key` deduplication; increments shard
  sequences; inserts events; applies `Uniques`, inline `Views`, and any
  raw SQL callback on `store.Tx`; stores `Snapshots`; and records
  `Outcome` with its compact consistency `Token`. A store may call the
  callback before the append is confirmed, with records whose `Seq` is 0,
  so that what it executes travels with the append; a callback that needs
  the sequences returns `store.ErrUnconfirmed` and is called again, and the
  callback of an append without an event is called only once it is
  confirmed. Whenever it is called, what it executes is stored with the
  events or not at all.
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
- **Managed views**: `EnsureViews`, `ActiveViewVersion`, `ActivateView`,
  `GetView`, `GetViewsTx`, `ApplyViewsTx`, `ResetView`, and `ListView`
  with typed secondary indexes and keyset pagination.
- **Sharded followers**: `BehindShards`, `AdvanceShard`, `ReactShard`,
  `Reached(ctx, name, token)`, `Progress`, `Pause`/`Unpause`,
  `ReportFailure`/`Failures`, `SkipFailed`/`SkipReaction`/`Skipped`,
  `Retry`/`RetryReaction`, and `AcquireLease`. What a reaction records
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

Background work defaults to `min(shards, 8)` lease groups. `WithWorkers(n)`
sets that group budget; it is not multiplied by the number of processes.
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
and cancellation semantics. Projection groups owned by one process coalesce
queued work into bounded transactions while retaining their individual leases.
The group count controls distributed placement, not a promise of simultaneous
local projection transactions. A failed shared batch rolls back every included
checkpoint before per-shard error isolation.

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

For a bounded replay, call `carts.Replay(ctx, index)`. It reads all cart
IDs through the shard heads captured at the start, in order within each
shard, using the stream's upcaster. It stops at the first error. It does
not change the reactor's checkpoints or run other handlers. See the
[recovery procedure](OPERATIONS.md#rebuilding-an-application-owned-read-model).

## Independent databases and durable remote commands

Events remain the authoritative state. Typed inline views and `Unique` share the
command's database and transaction. External search, analytics, and other read
models can live in separate databases through reactors or `EventService`
subscribers; they are asynchronous. A built-in background `View` still uses its
application's database. `SQLProjection` receives that database's transaction;
it is not a distributed transaction across arbitrary databases.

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
(an urdr application keeps command outcomes forever unless
`WithCommandIDRetention` says otherwise). Changing a request under the same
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

Cell names are permanent logical identities; endpoints can change. Existing keys
retain their owner when cells are added. A bounded placement cache avoids repeated
directory queries; cache misses need the authoritative directory. This release
has no partition migration or write-fencing protocol. Do not manually change
assignments or direct writes around the router. Global lists need a dedicated read
model; they are not automatically fanned out. See [the distribution contract](DISTRIBUTION.md).

Command tokens, subscription cursors, and exported event keys contain a persistent
database source ID. `Await` and subscriptions reject another database's position
with `InvalidArgument`. Positions are opaque to applications. Local store rows,
failure positions, and SQL span keys still use local shard/sequence coordinates.
`store.LocalPosition` validates source identity; diagnostic parsers such as
`ParseToken` do not establish ownership. Separate read-model databases need their
own durable consumed-source checkpoints; local `Await` is not a cross-DB barrier.

### Batch reads and typed RPC forwarding

`StreamView.GetMany(ctx, ids)` and `View.GetMany(ctx, keys, After(token))`
return `map[string]V` with one independently decoded message per existing key.
Missing keys are omitted and duplicate keys collapse. An empty list performs
no storage read; an explicit `After` barrier is still validated and awaited.
`View` resolves its active version once for the whole batch, so a rebuild does
not mix versions within a response. `StreamView` uses its configured version,
just like `Get`. PostgreSQL fetches the rows in one query; resolving an active
version requires one additional query, independent of the number of keys.
These reads do not authorize rows: filter by the caller's ownership/permissions
before returning them. Bound public request sizes in proto, as `GetTasks` in
the starter does. There is no cross-cell snapshot guarantee.

```go
rows, err := summaries.GetMany(ctx, req.GetCartIds())
if err != nil {
    return nil, err
}
return cartv1.GetCartsResponse_builder{Carts: rows}.Build(), nil
```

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
