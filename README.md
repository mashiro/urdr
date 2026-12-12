# urdr

urdr is a Go framework for building distributed CQRS applications on
PostgreSQL 19 or later. You define commands, events, views and queries in `.proto`,
write the state, command handlers and typed views in plain Go, and urdr
does the rest: sharded event storage, optimistic concurrency, automatic
view batching and indexing, blue-green view rebuilds, reactions, timers,
subscriptions over Connect, and telemetry.

> **Status: in development.** There is no release and no published module
> yet, and the API changes whenever a change makes it better. An
> application gets urdr's own protos (`urdr/v1/options.proto` and the rest)
> from `urdr proto`, without the Buf Schema Registry (docs/API.md §3).

## What it does

- **Commands over Connect** (connect-go v2): a command loads its stream's
  state, decides events, and appends them in one PostgreSQL `SERIALIZABLE`
  transaction with optimistic concurrency and automatic `40001` retry. A
  command id makes retries return the first outcome. A command can also
  decide on two streams atomically (`NewCommand2`).
- **Sharded event log on PostgreSQL**: every stream hashes to a logical
  shard (default 64) with its own strictly contiguous, gap-free sequence
  `(shard, seq)`. Writes, background views, projections, reactors and
  relays run across stateless Go processes sharing one PostgreSQL database, with no
  global sequence hotspot or sequencer process. Independent database cells are
  the scale-out design in [DISTRIBUTION.md](docs/DISTRIBUTION.md).
- **Typed read models without SQL boilerplate**:
  - **`StreamView`**: inline materialized view derived directly from a
    stream's post-command state `S` — zero view read-before-write,
    batched upserts, typed secondary indexes, and built-in keyset
    pagination.
  - **`View`**: event-driven typed protobuf view supporting both `Inline()`
    and `Background()` modes, automatic batch prefetch & coalescing,
    per-shard `After(token)` read-your-writes, and zero-downtime
    blue-green version rebuilds.
  - **`Unique`**: first-class cross-stream uniqueness claims (`AlreadyExists`
    on collision, O(1) `Lookup`) with no dummy projection tables.
  - **`SQLProjection`**: raw PostgreSQL SQL escape hatch with native
    `pgx/v5` access (`postgres.Pool`, `postgres.Tx`) when joins or
    custom relational schemas are needed.
- **Queries from the proto**: answer from a stream's current state, a
  typed `View`/`StreamView`, or custom SQL after a command's consistency
  `token`, wired from proto options.
- **Reactors** for side effects and process managers: shard-native
  parallel execution (zero wasted log scanning), at-least-once delivery,
  named `Step` checkpoints, deterministic idempotency keys, timers,
  pausing/resuming, and `WithNewEventsOnly`.
- **Any web framework**: commands and queries are plain Go functions;
  `httpjson` answers them over plain HTTP with JSON from Echo, Gin, chi or
  `net/http`.
- **Subscriptions & Relays**: other services follow events over Connect
  (`EventService.Subscribe`) using an opaque shard-vector `cursor` (with
  optional `shards` filtering), or receive them via Kafka (`publish/kafka`)
  or Redis Streams (`publish/redis`).
- **Operations**: rebuilding, resuming and skipping views/projections,
  pausing/resuming reactors, exact O(1) lag metrics, an admin service with
  a web console (embedded or standalone against PostgreSQL), the `urdr`
  CLI, gRPC reflection, snapshots, stream history and deletion, and
  OpenTelemetry via the `otel` extension.
- **PostgreSQL standalone or with Redis**: runs with PostgreSQL alone
  (row-based `urdr_leases` and shard/control-table polling); optionally accepts
  `coord/redis` for cross-process signaling and lease offloading.
- **Types over conventions**: generics carry the stream's state, event
  union, view message, command and response, so most wiring mistakes are
  compile errors ([docs/API.md §11](docs/API.md#11-what-the-compiler-checks)).

## A taste

The proto, from [examples/cart](examples/cart/proto/cart/v1/cart.proto):

```proto
service CartService {
  rpc AddItem(AddItemRequest) returns (AddItemResponse) {
    option (urdr.v1.command) = {stream_id: "cart_id", command_id: "command_id"};
  }
  rpc GetCart(GetCartRequest) returns (GetCartResponse) {
    option (urdr.v1.query) = {stream_id: "cart_id"};
  }
  rpc GetTotals(GetTotalsRequest) returns (GetTotalsResponse);
  rpc GetSkuTotals(GetSkuTotalsRequest) returns (GetSkuTotalsResponse) {
    option (urdr.v1.query) = {after: "after"};
  }
}

message CartEvent {
  option (urdr.v1.events) = true;
  oneof event {
    ItemAdded item_added = 1;
    ItemRemoved item_removed = 2;
  }
}
```

State, command handler, and typed views in plain Go:

```go
// Inline view derived straight from Cart state (batched writes, zero application SQL):
summaries := urdr.NewStreamView(app, carts, "cart_summaries",
	func(id string, c Cart) *cartv1.CartSummary {
		if len(c.Lines) == 0 {
			return nil
		}
		var items int32
		for _, q := range c.Lines {
			items += q
		}
		return cartv1.CartSummary_builder{
			CartId: id, Lines: int32(len(c.Lines)), Items: items,
		}.Build()
	},
)

// Aggregate each SKU across carts in the background.
totals := urdr.NewView[*cartv1.GetSkuTotalsResponse](app, "sku_totals",
	urdr.BackgroundMode[*cartv1.GetSkuTotalsResponse]())
urdr.Project(totals, carts, projectSkuTotals)
```

`GetTotals` reads one cart's inline summary as soon as a write returns.
[`projectSkuTotals`](examples/cart/cart.go) counts units of a SKU across
carts. `GetSkuTotals` reads that projection as it stands unless the caller
passes a command token in `after`.

## Starting an application

Build `urdr` (`mise run build`) and scaffold a starter application:

```sh
./bin/urdr new myapp
```

## Documentation

- [docs/SPEC.md](docs/SPEC.md) — requirements, guarantees, and distributed design.
- [docs/API.md](docs/API.md) — developer API, options, and compile-time checks.
- [docs/OPERATIONS.md](docs/OPERATIONS.md) — crashes, outages, and PostgreSQL backups.

## Developing urdr

Tools are managed by [mise](https://mise.jdx.dev/) (`mise.toml`) and
databases by Docker Compose (`compose.yaml`):

```sh
mise run check          # lint, generated code, console check, and all tests
mise run test           # runs tests against disposable PostgreSQL and Redis
mise run bench          # benchmarks on PostgreSQL
mise run load           # cart state and inline summary, no projection wait
mise run load -e MODE=aggregate  # read SKU counts as projected
mise run load -e MODE=await      # wait for the write before reading SKU counts
mise run crash          # crash-recovery test loop on PostgreSQL
mise run gen            # regenerate protobuf and urdr wiring code
mise run console:build  # rebuild the embedded web console
```

`mise run load` runs [a dedicated k6 target](tests/load) on a fresh
PostgreSQL database. It has its own [Proto service](testdata/proto/urdrtest/load/v1/load.proto)
and reports telemetry as `urdr-load` when enabled.

Each mode creates carts and adds items. The default mode reads both
`GetCart` and `GetTotals`. The two SKU modes call only `GetSkuTotals`
after each addition, using the same SKUs across each user's successive
carts. Compare those two modes to measure the cost of waiting. Compare
`AddItem` rates across workloads since the number of reads differs.

## Repository layout

- `store/` — database contract, `store/postgres` adapter, and `store/storetest`.
- `coord/` — optional external signaling and leases (`coord/redis`).
- `publish/` — broker relay contract (`publish/kafka`, `publish/redis`).
- `admin/` — embedded and standalone admin server + Svelte web console.
- `subscriber/` — Go client bookkeeping for `EventService.Subscribe`.
- `otel/` — OpenTelemetry SDK extension.
- `httpjson/` — plain HTTP/JSON handler adapter.
- `urdrtest/` — test helpers for handlers, reactions, and end-to-end runs.
- `cmd/urdr/`, `cmd/protoc-gen-urdr/` — CLI and protobuf code generator.
- `tests/load/` — standalone k6 server and workloads.
- `examples/cart/`, `examples/starter/` — example applications.

For the independent-database design, see [DISTRIBUTION.md](docs/DISTRIBUTION.md).


### Independent PostgreSQL cells

Typed remote commands and durable reactor retries connect independently
operated event-sourced databases. `routing` assigns new partition keys to cells without relocating
existing keys. For [application-owned read models](docs/API.md#application-owned-read-models),
`urdr.Observe` delivers typed events to a handler and `Stream.Replay` feeds
history to the same handler. Only the application knows where it writes. See [the distribution contract](docs/DISTRIBUTION.md)
for current guarantees and limits; automatic migration and cross-cell atomic
transactions are not provided.
