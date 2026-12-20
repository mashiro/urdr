# urdr

urdr is a Go framework for building distributed CQRS applications on
PostgreSQL 19 or later. Define commands, events and queries in `.proto`,
write state transitions and event handlers in Go, and choose where to
store your read models. urdr provides sharded event storage, optimistic
concurrency, typed batch delivery, replay, reactions, timers,
subscriptions over Connect, and telemetry.

> **Status: in development.** There is no release and no published module
> yet, and the API changes whenever a change makes it better. An
> application gets urdr's own protos (`urdr/v1/options.proto` and the rest)
> from `urdr proto`, without the Buf Schema Registry (docs/API.md §3).

The optional [FoundationDB client](docs/FOUNDATIONDB.md)
supports multiple stream types in one App, configurable shards,
single-stream commands, state reads and observers.
It requires the `fdb` build tag. PostgreSQL remains the full-featured store.
Use [`github.com/mashiro/urdr/backend`](docs/API.md#choosing-a-database-at-startup)
to select either database at startup. On FoundationDB an App lacks
reactions, timers, `Unique`, two-stream commands and the admin server,
among others; the backend section lists them.

## What it does

- **Commands over Connect** (connect-go v2): a command loads its stream's
  state, decides events, and appends them in one PostgreSQL `SERIALIZABLE`
  transaction with optimistic concurrency and automatic `40001` retry. A
  command id makes retries return the first outcome. A command can also
  decide on two streams atomically (`NewCommand2`).
- **Sharded event log on PostgreSQL**: every stream hashes to a logical
  shard (default 64) with its own strictly contiguous, gap-free sequence
  `(shard, seq)`. Writes, reactors and
  relays can share one database. For a dedicated stream type, a
  [storage cluster](docs/API.md#storage-clusters) lets any number of App
  instances use multiple writable PostgreSQL databases. Add a database
  without adding an API server or changing the command and query handlers.
- **[Independent storage server](docs/CLUSTER_SERVER.md)**. Run
  `urdr server --config urdr.yaml` and point Apps at one endpoint with
  `urdr.Connect`. Add or retire databases without changing the Apps.
  Try the [Docker walkthrough](docs/CLUSTER_SERVER.md#runbook) with
  `mise exec -- python3 tests/cluster/run.py` and inspect placement and
  delivery with `urdr cluster status`.
- **Application-owned read models**: use `Observe` or `ObserveBatch` on
  a reactor. The application chooses its database, schema and indexes.
  Deduplicate by `Delivery.Position` and acknowledge after committing.
  `ReplayBatch` rebuilds from history without moving live progress.
- **Queries** read stream state or application data. A query can wait
  for the reactor to acknowledge a command token.
- **Unique** enforces cross-stream claims in the command transaction.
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
- **Operations**: retrying or skipping failed deliveries,
  pausing/resuming reactors, exact O(1) lag metrics, an admin service with
  a web console (embedded or standalone against PostgreSQL), the `urdr`
  CLI, gRPC reflection, snapshots, stream history and deletion, and
  OpenTelemetry via the `otel` extension.
- **PostgreSQL standalone or with Redis**: runs with PostgreSQL alone
  (row-based `urdr_leases` and shard/control-table polling); optionally accepts
  `coord/redis` for cross-process signaling and lease offloading.
- **Types over conventions**: generics carry the stream's state, event
  union, command and response, so most wiring mistakes are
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

The [cart example](examples/cart/cart.go) reads current cart state and
counts units of each SKU in a single-process in-memory index.

```go
totals := urdr.NewReactor(app, "sku_index")
urdr.ObserveBatch(totals, carts, index.apply)
```

`GetSkuTotals` accepts a command token in `after` to wait for delivery.
The example restores its index on startup and folds history for lists.
For a shared durable index, see the [load application](tests/load/server.go).
It commits receipts and increments together in a separate database.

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
mise run load           # cart state and item count
mise run load -e MODE=aggregate  # read SKU counts as projected
mise run load -e MODE=await      # wait for the write before reading SKU counts
mise run build:fleet    # build the developer-only AWS Spot test CLI
mise run load-cluster   # compare one App on 1, 2 and 4 event databases
mise run load-cells     # compare routed writes with 1, 2 and 4 limited PostgreSQL cells
mise run crash          # crash-recovery test loop on PostgreSQL
mise run gen            # regenerate protobuf and urdr wiring code
mise run console:build  # rebuild the embedded web console
```

After updating GitHub Actions, regenerate the lockfile with
[`gh actions-lock --no-narrow`](https://github.com/github/gh-actions-lock)
to keep full commit SHAs in workflows. Run
`gh actions-lock --verify-local` and `gh actions-lock --verify`. Review and
commit `.github/workflows/actions.lock` with the workflow changes.

For separate k6, application and database hosts, see the
[EC2 Fleet and SSM developer CLI](tools/fleet/README.md).
See [local consistency checks](proofs/README.md) for the TLA+ models and
[FoundationDB history](docs/FDB_HISTORY.md) for the original trials and replay instructions.

`mise run load` runs [a dedicated k6 target](tests/load) on two fresh
PostgreSQL databases on one server. The application commits SKU totals and
delivery receipts together in the second database. It has its own [Proto service](testdata/proto/urdrtest/load/v1/load.proto)
and reports telemetry as `urdr-load` when enabled.

The load server sizes checkpoint and report writers automatically. To
fix either limit, set its environment variable before launching the server.
Omit it or use zero to follow `GOMAXPROCS`.

```sh
CHECKPOINT_WRITERS=2 REPORT_WRITERS=4 mise run load -e MODE=await -e VUS=32
```

Each mode creates carts and adds items. The default mode reads both
`GetCart` and `GetTotals`. The two SKU modes call only `GetSkuTotals`
after each addition, using the same SKUs across each user's successive
carts. Compare those two modes to measure the cost of waiting. Compare
`AddItem` rates across workloads since the number of reads differs.

`mise run load-cells` uses the same cart service to measure routed writes
on disposable PostgreSQL instances. See [cell load tests](docs/DISTRIBUTION.md#cell-load-tests)
for the resource limits, workload and interpretation.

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

### One application on several event databases

Use `postgres.OpenCluster` with a directory and named event stores, then
`urdr.NewCluster`. Each App binds its streams, commands and observers once.
A request uses the stream ID to reach one database directly. Background
workers follow each original log independently. The application owns any
shared index. See the [cart test](examples/cart/cart_test.go) for adopting
a single database and the [operating limits](docs/OPERATIONS.md#storage-clusters)
before expanding.

### Independent PostgreSQL cells

Typed remote commands and durable reactor retries connect independently
operated event-sourced databases. `routing` assigns new partition keys to cells.
For dedicated single-stream-type cells, [`postgres.OpenCell`](docs/API.md#starting-a-self-registering-cell)
takes just the shared directory connection and this cell's name, service URL
and database. Each cell stores the same fixed-size map of hash buckets.
Starting another cell automatically redistributes buckets. Existing routers
discover it without a restart. During [directory outages](docs/OPERATIONS.md#directory-outages)
new and existing keys in settled buckets can reach their owners. A handoff
pauses writes to the moving bucket and preserves original logs for delivery.
Applications own their [read models](docs/API.md#application-owned-read-models).
See [DISTRIBUTION.md](docs/DISTRIBUTION.md) for limits and acceptance tests.
