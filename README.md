# urdr

urdr is a Go framework for building distributed CQRS applications on
PostgreSQL 19 or later and FoundationDB 8.0.1. Define commands, events and queries in `.proto`,
write state transitions and event handlers in Go, and choose where to
store your read models. urdr provides sharded event storage, optimistic
concurrency, typed batch delivery, replay, Actions, timers,
subscriptions over Connect, and telemetry.

> **Status: in development.** There is no release and no published module
> yet, and the API changes whenever a change makes it better. An
> application gets urdr's own protos (`urdr/v1/options.proto` and the rest)
> from `urdr proto`, without the Buf Schema Registry (docs/API.md §3).

Each App uses one `urdr.Cell`. Import the [opener](docs/API.md#choosing-a-database-by-import)
for PostgreSQL or [FoundationDB](docs/FOUNDATIONDB.md) and pass it to
`urdr.Config.Open`. Both stores implement the same command, delivery and
administration APIs. Only FoundationDB needs cgo and the native client.
You can also pass a Cell directly to `urdr.New` or connect over HTTP.

## What it does

- **Commands over Connect** (connect-go v2): a command loads its stream's
  state, decides events, then checks the versions and appends the events
  in one transaction. PostgreSQL retries serialization conflicts. A
  command id makes retries return the first outcome. The generated client
  can [send a request again](docs/API.md#sending-a-command-again) after a
  lost response, a deployment or a restore without deciding it twice. A
  command can also decide on two streams atomically (`NewCommand2`).
- **Sharded event log on PostgreSQL**: every stream hashes to a logical
  shard (default 64) with its own strictly contiguous, gap-free sequence
  `(shard, seq)`. Writes, Views, Actions and
  relays share one database across App instances.
- **[Storage over HTTP](docs/API.md#independent-storage-service)**. Serve a Cell with `cluster.Handler` and connect with `urdr.Connect`.
- **[Lists](docs/API.md#lists)**: `NewList` keeps a row for each stream, and
  `By` finds and sorts the rows by their values. The Cell changes them in the
  transaction that stores the events, so a page has every command that
  returned. There is no table, no View and no token to wait for. Another version
  of a list gets its rows while commands go on. A command can
  [decide on the rows](docs/API.md#deciding-on-a-list) under a value (`RowsBy`),
  such as the open orders of a customer, and commits only if they are current.
- **Application-owned read models**: use `Observe` or `ObserveBatch` on
  a View. The application chooses its database, schema and indexes.
  Deduplicate by `Delivery.Position` and acknowledge after committing.
  `ApplyOnce` does this with receipts in the application's database, and
  `receipts/postgres` implements them for PostgreSQL. See
  [how to choose](docs/API.md#choosing-how-to-handle-repeats).
  `ReplayBatch` rebuilds from history without moving live progress.
- **[Tracked Views](docs/API.md#tracked-views)** commit each update together with
  evidence of it in the application's database. A query can wait for that
  evidence and read in the snapshot that proves it. An Action can wait
  for it too, and another generation of the View can take over while commands go
  on.
- **Queries** read stream state or application data. A query can wait
  for a View or an Action to handle the events of a command.
- **[Actions](docs/API.md#6-reacting-to-events)** do everything else that follows
  an event: call other systems with stable keys, record steps, send commands to
  this or another App and set timers. They run in parallel across shards, at
  least once, with their own progress, retries and pause.
- **Unique** enforces cross-stream claims in the command transaction.
- **[Emission contract](docs/API.md#emission-contract)**: the Cell checks in
  the command transaction that a writer agrees with the other releases on
  event cases, upcaster versions, claim rules and required processing.
- **Any web framework**: commands and queries are plain Go functions;
  `httpjson` answers them over plain HTTP with JSON from Echo, Gin, chi or
  `net/http`.
- **Subscriptions & Relays**: other services follow events over Connect
  (`EventService.Subscribe`) using an opaque shard-vector `cursor` (with
  optional `shards` filtering), or receive them via Kafka (`publish/kafka`)
  or Redis Streams (`publish/redis`).
- **Failed deliveries**: an event that keeps failing holds back its own
  stream, not the other streams of its shard, up to a limit. It is retried
  until it succeeds or is skipped.
- **Operations**: pausing and resuming Views, Actions and relays, per-shard lag metrics, an admin service with
  a web console (embedded or standalone against a Cell), the `urdr`
  CLI, gRPC reflection, snapshots, stream history and deletion, and
  OpenTelemetry via the `otel` extension.
- **Shared delivery progress**. Workers pull shard batches and acknowledge
  each grant after handling it. A worker that loses its grant can cause
  redelivery. Redis is optional for publishing events to Redis Streams.
- **Types over conventions**: generics carry the stream's state, event
  union, command and response, so most wiring mistakes are
  compile errors ([docs/API.md §11](docs/API.md#11-what-the-compiler-checks)).

## A taste

The proto, from [examples/cart](examples/cart/proto/cart/v1/cart.proto):

```proto
service CartService {
  rpc AddItem(AddItemRequest) returns (AddItemResponse) {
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

message AddItemRequest {
  string cart_id = 1 [(urdr.v1.stream) = {}];
  string command_id = 2 [(urdr.v1.command_id) = true];
  urdr.v1.Resend resend = 5; // filled in by the generated client
  // ...
}

message GetCartRequest {
  string cart_id = 1 [(urdr.v1.stream).existing = true];
}

message GetSkuTotalsRequest {
  string after = 1 [(urdr.v1.after) = true];
  string sku = 2;
}

message CartEvent {
  option (urdr.v1.events).stream_type = "cart";
  oneof event {
    ItemAdded item_added = 1;
    ItemRemoved item_removed = 2;
  }
}
```

The [cart example](examples/cart/cart.go) reads current cart state and
counts units of each SKU in a single-process in-memory index.

```go
totals := urdr.NewView(app, "sku_index")
urdr.ObserveBatch(totals, carts, index.apply)
```

`GetSkuTotals` accepts a command token in `after` to wait for delivery.
The example restores its index on startup. A separate Action logs a
notification for each addition. A retry can repeat the log with the same key.
For a shared durable index, see the [load application](tests/load/target/server.go).
It commits receipts and increments together in a separate database.

An order list by customer needs none of this. A `List` has the row of each
stream as its last command left it, as in the
[orders example](examples/orders/orders.go):

```go
list := urdr.NewList(orders, "orders", Order.Row)
byEmail := urdr.By(list, "email", (*shopv1.Order).GetEmail)
```

## Starting an application

```sh
go run github.com/mashiro/urdr/cmd/urdr@latest new myapp
```

The [starter](examples/starter/cmd/server/main.go) names its PostgreSQL
opener, its application and its telemetry in `urdr.Config` and calls
`urdr.Run`. Its database URL and listener are in `.env`, which `Run` reads
when it starts, after your own settings in `.env.local`. It has no authentication.
[Add authentication](docs/API.md#adding-authentication) before exposing it
publicly.

To [switch to FoundationDB](docs/API.md#choosing-a-database-by-import),
import `github.com/mashiro/urdr/store/foundationdb`, set
`Open: foundationdb.Open` and supply a FoundationDB URL in `DATABASE_URL`.
`urdr.Run` migrates, checks and serves the App, then closes it and the
Cell on interrupt or SIGTERM. Use `urdr.RunContext(ctx, cfg)` to manage
cancellation and handle errors yourself.

## Documentation

- [docs/SPEC.md](docs/SPEC.md) — requirements, guarantees, and distributed design.
- [docs/API.md](docs/API.md) — developer API, options, and compile-time checks.
- [docs/OPERATIONS.md](docs/OPERATIONS.md) — crashes, outages, backups and restores.
- [Third-edition design proposal](docs/design/README.md) — target behavior,
  implementation evidence, acceptance tests and review history.

## Developing urdr

Repository-wide builds, vet, lint and tests require cgo and the
[FoundationDB 8.0.1 client and headers](docs/FOUNDATIONDB.md).
The CLI and PostgreSQL applications build without them.
CI runs `scripts/check-database-deps` on a runner without the client.

Run `mise install` to install the development tools. [mise](https://mise.jdx.dev/)
reads `mise.lock` on Linux and macOS (x64 and arm64). CI uses `--locked`. After
changing `mise.toml`, run `mise lock` and commit the updated lockfile
and any dependency locks under `.mise/locks/`.
Use `mise lock --bump github:mashiro/otelop` to update otelop to the
latest release. Docker Compose manages the databases in `compose.yaml`.
[tools/sbx](tools/sbx/README.md) describes an optional Docker Sandbox, a
Linux environment with these tools and its own Docker Engine.

```sh
mise run check          # lint, generated code, console check, default tests and proofs
mise run test:proofs    # verify the Quint models without a database
mise run test           # runs tests against disposable PostgreSQL and Redis
mise run test:cells     # run tests/ on all three Cells plus native FoundationDB tests
mise run bench          # benchmarks on PostgreSQL
mise run load           # cart state and item count on PostgreSQL
mise run load foundationdb  # same workload on FoundationDB
mise run load -e MODE=aggregate  # read SKU counts as projected
mise run load -e MODE=await      # wait for the write before reading SKU counts
mise run build:fleet    # build the developer-only AWS Spot test CLI
mise run crash          # crash-recovery test loop on PostgreSQL
mise run gen            # regenerate protobuf and urdr wiring code
mise run console:build  # rebuild the embedded web console
```

CI runs the shared `tests/` suite in three parallel jobs. To reproduce one,
run `mise run test:cells postgres`, `mise run test:cells memory` or
`mise run test:cells foundationdb`. Omit the argument to run all three.
Each job uses a disposable Linux Go container and PostgreSQL for application
data. All three verify the native client against the
[Fleet release hashes](tools/fleet/fdb-release.sh). The FoundationDB job
also verifies the server and creates two fresh clusters for native tests.

For a focused run, choose one Cell and pass a Go test pattern. The package
defaults to `./tests`. Use `.` for the Cell contract and select its direct
or HTTP subtest by name.

```sh
mise run test:cells memory --run '^TestHandlerDecidesOnTheStreamsState$'
mise run test:cells postgres --run '^TestPostgresCell$/^direct$/^short$' .
mise run test:cells foundationdb --run '^TestFoundationDBCell$/^http$/^short$' .
```

Filtered runs skip coverage, fail on skipped tests and fail if no test
matches. Memory and PostgreSQL use the host toolchain and Go cache.
Application tests use a disposable PostgreSQL instance unless you set
`URDR_TEST_POSTGRES_URL`. The memory contract in `.` needs no container.
Filtered FoundationDB runs use the Linux container and share the Docker
volume `urdr-v3-go-build-linux` across worktrees by default. The volume caches the pinned client and
server downloads alongside Go builds. Every use checks the release hash.
A filtered run of the root package, the application suite or the Fleet
driver alone starts one fresh cluster. The native storage suite and full
matrix still start both.

CI runs dependency checks, offline Fleet tests, lint and package tests in
four parallel jobs. They restore the same Go and npm cache. Only the lint
job on main saves it. The package job starts PostgreSQL and Redis while
preparing its tools, then runs `mise run test --packages-only`. Coverage
waits only for the package job and the three Cell profiles.
Locally, `mise run check` still includes the shared suite on PostgreSQL.

On the host, mise sets `GOFLAGS` to `-trimpath` so Go can reuse compiled
packages across worktrees that share a `GOCACHE`. The first build with this
flag recompiles packages. Changes to source files, dependencies or build
flags still cause cache misses. Stack traces use module paths. To get
absolute source paths for debugging, pass `-trimpath=false` directly to
`go test`.

Go does not limit the size of its build cache. The lint, build and test tasks
run `scripts/trim-go-cache` first. When the cache has more than 20 GiB, it
removes what no build has used for two hours. On the host this is the cache of
all your Go projects. The Docker volume above has the same limit. A `go test`
that you run directly does not trim.

The Cell jobs restore Go modules and compiled packages from a common cache.
Only the FoundationDB job on main saves it, since that job builds the most
packages. Tests run with `-count=1`, even on a cache hit. To reuse these
caches locally, set `URDR_CELL_CACHE` to a Docker volume name or a dedicated
absolute directory writable by Docker. Full runs discard caches by default.

Use full version tags in GitHub Actions workflows. After updating an action,
run [`gh actions-lock`](https://github.com/github/gh-actions-lock)
to pin commit SHAs in the lockfile. Run
`gh actions-lock --verify-local` and `gh actions-lock --verify`. Review and
commit `.github/workflows/actions.lock` with the workflow changes.

For separate k6, application and database hosts, see the
[EC2 Fleet and SSM developer CLI](tools/fleet/README.md).
See [Quint models](proofs/README.md) for the protocol checks and design proofs, and
[FoundationDB history](docs/FDB_HISTORY.md) for the original trials and replay instructions.

`mise run load` runs [the cart target](tests/load/target) on a fresh Cell.
Choose `postgres` (the default) or `foundationdb` before the k6 flags.
Both use the same [Proto service](testdata/proto/urdrtest/load/v1/load.proto)
and the same handlers. The application commits SKU totals and delivery
receipts together in a separate PostgreSQL database. It reports telemetry as
`urdr-load` when enabled.

```sh
mise run load postgres     -e COMMAND_IDS=1 -e VUS=1,8,32 -e DURATION=15s
mise run load foundationdb -e COMMAND_IDS=1 -e VUS=1,8,32 -e DURATION=15s
```

The FoundationDB target needs the native client, headers and `fdbcli` on
the host. The task starts a disposable single-process server in Docker
with 1 GiB of memory and SSD storage. It binds to loopback on port 14671
(override with `URDR_LOAD_FDB_PORT`). The task removes the server and the
databases it created on exit. Use these runs for local comparisons only.

Set `REPORT_WRITERS` to limit concurrent report writers. Omit it or set
it to zero to use one writer per four logical processors, rounded up
from `GOMAXPROCS`. The connection pool size caps the number of writers.

```sh
REPORT_WRITERS=4 mise run load -e MODE=await -e VUS=32
```

Each mode creates carts and adds items. The default mode reads both
`GetCart` and `GetTotals`. The two SKU modes call only `GetSkuTotals`
after each addition, using the same SKUs across each user's successive
carts. Compare those two modes to measure the cost of waiting. Compare
`AddItem` rates across workloads since the number of reads differs.

## Repository layout

- `store/` — storage values and the PostgreSQL and FoundationDB adapters.
- `celltest/` — shared tests of the `urdr.Cell` contract.
- `publish/` — broker relay contract (`publish/kafka`, `publish/redis`).
- `receipts/` — receipts of `ApplyOnce` and evidence of tracked Views (`receipts/postgres`).
- `admin/` — embedded and standalone admin server + Svelte web console.
- `subscriber/` — Go client bookkeeping for `EventService.Subscribe`.
- `otel/` — OpenTelemetry SDK extension.
- `httpjson/` — plain HTTP/JSON handler adapter.
- `urdrtest/` — test helpers for handlers, Views, Actions, and end-to-end runs.
- `cmd/urdr/`, `cmd/protoc-gen-urdr/` — CLI and protobuf code generator.
- `tests/load/` — standalone k6 server and workloads.
- `examples/cart/`, `examples/orders/`, `examples/starter/` — example applications.
