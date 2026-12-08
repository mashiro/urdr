# urdr

urdr is a Go framework for building CQRS applications on an event store.
You define commands, events and queries in `.proto`, write the state,
command handlers and read models in plain Go, and urdr does the rest:
loading streams, optimistic concurrency, projections, reactions, timers,
subscriptions over Connect, and telemetry.

> **Status: in development.** There is no release and no published module
> yet, and the API changes whenever a change makes it better. An
> application gets urdr's own protos (`urdr/v1/options.proto` and the rest)
> from `urdr proto`, without the Buf Schema Registry (docs/API.md §3).

## What it does

- **Commands over Connect** (connect-go v2): a command loads its stream's
  state, decides events, and appends them with optimistic concurrency,
  deciding again after a lost race. A command id makes a retry return the
  first outcome. A command can also decide on two streams at once.
- **Events are proto**: each stream type's events are one message with a
  `oneof`, stored as binary protobuf. Upcasters handle shape changes that
  proto's own rules do not cover.
- **Read models in your own SQL**: each projection is either inline (in the
  command's transaction, so clients read their own writes at once, and a
  `UNIQUE` constraint keeps a value unique across streams) or in the
  background (it may lag, and a query can wait for a command's position).
- **Queries from the proto**: a query answers from a stream's current
  state without a projection, or from a background projection after the
  client's command, wired from an option as commands are; lists are read
  a page at a time by key.
- **Reactors** for side effects and process managers: at-least-once
  delivery, steps that a retried reaction does not do again, commands
  with ids derived from the event, timers, optional partitions by
  stream, and a new reactor that can start at the new events only.
- **Any web framework**: commands and queries are plain Go functions;
  `httpjson` answers them over plain HTTP with JSON from an Echo, Gin,
  chi or `net/http` handler, as a Connect server would.
- **Subscriptions**: other services follow the events over a Connect
  streaming RPC, with a Go `subscriber` package doing the bookkeeping.
- **Relays to a broker**: the same events published to Kafka
  (`publish/kafka`) or a Redis stream (`publish/redis`), at least once
  and each stream's in order, keyed by stream; another broker is one
  method (`publish.Publisher`).
- **Operations**: rebuilding, resuming and skipping projections, pausing
  and resuming reactors, lag and
  health, an admin service with a web console (also served from the
  database alone, `admin.Serve`), and the `urdr` command calling it, gRPC server
  reflection, snapshots, stream
  history and deletion, and spans and metrics through OpenTelemetry, set
  up by the `otel` extension.
- **PostgreSQL, SQLite and MySQL** adapters behind one `store.Store`
  contract, with a default adapter in portable SQL (`store/sql`) for
  other SQL databases. What tells the processes of a change, and what
  keeps a reactor to one process at a time, can be given to Redis
  (`coord/redis`); the database's transactions alone keep the data right,
  so a Redis outage only slows things down.
- **Types over conventions**: generics carry the stream's state, event
  union, command and response, so most wiring mistakes are compile errors
  ([docs/API.md §11](docs/API.md#11-what-the-compiler-checks)).

urdr favours CQRS convenience over strict event sourcing: it keeps what
makes an application easy to write and run, and leaves out machinery such
as tag-based consistency across many streams (DCB). One process and one
database is a complete deployment; nothing in the design prevents running
more processes later.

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
  rpc GetTotals(GetTotalsRequest) returns (GetTotalsResponse) {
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

The state and a command handler, in plain Go:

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

func (c Cart) AddItem(_ context.Context, cmd *cartv1.AddItemRequest) ([]*cartv1.CartEvent, error) {
	return urdr.Events(cartv1.ItemAdded_builder{Sku: cmd.GetSku(), Quantity: cmd.GetQuantity()}.CartEvent()), nil
}
```

The wiring, with what `protoc-gen-urdr` generates from the options above:

```go
app := urdr.New(postgres.New(pool)) // or sqlite.Open("cart.db"), mysql.Open(dsn)
carts := urdr.NewStream[Cart, *cartv1.CartEvent](app, "cart")
totals := urdr.NewBackground(app, "cart_totals", urdr.WithSchema(totalsSchema, "cart_totals"))
urdr.OnBatch(totals, carts, projectTotals)

if err := app.Migrate(ctx); err != nil { /* ... */ }
server := &Server{
	CartServiceCommands: cartv1.BindCartServiceCommands(
		cartv1.NewCartServiceAddItemCommand(carts, Cart.AddItem),
		cartv1.NewCartServiceRemoveItemCommand(carts, Cart.RemoveItem),
	),
	CartServiceQueries: cartv1.BindCartServiceQueries(
		cartv1.NewCartServiceGetCartQuery(carts, Cart.Get), // from the cart's state
		cartv1.NewCartServiceGetTotalsQuery(totals, getTotals(app.DB())), // after the client's command
	),
}
err := app.Serve(ctx, ":8080", cartv1connect.ServeCartService(server), urdr.ServeEvents(carts))
```

`app.Serve` runs the background work and serves Connect, gRPC and
gRPC-Web, checking each request against its protovalidate rules. The
whole example is [examples/cart](examples/cart).

## Starting an application

```sh
go run github.com/mashiro/urdr/cmd/urdr@latest new myservice --module example.com/myservice
```

writes a small web service to grow from: tasks that belong to their
users, with commands, queries, a projection, a reactor, authentication,
tests and a server, and the buf workspace that generates its code. Its
README says what to run next, and its `AGENTS.md` tells coding agents
the rules a change must keep. [examples/starter](examples/starter) is
what it writes.

## Documentation

- [docs/SPEC.md](docs/SPEC.md): what urdr does and why, and what is out of
  scope.
- [docs/API.md](docs/API.md): the developer API, section by section, from
  the proto to testing and the adapter contract.
- [docs/OPERATIONS.md](docs/OPERATIONS.md): what a crash or an outage
  leaves behind and what urdr does about it, side effects outside the
  database, and backing up and restoring.
- [examples/cart](examples/cart): a shopping cart using the API, with its
  tests.
- [examples/starter](examples/starter): the application `urdr new` writes.

## Developing urdr

Code generation runs the Go and Connect plugins locally, avoiding remote
plugin execution quotas. They are `tool`s of `go.mod`, so they
are the versions of the protobuf and Connect modules the code runs with.
protovalidate's `validate.proto` is kept in `proto/buf/validate`, so buf
fetches nothing; the first run still needs network access to fetch Go
modules.

Install the development tools with `mise install` and start Docker with
Compose v2 or later. `mise run test` starts PostgreSQL, MySQL and Redis
in a separate Compose project for each run, waits for them to accept
connections, and removes their containers and volumes on exit. They use
random ports on loopback. SQLite uses a temporary file.

To supply a server yourself, set `URDR_TEST_POSTGRES_URL` (admin database
URL), `URDR_TEST_MYSQL_URL` (go-sql-driver DSN) or `URDR_TEST_REDIS_URL`
(Redis URL). The task starts only the services without an override.
For a direct Go test invocation, pass the URLs or use the same wrapper,
for example `scripts/with-test-db postgres -- go test ./store/postgres`.

[mise.toml](mise.toml) also installs the latest [otelop](https://github.com/mashiro/otelop)
for viewing telemetry. Update it with `mise upgrade github:mashiro/otelop`.
The `otelop-inspect` agent skill in
`.claude/skills` comes from otelop's repository (`skills-lock.json`);
`npx skills update` updates it.

| Task | What it does |
| --- | --- |
| `mise run check` | Every check below, in parallel |
| `mise run test [packages]` | Runs the tests, once: each adapter's with its contract's tests (`store/storetest`, `coord/coordtest`, `publish/publishtest`) on PostgreSQL, SQLite, MySQL and Redis, and the `urdr` package's, in `tests/`, on the PostgreSQL adapter; writes the runs' coverage of urdr's code (generated code, examples and the contracts' tests left out) to `coverage.out` and prints the total; `go tool cover -html=coverage.out` shows it by line |
| `mise run test:redis` | Only the part of `test` that needs Redis: `coord/redis`'s and `publish/redis`'s tests |
| `mise run bench [flags]` | Runs the benchmarks in `tests/bench_test.go` on the PostgreSQL that `db:up` starts and on SQLite (not part of `check`); flags go to `go test`, e.g. `-bench=Execute -count=6` |
| `mise run load [postgres\|sqlite] [flags]` | Starts the example on a fresh database of that PostgreSQL and on SQLite (or the one named) and load-tests it over HTTP with k6 (`tests/load/cart.js`; not part of `check`); flags go to `k6 run`, e.g. `-e VUS=1,16 -e DURATION=1m`. Disables telemetry by default; set `OTEL_SDK_DISABLED=false` with `otelop` running to capture traces and metrics for measurement |
| `mise run crash [rounds]` | Kills the application again and again (50 times by default) while it runs commands, reactions and timers, on that PostgreSQL (both adapters), on SQLite and on MySQL, then checks that nothing was lost or done twice (`tests/crash_load_test.go`; not part of `check`) |
| `mise run gen` | Writes `examples/starter` from `urdr new`'s templates, and generates the Go code from the protos (`buf generate`; the plugins run locally with `go tool`) |
| `mise run gen:check` | Fails if the generated code is not what the protos generate, or `examples/starter` not what `urdr new` writes |
| `mise run lint:go` | golangci-lint: vet, formatting, and exhaustive switches over event unions |
| `mise run lint:proto` | `buf lint` and `buf format` |
| `mise run lint:breaking` | `buf breaking` against `HEAD` |
| `mise run build` | Builds the `urdr` and `protoc-gen-urdr` commands into `bin/` |
| `mise run tidy` | `go mod tidy` |
| `mise run lint:tidy` | Fails if `mise run tidy` would change a file |
| `mise run console:build` | Generates the web console's AdminService client and builds the console into `admin/dist` (Node, `npm ci`) |
| `mise run console:check` | Fails if building the console again changes `admin/dist` or its client, or if it does not type-check |
| `mise run db:up`, `mise run db:down` | Starts, or stops and removes, the PostgreSQL that `bench`, `load` and `crash` use (Docker Compose project `urdr-dev`, on `127.0.0.1:55432`, with fsync disabled) |

To run the example on that database:

```sh
mise run db:up
DATABASE_URL='postgres://postgres:postgres@127.0.0.1:55432/postgres?sslmode=disable' \
OTEL_TRACES_EXPORTER=none OTEL_METRICS_EXPORTER=none OTEL_LOGS_EXPORTER=none \
go run ./examples/cart/cmd/cart

curl -H 'Content-Type: application/json' \
  -d '{"cartId": "42", "sku": "apple", "quantity": 2}' \
  http://localhost:8080/cart.v1.CartService/AddItem
```

`DATABASE_URL='sqlite:cart.db'` runs it on a SQLite file instead.
Without the `OTEL_*_EXPORTER=none` variables it sends traces, metrics and
logs over OTLP to `OTEL_EXPORTER_OTLP_ENDPOINT`; `otelop start` runs
otelop on the default OTLP ports and shows them at http://127.0.0.1:4319/.
To inspect spans, database statements and latency breakdowns during a load
test, start `otelop` and run `OTEL_SDK_DISABLED=false mise run load postgres
-e VUS=1 -e DURATION=5s`, then query the recorded telemetry with `otelop
query` or open the web UI; keep telemetry disabled when measuring raw
throughput.
Its admin server serves the web console at http://127.0.0.1:9090/.
`admin.Serve` serves the same console from the database alone, while the
application runs or not, in a small command of the application's own
that opens its store ([docs/API.md](docs/API.md) §9); the `urdr` command
links no database driver.

## Repository layout

The repository is one Go module, `github.com/mashiro/urdr`, tagged
`v0.x.y`. An application gets only the dependencies of the packages it
imports: the database drivers, the Redis client, the Kafka client and
the OpenTelemetry SDK come with `store/postgres`, `store/sqlite`,
`store/mysql`, `coord/redis`, `publish/redis`, `publish/kafka` and
`otel`, and stay out of an application that does not import them. A contract is a package, and its implementations are
the packages under it, as `image/png` is under `image`.

| Path | Contents |
| --- | --- |
| `*.go` | The `urdr` package: the API applications use |
| `store/` | The adapter contract: the database that holds the events, with `storetest`, the contract's tests that every adapter runs |
| `store/sql/` | The default adapter, in portable SQL for a dialect |
| `store/postgres/` | The PostgreSQL adapter, with `postgrestest` for tests |
| `store/mysql/` | The MySQL adapter (the default adapter with MySQL's dialect), with `mysqltest` for tests |
| `store/sqlite/` | The SQLite adapter, with `sqlitetest` for tests |
| `coord/` | The contract of what coordinates the processes: a Signal and Leases, with `coordtest`, their tests and ones that work or fail for tests |
| `coord/redis/` | A Signal and Leases on Redis for the adapters that take them, with `redistest` for tests |
| `publish/` | The contract of what publishes the events to a message broker: a Publisher, with `publishtest`, its tests |
| `publish/kafka/` | A Publisher to a Kafka topic |
| `publish/redis/` | A Publisher to a Redis stream |
| `urdrtest/` | Testing an application: `Decide`, `React`, `Run`, `Settle` |
| `httpjson/` | Calling commands and queries from another web framework's handler over plain HTTP with JSON |
| `subscriber/` | Following an application's events from Go |
| `otel/` | The OpenTelemetry extension |
| `cmd/protoc-gen-urdr/` | The protoc plugin writing command wiring and event wrapping methods |
| `admin/` | The web console, and the admin service from an application's database alone (`admin.Serve`) |
| `admin/web/` | The console's source: SvelteKit and shadcn-svelte, built into `admin/dist` (committed, embedded) |
| `cmd/urdr/` | The `urdr` command, operating an application through its admin service (it links no database driver), writing the protos an application imports, and starting an application |
| `internal/engine/` | Command execution, following events, timers |
| `proto/urdr/v1/` | urdr's protos: options, `EventService`, `AdminService` |
| `proto/buf/validate/` | protovalidate's `validate.proto` (Apache-2.0), which urdr and applications import |
| `gen/`, `internal/gen/`, `admin/web/src/gen/`, `admin/dist/` | Generated code (do not edit) |
| `testdata/proto/` | Protos for urdr's own tests |
| `tests/` | The `urdr` package's tests, on the PostgreSQL adapter, and benchmarks; `tests/load/`, the k6 load test of the example |
| `examples/cart/` | The example application, with its generated code |
| `mise-tasks/` | The tasks above |
