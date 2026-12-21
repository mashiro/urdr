# AGENTS.md

Guidance for coding agents working on urdr. Read [README.md](README.md)
first; [docs/SPEC.md](docs/SPEC.md) says what urdr does and why,
[docs/API.md](docs/API.md) is the developer API, and
[docs/OPERATIONS.md](docs/OPERATIONS.md) says what failures leave behind
and how to back up and restore. The code and those documents must agree.

## Decisions the owner made

Follow these unless the owner says otherwise:

- **Design for large-scale commerce.** A shop must be able to start on one
  node and grow within one FoundationDB cluster without rewriting its
  business logic. Independent shops own their storage and workers.
- **CQRS convenience over strict event sourcing.** When a design choice is
  between an event-sourcing purist mechanism and something easier to use,
  pick the easier one. Dynamic Consistency Boundaries (DCB) were left out
  on purpose; a command on two streams (`NewCommand2`) and `urdr.Unique`
  cover cross-stream consistency. Do not add heavy event-sourcing
  machinery (tag-based consistency, archiving tiers, crypto-shredding)
  unless asked.
- **Breaking changes are welcome.** urdr is in development with no users
  and no release. Change the public API, the `urdr.Cell` contract,
  `urdrtest` or the generated code whenever the result is better; add no
  compatibility shims or deprecations. Update every caller and the docs in
  the same change.
- **Proto-first.** Commands, events and queries are defined in
  `.proto`; do not generate proto from Go types. Generating needs no Buf
  Schema Registry: the Go plugins run with `go tool` or `go run`,
  protovalidate's `validate.proto` is kept in `proto/buf/validate`, and
  `urdr proto` writes urdr's protos and `validate.proto` for an
  application. Add no BSR dependency. When `go.mod`'s `buf.build/gen/go/bufbuild/protovalidate`
  module changes, replace `validate.proto` (and its `LICENSE`) with the
  one of the commit in the module's version, from
  github.com/bufbuild/protovalidate.
- **One event store per App.** Design around FoundationDB, using one
  domain in one cluster, or one PostgreSQL database. Keep database
  optimizations in their adapters. Use sharded logs (default 64 shards)
  with per-shard positions and stateless application processes.
- **Declare stream types only with `urdr.NewStream`.** Never bind the list
  to the database. Adding a type must leave the existing database usable
  without reconfiguration.
- **Choose the database by import.** Pass one opener to `run.Config.Open`.
  Do not select storage with build tags. Use separate main packages for
  environments that need different databases. Each urdr package, command
  and example imports at most one database, except for urdr's own tests
  and `tools/fleet/fdbload`.
- **Design `urdr` for binary distribution.** Users should not have to
  compile the CLI. Keep it free of database and cgo dependencies.
  Wait for the owner's explicit request before creating releases, tags
  or release automation.
- **Keep application code small.** Do not grow urdr into a rich framework.
- **Ask before pushing.** Work on a branch and commit there; do not push,
  open pull requests or change remotes unless the owner asks.

## Scaling one event store

- FoundationDB splits and moves ranges when storage is added. Scale
  PostgreSQL by increasing capacity on the database host. Applications
  handle any routing between independent shops. Use durable delivery,
  idempotency and compensation for effects across shops.
- For storage and delivery changes explain contention on a hot stream,
  shared bottlenecks, loss of storage and adding capacity. Moving between
  databases requires an offline export and import outside urdr.
- Report throughput, latency and recovery only for tested configurations.
  Distinguish goals from guarantees the implementation provides today.

## Application data belongs to the application

- urdr owns the event log, command outcomes, delivery, retries and durable
  progress for its workers. It exposes typed events and stable event
  identities to application handlers.
- The application decides how to store its own data. It may use the same
  database as urdr, a separate database of any kind, or no database at all.
  Sharing a database is always optional. Sharing a development container
  says nothing about which database or transaction a handler uses.
- Keep application storage behind the handler. urdr must not need the
  application's connection string, driver, SQL dialect, schema or credentials.
  Do not add application database adapters to urdr to support this boundary.
- Distinguish delivery from the effects of a handler. A crash after an
  external write but before acknowledgement can cause redelivery. Explain
  how to handle duplicates and what a successful wait guarantees. Never
  promise an atomic commit across independent systems.

## Performance tests

Use the [EC2 Fleet and SSM CLI](tools/fleet/README.md) for distributed
performance measurements. Keep otelop enabled. Send application traces
and metrics, generator metrics and all nodes' host metrics to the
receiver over OTLP. Drain exporters and stop otelop before retrieving
the original `otelop-0/otelop.duckdb`. Keep it with the run results,
report its path and inspect it read-only.

To compare versions, use the saved results of the previous version and run
only the new one, once. Take repeated samples as separate time windows of
that run.

`mise run test:fleet` checks the CLI and load scripts offline.
`mise run build:fleet` builds the controller. Follow the Fleet guide
for cloud permissions, resource costs, cleanup and evidence checks.

## Commands

The development tools are in `mise.toml`, including otelop for telemetry
(the `otelop-inspect` skill). Docker Compose runs the database services
defined in `compose.yaml` (PostgreSQL and Redis). Run tasks with mise;
they are scripts in `mise-tasks/`.

- `mise run check`: lint, generated-code check, breaking-change check,
  console check and `mise run test`. Run it before calling a change done.
  It does not run `test:cells`, `test:fleet` or `scripts/check-database-deps`,
  which CI also runs.
- `mise run test [packages]`: runs `go test ./...` against disposable
  PostgreSQL and Redis containers on ephemeral loopback ports. The root
  package's tests run the Cell contract (`celltest`). Each publisher runs
  `publish/publishtest` beside its own tests. `tests/` runs on PostgreSQL
  by default and uses the same cases on each Cell. Merges coverage to `coverage.out`. To reuse running
  services, set `URDR_TEST_POSTGRES_URL` or `URDR_TEST_REDIS_URL`. Direct
  `go test` invocations can use
  `scripts/with-test-db postgres redis -- go test ./...`.
- `mise run test:cells` runs the shared suite on memory and FoundationDB
  in Linux containers on amd64 or arm64. Pass `memory` or `foundationdb`
  for one CI job. Both use disposable PostgreSQL for application data.
  The FoundationDB job also runs the native integration tests, including the three
  socket tests and the native Fleet test. It verifies both downloads
  against `tools/fleet/fdb-release.sh` before starting fresh clusters.
- `mise run test:redis` runs the `publish/redis` tests.
- Repository-wide builds, lint, vet and tests require cgo and the
  [FoundationDB 8.0.1 client and headers](docs/FOUNDATIONDB.md).
  The container suites install the verified client themselves.
  `scripts/check-database-deps` checks the production dependency graph
  and builds all packages outside the FoundationDB path with cgo off.
- Outside `mise run test:cells`, point `URDR_TEST_FDB_CLUSTER_FILE` at a
  disposable cluster file to run `go test ./run/... ./cluster` with fresh
  domains. The fixed-domain tests in `store/foundationdb`,
  `internal/fdbcell` and the root package use fresh databases at
  `/tmp/4500.cluster` and `/tmp/4501.cluster` with `URDR_TEST_FDB_CLUSTER_FILE=/tmp/4500.cluster`.
  [proofs/foundationdb](proofs/foundationdb/README.md) runs them in a
  container. The macOS client package has no server: run the release's
  Linux `fdbserver` in a container with the public address
  `127.0.0.1:<port>` and `-l 0.0.0.0:<port>`, publish it on the host's
  loopback at the same port, write the cluster file
  (`cell:c4500@127.0.0.1:4500`) and run `configure new single ssd` with
  the Mac's `fdbcli`. `TestRecovery`, `TestSourceScope` and
  `TestTypedPacket` in `internal/fdbcell` connect to PostgreSQL on the
  Unix socket `/var/run/postgresql`, which macOS lacks; run them in the
  container.
- `mise run bench [flags]`: runs benchmarks (`tests/bench_test.go`) on
  PostgreSQL (`mise run db:up`).
- `mise run load [k6 flags]`: builds the dedicated server in `tests/load`
  on a fresh PostgreSQL database and drives it with `tests/load/cart.js`.
  Use this for local smoke tests. Its OTLP service name is `urdr-load`.
  Telemetry is off by default (`OTEL_SDK_DISABLED=true`); pass
  `OTEL_SDK_DISABLED=false` when inspecting traces with `otelop`. Set
  `LOAD_ADDR` when something else serves `127.0.0.1:8080`, and pass
  `-e COMMAND_IDS=1` to send a command id with each command. At full
  rate the traces can overflow otelop; sample them
  (`OTEL_TRACES_SAMPLER=parentbased_traceidratio`) when comparing runs.
- `mise run crash [rounds]`: repeatedly kills a child process running
  commands, reactions, and timers on PostgreSQL (`tests/crash_load_test.go`).
- `mise run build`: builds `urdr` and `protoc-gen-urdr` into `bin/`.
- `mise run gen`: regenerates Go code after a `.proto` change.
  `mise run gen:check` fails if committed code differs.
- `mise run lint:go`, `mise run lint:proto`, `mise run lint:breaking`,
  `mise run lint:tidy`.
- `mise run tidy`: `go mod tidy` after dependency changes.
- `mise run console:build`: regenerates the console's TypeScript client and
  builds into `admin/dist`. `mise run console:check` fails if committed
  build differs.

## Module

The repository is one Go module, `github.com/mashiro/urdr`. Do not split
it into several modules. `admin/web/go.mod` holds no Go code and keeps `node_modules` out of the module.

- Contracts and implementations follow `image` / `image/png`:
  - `urdr.Cell` with `store/postgres`, `store/foundationdb`,
    `urdrtest.NewCluster`, the HTTP client and `celltest`.
  - `publish` with `publish/kafka` and `publish/redis` and
    `publish/publishtest`.
- Keep heavy dependencies (`pgx/v5`, `go-redis`, `franz-go`, OTel SDK) in
  the packages that need them, never in `urdr` core, `store` or
  `publish`.
- After a dependency changes, run `mise run tidy`.

## Generated code

`gen/`, `examples/cart/gen/`, `examples/starter/gen/` and `internal/gen/`
are generated by `buf generate` (see `buf.gen.yaml`). Never edit them by
hand; run `mise run gen`. `examples/starter/` is generated from
`cmd/urdr/starter/app` by `mise run gen`. Use Go's Opaque protobuf API
(`default_api_level=API_OPAQUE`): `X_builder{...}.Build()`, getters, and
`Which…()`.

The web console's `admin/web/src/gen/` and `admin/dist/` are generated by
`mise run console:build` and committed.

## How the API is designed

- Generics carry the types: an application passes typed functions and
  messages, never a `reflect` value, a name found by convention, or a
  bare `proto.Message` or `any`.
- Messages are named by pointer type (`*cartv1.AddItemRequest`); field
  accessors are method expressions (`(*cartv1.AddItemRequest).GetCartId`).
- Each stream type's events are one `oneof` union; `exhaustive` checks all
  switches.
- In the `urdr` package, `app.Serve` options are named for what they serve
  and `RunOption` has `Only` and `Except`. Other options are named `With…`.
- Use `Unique` for cross-stream claims. Applications own their read models.
  Deliver events with `Observe` or `ObserveBatch` and rebuild with `Replay`
  or `ReplayBatch`. Keep destination storage and deduplication in the app.
- Misusing registration panics; runtime failures are errors with Connect
  codes.

## Making a change

- An API change updates in the same commit or series: code, tests,
  `docs/API.md`, `docs/SPEC.md`, `docs/OPERATIONS.md`, `cmd/protoc-gen-urdr`,
  `examples/cart`, and `cmd/urdr/starter`.
- Contract behavior is tested in `celltest` and `publish/publishtest`.
  Run the same `tests/` suite with `URDR_TEST_CELL=postgres`, `memory` and
  `foundationdb`. The last requires `URDR_TEST_FDB_CLUSTER_FILE`. All
  three use isolated PostgreSQL databases for application data via
  `postgrestest.Pool`.
- A Cell checks expected stream versions and commits decisions atomically.
  Conditional state changes protect durable steps and timers. A subscriber
  advances a shard only by acknowledging its current grant.
- When changing event delivery or replay APIs, test an application
  handler with no access to urdr's database or transaction. Cover restart
  and redelivery when changing acknowledgement or retry behavior. A test
  that writes through the event store's transaction cannot prove independence.
- Tests of background work use `urdrtest.Run` and `urdrtest.Settle`
  instead of sleeping.
- Keep `mise run check` passing.

## Writing

- Code comments and docs are in plain English; doc comments begin with the
  documented identifier.
- Describe urdr on its own terms. Do not mention other frameworks in code,
  docs, commit messages, pull requests or comments.
- Commit messages follow Conventional Commits (`<type>(<scope>): <summary>`).
- For agent commits, use the Git identity of the agent doing the work
  for both author and committer.
- Add a `Co-Authored-By` trailer for the person who requested the work
  only if you can verify their Git name and email. If in doubt, omit the trailer.
  Never infer the requester from repository ownership or commit history.
- Keep agent attribution out of commit messages, pull requests and
  comments, including session links, project thread links and generated footers.
