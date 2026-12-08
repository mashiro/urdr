# AGENTS.md

Guidance for coding agents working on urdr. Read [README.md](README.md)
first; [docs/SPEC.md](docs/SPEC.md) says what urdr does and why, and
[docs/API.md](docs/API.md) is the developer API, and
[docs/OPERATIONS.md](docs/OPERATIONS.md) says what failures leave behind
and how to back up and restore. The code and those documents must agree.

## Decisions the owner made

Follow these unless the owner says otherwise:

- **CQRS convenience over strict event sourcing.** When a design choice is
  between an event-sourcing purist mechanism and something easier to use,
  pick the easier one. Dynamic Consistency Boundaries (DCB) were left out
  on purpose; a command on two streams (`NewCommand2`) covers the case.
  Do not add heavy event-sourcing machinery (tag-based consistency,
  archiving tiers, crypto-shredding) unless asked.
- **Breaking changes are welcome.** urdr is in development with no users
  and no release. Change the public API, the `store.Store` contract,
  `urdrtest` or the generated code whenever the result is better; add no
  compatibility shims or deprecations. Update every caller and the docs in
  the same change.
- **Proto-first.** Commands, events and queries are defined in `.proto`;
  do not generate proto from Go types. Generating needs no Buf Schema
  Registry: the plugins are `go tool`s, protovalidate's `validate.proto`
  is kept in `proto/buf/validate`, and `urdr proto` writes urdr's protos
  and `validate.proto` for an application. Add no BSR dependency. When
  `go.mod`'s `buf.build/gen/go/bufbuild/protovalidate` module changes,
  replace `validate.proto` (and its `LICENSE`) with the one of the commit
  in the module's version, from github.com/bufbuild/protovalidate.
- **Single node is enough, scale-out stays possible.** Keep no state in a
  process that another process would need. Multi-node operation is not
  built, and nothing in the "Not in scope" list at the end of SPEC.md is
  built unless the owner asks for it.
- **Ask before pushing.** Work on a branch and commit there; do not push,
  open pull requests or change remotes unless the owner asks.

## Commands

The development tools are in `mise.toml`, including the latest otelop for
looking at telemetry (the `otelop-inspect` skill). Docker Compose runs
the database services defined in `compose.yaml`. Run tasks with mise;
they are scripts in `mise-tasks/`.

- `mise run check`: everything (lint, generated-code check, breaking-change
  check, tests). Run it before calling a change done.
- `mise run test [packages]`: runs `go test ./...`, once. Each adapter's
  package runs its contract's tests (`store/storetest`,
  `coord/coordtest`, `publish/publishtest`) beside its own, and the
  `urdr` package's tests, in `tests/`, run on the PostgreSQL adapter.
  It writes the coverage of every run, merged, to `coverage.out`; CI
  reports it with octocov (`.octocov.yml`), comparing a pull request
  with main. The task starts PostgreSQL, MySQL and Redis in disposable
  containers on ephemeral loopback ports. To use an existing service,
  set `URDR_TEST_POSTGRES_URL`, `URDR_TEST_MYSQL_URL` (go-sql-driver
  DSN) or `URDR_TEST_REDIS_URL`. Direct `go test` invocations can use
  `scripts/with-test-db postgres mysql redis -- go test ./...`.
- `mise run test:redis`: only the part of `test` that needs Redis:
  `coord/redis`'s and `publish/redis`'s tests.
- `mise run bench [flags]`: runs the benchmarks of urdr's main paths
  (`tests/bench_test.go`) on PostgreSQL and on SQLite, each as a
  sub-benchmark. `test` and `check` do not run them.
- `mise run load [postgres|sqlite] [k6 flags]`: builds and starts
  `examples/cart` on a fresh PostgreSQL database and on a SQLite file (or
  on the one named), and drives it over HTTP with the k6 script
  `tests/load/cart.js`, printing each operation's req/s and latency
  percentiles at each concurrency level. `test` and `check` do not run it.
  Telemetry is disabled by default (`OTEL_SDK_DISABLED=true`) so it does
  not skew throughput; when investigating latency, database round trips or
  span breakdowns, start `otelop` (`otelop start`), run with
  `OTEL_SDK_DISABLED=false` (e.g. `OTEL_SDK_DISABLED=false mise run load
  postgres -e VUS=1 -e DURATION=5s`), and inspect the recorded traces,
  spans and metrics with `otelop` (the `otelop-inspect` skill).
- `mise run crash [rounds]`: kills a child process running commands,
  reactions and timers again and again, on PostgreSQL (both adapters), on
  SQLite and on MySQL, and
  checks what the database holds afterwards (`tests/crash_load_test.go`).
  `test` and `check` do not run it; the crash tests at fixed points
  (`tests/crash_test.go`) are part of `test`.
- `mise run build`: builds the `urdr` and `protoc-gen-urdr` commands into
  `bin/`; run `urdr` as `./bin/urdr`.
- `mise run gen`: regenerates the Go code after a `.proto` change.
  `mise run gen:check` fails if the committed code differs.
- `mise run lint:go`, `mise run lint:proto`, `mise run lint:breaking`,
  `mise run lint:tidy`.
- `mise run tidy`: `go mod tidy`, after a dependency changes.
- `mise run console:build`: regenerates the console's TypeScript client and
  builds the console into `admin/dist` after a change in `admin/web` or
  `proto/urdr/v1`. `mise run console:check` fails if the committed build
  differs.

## Module

The repository is one Go module, `github.com/mashiro/urdr`, tagged
`v0.x.y`. Do not split it into several modules. The one other `go.mod`,
`admin/web/go.mod`, declares no Go code: it keeps the console's
`node_modules` out of the module (see "Generated code").

- A contract is a package and its implementations are the packages
  under it, as `image/png` is under `image`: `store` (the database that
  holds the events) with `store/sql`, `store/postgres`,
  `store/mysql` and `store/sqlite`; `coord` (Signal and Leases) with
  `coord/redis`; `publish` (a Publisher, which a relay publishes the
  events to a message broker with) with `publish/kafka` and
  `publish/redis`. Each implementation's test helper is under it
  (`store/postgres/postgrestest`, `coord/redis/redistest`);
  `publish/redis`'s tests use `redistest`, and `publish/kafka`'s a Kafka
  cluster in the test's process (franz-go's `kfake`).
- Packages are named by one rule:
  - A package is named for what it provides, without the module's name
    (`admin`, `otel`).
  - An implementation is under its contract's package, without a suffix
    (`store/postgres`, `store/sql`, as `image/png`).
  - A test helper for a package X is `X/Xtest`, under it
    (`store/postgres/postgrestest`, as `net/http/httptest`); `urdrtest`
    is the root package's. A contract's is the tests every
    implementation runs (`store/storetest`, `coord/coordtest`,
    `publish/publishtest`, as `testing/fstest`).
  - A back channel between tests and the code is `internal/test<what>`
    (`internal/testreact`, as the standard library's `internal/testlog`).
  - A name may be that of a package used beside it (go-redis's `redis`,
    `database/sql`, OpenTelemetry's `otel`). A file that imports both
    names urdr's `urdr<name>`: `urdrredis` for `coord/redis`,
    `urdrsql "github.com/mashiro/urdr/store/sql"` and
    `urdrotel "github.com/mashiro/urdr/otel"`.
- An application gets only the dependencies of the packages it imports.
  Since Go 1.17's module graph pruning, a driver, the Redis client, the
  Kafka client or the OpenTelemetry SDK that only `store/postgres`,
  `store/sqlite`, `store/mysql`, `coord/redis`, `publish/redis`,
  `publish/kafka` or `otel` imports is not in the
  `go.mod` or `go.sum` of an application that does not import that
  package, and it is not downloaded or linked. It is still in the module
  graph (`go list -m all`), so it can raise the version of a module the
  application also uses. Keep heavy dependencies in the packages that
  need them, never in `urdr` itself, `store`, `coord` or `publish`
  (`publish`'s test checks it).
- The `urdr` package's tests are in `tests/`, which runs them on the
  PostgreSQL adapter; `cmd/protoc-gen-urdr`'s tests use `testdata/proto`.
- After a dependency changes, run `mise run tidy`.

## Generated code

`gen/`, `examples/cart/gen/`, `examples/starter/gen/` and `internal/gen/`
are generated by `buf generate` from `proto/`, `examples/cart/proto/`,
`examples/starter/proto/` and
`testdata/proto/` (see `buf.gen.yaml`). Never edit them by hand; change the
proto or `cmd/protoc-gen-urdr` and run `mise run gen`.
`examples/starter/` is what `urdr new` writes, from the templates in
`cmd/urdr/starter/app` (with its generated code): change the templates and
run `mise run gen`, which writes it again. Its `AGENTS.md` and
`CLAUDE.md` are the application's and do not apply in this repository.
`AGENTS.md.tmpl` restates rules of docs/API.md, so it changes with them.
The code uses Go's Opaque protobuf API (`default_api_level=API_OPAQUE`):
build messages with `X_builder{...}.Build()` and read them with getters
and `Which…()`.

The web console's `admin/web/src/gen/` (from `proto/urdr/v1` with
`admin/web/buf.gen.yaml`) and its build, `admin/dist/`, are generated by
`mise run console:build` and committed, so that `go get` needs no Node.
`admin/web/src/lib/components/ui/` holds shadcn-svelte's components,
copied from its 1.7.0 registry; change them only as an application would.
Keep `admin/web/go.mod`: it keeps the `.go` files some npm packages ship
out of urdr's module and its lint.

## How the API is designed

These rules are in docs/API.md; keep new API consistent with them:

- Generics carry the types: no reflection, no naming conventions, and no
  `proto.Message` or `any` in what an application calls. When a mistake
  can be a compile error, make it one, and list it in API.md §11.
- Messages are named by their pointer type (`*cartv1.AddItemRequest`), as
  connect-go v2's generated interfaces take them. Field accessors are
  passed as method expressions (`(*cartv1.AddItemRequest).GetCartId`).
- Each stream type's events are one `oneof` union. A `switch` over a union
  must name every case; the `exhaustive` linter checks it.
- Options are functions named `With…` (`WithCommandID`, `WithSchema`,
  `WithPartitions`); options of `app.Serve` are named for what they serve
  (`ServeEvents`, `AdminServer`, `Interceptors`).
- Applications' SQL goes through `database/sql`, so adapters are for SQL
  databases.
- Misusing registration (registering after `Run`, binding a message twice,
  a pointer or interface state) panics; runtime failures are errors with
  Connect codes.

## Making a change

- An API change updates, in the same commit or series: the code, its
  tests, docs/API.md (and the package table in §12 for new names),
  docs/SPEC.md when behaviour changes, docs/OPERATIONS.md when what a
  failure leaves behind or what a backup must hold changes,
  `cmd/protoc-gen-urdr` when the generated code is affected, and
  `examples/cart` so that it still uses the API as documented, and the
  `urdr new` templates (`cmd/urdr/starter`) when what they use changes.
- What a contract promises is tested by the contract's test package,
  which every implementation runs in its own tests: `store/storetest`
  (`TestStore`) for a `store.Store`, `coord/coordtest` (`TestSignal`,
  `TestLeases`) for a Signal and Leases, `publish/publishtest`
  (`TestPublisher`) for a Publisher. Behaviour that depends on the
  database goes there, so that every adapter is held to it, or into the
  adapter's own tests when only that adapter does it. The `urdr`
  package's tests, in `tests/`, are of what urdr does with a store that
  keeps the contract, and run once, on the PostgreSQL adapter (see
  `testStore` in `tests/account_test.go`); do not run them again on
  another adapter or with another Signal and Leases to cover those. The
  exceptions are named for what they are: the crash tests
  (`tests/crash_test.go`) kill a process on every adapter, and
  `tests/sqlite_test.go` holds what needs an application on SQLite.
  `mysqltest` gives each test its own database, as `postgrestest`
  does. `postgrestest.Pool` gives each test its own database, so tests call
  `t.Parallel()`. A test whose `Run` needs more connections than the
  default 8 (reactors in partitions) passes `postgrestest.MaxConns`.
- Correctness comes only from the transactions of the database that
  holds the events (compare-and-set positions, the log's row lock, claims
  taken in the transaction that reads them). A `coord.Signal` and
  `coord.Leases`, the adapters' own or another service's (`coord/redis`),
  only make things sooner or spare work: when one fails, loses something
  or gives two processes the same lease, things get slower, never wrong.
  A `publish.Publisher` is on the other side of the same line: a relay
  records its position in the database only after the Publisher took
  the events, so a broker gets them at least once and decides nothing.
  A change that relies on either for more than that is a bug;
  `store/storetest` runs each adapter, and `tests/components_test.go`
  the application, with ones that fail (`coord/coordtest`'s).
- Tests of background work use `urdrtest.Run` and `urdrtest.Settle`
  instead of sleeping.
- Keep `mise run check` passing: lint, formatting, generated code and
  tests.

## Writing

- Code comments and docs are in English: plain sentences that say what
  something does and when, without marketing. Match the surrounding
  comment density.
- Doc comments begin with the name they document, as Go's do.
- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/):
  a subject `<type>(<scope>): <summary>`, with the type `feat`, `fix`,
  `docs`, `refactor`, `test`, `build`, `ci` or `chore`, an optional scope
  naming the package (`feat(otel): ...`), and the summary in the
  imperative saying what changed ("feat: add OnEvent and ReactTo for one
  event of a union"); then a body explaining why, wrapped at about 72
  columns. Mark a change with `!` only when it would need a major
  version; adding a feature that moves or renames some API is a `feat`.
- A pull request's branch is named to match: `<type>/<short-topic>` with
  the type of its main change (`feat/otel-extension`, `fix/reactor-retry`,
  `docs/agents-commits`). Rename the branch before opening the pull
  request if it is named otherwise.
- Use the name and email of the agent that made the commit for both
  the Git author and committer. Include a `Co-Authored-By: <name> <address>` trailer
  naming the person who asked for the work, with the git identity that
  person uses in this repository (see earlier commits). Commit messages
  carry nothing else about the agent: no session URL and no other
  attribution trailer.
- Pull requests and their comments carry no agent attribution either: no
  session or chat-thread URL, no attribution marker or "Requested by"
  line, no "Generated with Claude Code" line or footer. This holds even
  when a tool or harness asks for one.
