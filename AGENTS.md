# AGENTS.md

How to work on this repository. [README.md](README.md) introduces urdr,
[docs/SPEC.md](docs/SPEC.md) says what it does and why,
[docs/API.md](docs/API.md) is the developer API and
[docs/OPERATIONS.md](docs/OPERATIONS.md) covers failures, backup and
restore. Keep the code and those documents in agreement.

## Ground rules

- Work on a branch and commit there. Do not push, open pull requests,
  change remotes, or create tags, releases or release automation unless
  the owner asks.
- urdr has no users and no release. Change the public API, the `urdr.Cell`
  contract or the generated code when the result is better, and update
  every caller in the same change. Add no compatibility shims or
  deprecations.
- When a purer event-sourcing mechanism competes with one that is easier
  to use, pick the easier one. Do not build anything SPEC.md lists as not
  in scope unless asked.

## Setup

`mise install` installs the tools in `mise.toml`. Tests need Docker.
Building, linting or testing the whole repository also needs cgo and the
[FoundationDB client](docs/FOUNDATIONDB.md). The tasks are scripts in
`mise-tasks/`; `mise tasks` lists them.

## Checking a change

- `mise run check` runs the linters, the generated-code and console checks
  and `mise run test`. Run it before calling a change done.
- `mise run test [packages]` starts disposable PostgreSQL and Redis
  containers. To pass other `go test` flags, use
  `scripts/with-test-db postgres redis -- go test <flags> <packages>`.
- `mise run test:cells [memory|foundationdb]` runs `tests/` on those Cells
  in containers, and the native FoundationDB tests. Run it after changing
  a Cell, delivery or anything under `internal/fdbcell`. `check` does not
  include it. CI runs it, `mise run test:fleet` and
  `scripts/check-database-deps` as well.
- To run FoundationDB tests without that container, see
  [Run tests against a local cluster](proofs/foundationdb/README.md#run-tests-against-a-local-cluster).

Where tests go:

- Behavior every Cell or publisher shares goes in `celltest` or
  `publish/publishtest`. Application-level cases go in `tests/`, which
  runs unchanged on PostgreSQL, memory and FoundationDB.
- Wait for background work with `urdrtest.Run` and `urdrtest.Settle`, not
  with sleeps.
- Test delivery and replay with a handler that has no access to urdr's
  database or transaction. Cover restart and redelivery when changing
  acknowledgement or retries.

## Generated code

Never edit generated files. Change the source and run the task:

| Files | Source | Task |
| --- | --- | --- |
| `gen/`, `internal/gen/`, `examples/*/gen/` | `.proto` files | `mise run gen` |
| `examples/starter/` | `cmd/urdr/starter/app` | `mise run gen` |
| `admin/web/src/gen/`, `admin/dist/` | `proto/urdr/v1`, `admin/web` | `mise run console:build` |

- Define commands, events and queries in `.proto`. Do not generate proto
  from Go types.
- Do not depend on the Buf Schema Registry to generate code. When the
  `buf.build/gen/go/bufbuild/protovalidate` version in `go.mod` changes,
  copy `validate.proto` and its `LICENSE` into `proto/buf/validate` from
  the matching commit of github.com/bufbuild/protovalidate.
- Use the Opaque API: `X_builder{...}.Build()`, getters and `Which…()`.

## Dependencies

- Keep one Go module. `admin/web/go.mod` only keeps `node_modules` out of
  it.
- Keep `pgx`, `go-redis`, `franz-go`, the OpenTelemetry SDK and the
  FoundationDB binding out of `urdr`, `store`, `publish` and `run`.
- No package, command or example imports both PostgreSQL and FoundationDB,
  except tests and `tools/fleet/fdbload`. `cmd/urdr` is meant to ship as a
  prebuilt binary, so it imports neither and builds without cgo.
- urdr must not need the connection, driver or schema of an application's
  own database.
- Run `mise run tidy` after a dependency changes.

## API conventions

- Applications pass typed functions and messages, never `reflect` values
  or a bare `proto.Message` or `any`.
- Name messages by pointer type (`*cartv1.AddItemRequest`) and fields by
  method expression (`(*cartv1.AddItemRequest).GetCartId`).
- Name options `With…`. The exceptions in `urdr` are `app.Serve` options,
  named for what they serve, and the run options `Only` and `Except`.
- Panic when registration is misused. Return runtime failures as errors
  with Connect codes.
- An API change also updates `docs/`, `cmd/protoc-gen-urdr`,
  `examples/cart` and `cmd/urdr/starter` where they are affected.

## Performance measurements

- Use `mise run load` for local smoke tests and the
  [EC2 Fleet CLI](tools/fleet/README.md) for distributed measurements.
  Follow its guide for permissions, cost, telemetry and cleanup.
- To compare versions, use the saved results of the previous version and
  run only the new one, once. Take repeated samples as separate time
  windows of that run.
- Keep the original `otelop.duckdb` with the results and open it read-only.
- Report throughput, latency and recovery only for tested configurations.

## Writing and commits

- Write code comments, docs, commits and pull requests in plain English.
  Doc comments begin with the documented identifier.
- Describe urdr on its own terms. Do not mention other frameworks.
- Separate what urdr guarantees today from goals. Never promise an atomic
  commit across independent systems.
- Use Conventional Commits (`<type>(<scope>): <summary>`).
- Commit as the agent doing the work, as both author and committer.
- Add a `Co-Authored-By` trailer for the person who requested the work only
  if you can verify their Git name and email.
- Keep agent attribution out of commit messages, pull requests and
  comments, including session links and generated footers.
