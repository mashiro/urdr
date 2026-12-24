# Working on urdr

## Starting, resuming and handing off work

- At the start of a task, after a context summary, and whenever the
  assignment changes, reread this file from the checkout and the relevant
  design section. For protocol work, read [the verification order](docs/design/EVIDENCE.md#5-order-of-verification-during-implementation)
  before writing code. Apply the same instructions to delegated work.
- Keep a short per-task record under `$(git rev-parse --git-path urdr-progress)`.
  Record the scope, current revision, evidence for each completed step,
  and the next unfinished step. Update it at each transition and before
  handing off. Include the evidence and remaining work in the handoff
  so they survive removal of the worktree.
- On resumption, compare that record with the current diff and commit
  history. Continue from the first unverified step. Reuse relevant
  results for unchanged behavior. If a step was done out of order,
  record the gap and verify it before continuing.
- For a protocol, record the normal Quint result and each fault with the
  invariant it violated before starting Go work. Then record the failing
  Go assertion and the same test passing after the fix. A build failure
  does not demonstrate the counterexample.
- Use existing test tasks and fixtures with focused filters. Reuse the
  same commands across worktrees. Avoid one-off test runners for cases
  the repository already supports. Leave full suites to final integration.

urdr is a Go framework for building CQRS applications for large-scale
commerce. A shop should be able to start on one node and grow within one
FoundationDB cluster without rewriting its business logic. Independent
shops own their storage and workers.

Application developers define commands, events and queries in `.proto`
and write typed Go handlers. urdr handles concurrency, event storage,
retries and durable delivery. Prefer the design that makes CQRS easier to
use, even when it departs from strict event sourcing. When the right
choice depends on the use case, leave it to the application.

Read [README.md](README.md) first. [SPEC.md](docs/SPEC.md) defines the
requirements and scope, [API.md](docs/API.md) describes the developer API,
and [OPERATIONS.md](docs/OPERATIONS.md) covers failures and recovery.
Keep the code and these documents in agreement.

## Design decisions

- **Design for FoundationDB.** Each App uses one `urdr.Cell` for its event
  log, command outcomes and worker progress. A Cell can use one FoundationDB
  domain in one cluster or one PostgreSQL database. Keep the same handlers
  and correctness guarantees on both. Keep database-specific optimizations
  in the adapters.
- **Keep application processes stateless.** Workers share a sharded log
  with a position per shard. When changing storage or delivery, explain
  what happens when one stream gets hot, storage fails or capacity grows.
  Identify shared bottlenecks. Aim for high throughput and low latency
  while preserving atomic commits and recovery after a crash.
- **Keep consistency rules simple.** Check stream versions and commit the
  decision atomically. Use `NewCommand2` for a command on two streams and
  `Unique` for cross-stream claims. Stay within the
  [scope of the specification](docs/SPEC.md#not-in-scope) unless asked.
- **Applications own their read models.** A handler may use the same
  database, a different one or none. The application owns the driver,
  connections and schema. A crash after an external write but before
  acknowledgement can cause redelivery. Keep deduplication in the handler.

## Who builds what

- **The urdr project builds the CLI.** Plan for users to download a
  prebuilt `urdr` binary. They should be able to run `urdr new` without
  compiling the CLI or choosing a database driver. Keep `cmd/urdr` free of
  both database adapters and buildable with `CGO_ENABLED=0`.
- **Application developers build their application.** They select a
  direct adapter by import. A PostgreSQL application builds without cgo
  or the FoundationDB client. Only the direct FoundationDB adapter needs
  cgo and the [native client](docs/FOUNDATIONDB.md). An HTTP client can
  use either backend without linking its driver.
- **Framework contributors build and test all adapters.** Repository-wide
  builds, lint and tests require cgo and the FoundationDB client and
  headers. Docker runs disposable test services. Run `mise install` for
  the tools in `mise.toml` and `mise tasks` to list the scripts in
  `mise-tasks/`.

## Ground rules

- Work on a branch and commit there. Do not push, open pull requests,
  change remotes, or create tags, releases or release automation unless
  the owner asks.
- urdr has no users and no release. Change the public API, the `urdr.Cell`
  contract or the generated code when the result is better, and update
  every caller in the same change. Add no compatibility shims or
  deprecations.

## Checking a change

- During implementation, review and intermediate merges, run only the
  tests and model cases relevant to the change. Give each worker the
  same scope. Reproduce failures with the smallest relevant test.
- Reserve full checks for the final integrated revision. The integrator
  runs `mise run check` once there. It includes lint, generated-code and
  console checks, the default Go tests and the Quint models. If a check
  fails, focus on that failure and rerun the affected check after the fix.
- When changing GitHub Actions workflows, run `arbitre` from the repository
  root to lint the workflows and their lockfile.
- `mise run test [packages]` starts disposable PostgreSQL and Redis
  containers. To pass other `go test` flags, use
  `scripts/with-test-db postgres redis -- go test <flags> <packages>`.
- `mise run test:cells [postgres|memory|foundationdb]` runs `tests/` in containers
  on one Cell or all three, including native tests for FoundationDB.
  For changes to a Cell, delivery or `store/foundationdb`, the integrator
  runs the matrix on the final revision. `check` does not include it. CI also runs
  `mise run test:fleet` and `scripts/check-database-deps`.
- To run FoundationDB tests without that container, see
  [Run tests against a local cluster](docs/FOUNDATIONDB.md#run-tests-against-a-local-cluster).

Where tests go:

- Behavior every Cell or publisher shares goes in `celltest` or
  `publish/publishtest`. Application-level cases go in `tests/`, which
  runs unchanged on PostgreSQL, memory and FoundationDB.
- Start protocol changes with [Quint](proofs/README.md), following
  [the verification order](docs/design/EVIDENCE.md#5-order-of-verification-during-implementation).
  Before writing Go tests or implementation, define the transitions and
  invariants, check the normal model and remove each safeguard in turn.
  Confirm that each fault produces the intended counterexample. Then
  reproduce it with a failing Go test, implement the fix and refactor.
  Keep the model, fault cases and Go changes together. Quint is the only
  model source.
- Do not add a check that neither `mise run check` nor CI runs.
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
  FoundationDB binding out of `urdr`, `store` and `publish`.
- No package, command or example imports both PostgreSQL and FoundationDB,
  except tests and `tools/fleet/fdbload`.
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
