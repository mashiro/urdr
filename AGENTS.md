# Working on urdr

## Starting and resuming work

- At task start, after a context summary or on reassignment, reread this
  file and check the relevant design section. When delegating, give each
  worker a distinct scope and point to this revision of the instructions
  if their checkout is older.
- Resume from the current diff and the last verified step. Reuse results
  for unchanged behavior across worktrees. Record gaps honestly and check
  only what is missing or affected.
- Keep one short task note under `$(git rev-parse --git-path urdr-progress)`.
  Existing command output counts as evidence. Before pausing or handing
  off, summarize the revision, results and next step once. Include that
  summary in the handoff so it survives worktree removal. No separate
  reports, transcripts or approval between steps are required.

## Coordinating workers

The integrator owns turnaround time. Compare elapsed time with similar
tasks at handoffs and when work runs long. Use existing logs and progress
to distinguish implementation, builds, tests, retries and waiting. Account
for overlap. Avoid adding reporting work for the worker.

Address the cause during the task. For example, unblock a dependency,
reduce competing builds or move repeated setup into an existing task.
Share the change with affected workers and check the next comparable run.
Keep the verification order and final checks intact.

## Project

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

## Only what is needed

**A feature nobody needs is a bug, and the fix is to delete it.** Behaving as
specified does not make it correct. Passing tests, proofs and the work already
spent are not reasons to add, approve or keep it. If you find one outside your
task, report it.

- Before designing anything, write one line: who is stuck, and when, without
  it. Compare it with adding nothing. If you cannot write the line, or the
  difference is small, do not build it. Losing or corrupting stored data is
  never small.
- Add a feature or widen a specification only when several reviewers have
  each looked at it and all agree. They judge whether it is pleasant to use,
  what complexity it adds, whether it does more than the need, and whether
  something that already exists would do. One objection is enough to leave it
  out. Get the agreement before implementing, and record it in the pull
  request.
- When something breaks, first ask whether removing a feature fixes it, before
  adding a rule, setting or stored state.
- Do not set goals the owner did not ask for, such as no failed request during
  a rolling update. An application's rolling update needs ordinary backward
  compatibility and a retry, no more.
- What was decided stays decided, and a changed rule applies only to later
  decisions. How an application changes its own rules is not urdr's concern.
- Erasing personal data is rare, urgent work and may stop the application. Do
  not make normal operation carry guarantees for it.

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
- **The Cell keeps lists, applications own other read models.** A `List`
  has one row for each stream, stored with the events. Another version of it
  must never make a command wait or fail. Totals and search belong to a View,
  whose handler may use the same database, a different one or none. The
  application owns the driver, connections and schema. A crash after an
  external write but before acknowledgement can cause redelivery. Keep
  deduplication in the handler.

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

### Implementation, review and intermediate merges

- For protocol changes, follow [the verification order](docs/design/EVIDENCE.md#5-order-of-verification-during-implementation).
  **Quint comes first.** Define transitions and invariants, then run
  `mise run test:proofs protocol/ModelName` for the affected model.
  Verify the normal case and the intended invariant violation for each
  fault before writing Go tests or implementation. Keep the output.
  Quint is the only model source.
- For behavior changes, demonstrate a failing Go assertion, fix it, run
  the same case and refactor. A build failure does not count. Keep the
  model, faults and Go changes together. For documentation alone, check
  the diff and any changed references.
- Use existing fixtures and commands with the smallest useful filter,
  such as `go test -run '^TestName$' ./package`. Start with memory for
  shared logic. Exercise a specific database or HTTP when the change
  depends on it. Extend shared tests so final integration covers the
  matrix. Avoid custom runners, repeated load tests and broad mutation
  sweeps unless the task requires them.
- Reviewers first check that the change [is needed](#only-what-is-needed). Then
  they and integrators focus on new risks and interactions. Do not repeat a
  worker's checks simply because a commit was merged. Continue independent
  work while a check runs.
- When changing GitHub Actions workflows, run `arbitre` from the repository
  root to lint the workflows and their lockfile.
- Use `mise run test:cells memory --run '^TestName$'` for application
  tests. Substitute `postgres` or `foundationdb` as needed. For a Cell
  contract, use e.g. `mise run test:cells memory --run '^TestMemoryCell$/^direct$/^short$' .`.
  Always include `--run` during development. The task handles services,
  shared caches and cleanup.
- To run FoundationDB tests without that container, see
  [Run tests against a local cluster](docs/FOUNDATIONDB.md#run-tests-against-a-local-cluster).

### Final integration only

The integrator runs `mise run check` once on the final revision. It
includes lint, generated-code and console checks, the default Go tests
and all Quint models. For Cell, delivery or `store/foundationdb` changes,
also run `mise run test:cells` for all three Cells. CI also runs
`mise run test:fleet` and `scripts/check-database-deps`. After a failure,
rerun the affected check and finish any checks that did not run.

### Where tests go

- Behavior every Cell or publisher shares goes in `celltest` or
  `publish/publishtest`. Application-level cases go in `tests/`, which
  runs unchanged on PostgreSQL, memory and FoundationDB.
- Map [Quint models](proofs/README.md) to the code and tests they cover.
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

- Before changing the public API, write the application code that will use it.
  Do this before the Quint model, which checks the protocol and not whether the
  API is easy to use.
- Keep protocol state and recovery out of the API for handlers. Operations
  that do not need the application's code go in the admin console and the
  `urdr` command.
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
