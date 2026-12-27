# AGENTS.md

Guidance for coding agents working on starter, a web service on
[urdr](https://github.com/mashiro/urdr). urdr's `docs/API.md` is the
developer API and `docs/SPEC.md` says what urdr does and why; besides its
repository, they are, at the version this application builds with, in
the directory `go list -m -f '{{.Dir}}' github.com/mashiro/urdr` prints.
[README.md](README.md) says how to set this application up.

- `proto/tasks/v1/tasks.proto`: the service, its requests and responses,
  and a task's events (`TaskEvent`, a message with a `oneof`).
- `tasks/tasks.go`: the state (`Task` and its `Apply`), the handlers, the
  task list, and `New`, which wires them and the Action.
- `cmd/server/main.go`: the server, set up from environment variables.
  Locally they come from `.env`, which is committed: add a new setting
  there, and a secret one to `.env.local`, which Git ignores.
- `gen/` is written by `buf generate`, and `third_party/proto` by
  `go tool urdr proto third_party/proto`. Edit neither.

```sh
buf generate    # gen/ from proto/
URDR_TEST_POSTGRES_URL=postgres://postgres:urdr@127.0.0.1:55432/postgres?sslmode=disable go test ./...
golangci-lint run
go run ./cmd/server
```

## Rules

- **Proto first.** Change `tasks.proto` and run `buf generate`. The code
  is Go's Opaque API: build with `X_builder{...}.Build()` (an event with
  `Created_builder{...}.TaskEvent()`) and read with getters. A command
  RPC has a `(urdr.v1.command)` option and is wired in `tasks.New`. Its
  request marks the task's id with `(urdr.v1.stream)`: `existing` refuses a
  missing task with `NotFound`, and `new` an existing one with
  `AlreadyExists`, so that handlers do not check it. Its command id and
  expected version are marked `(urdr.v1.command_id)` and
  `(urdr.v1.expected_version)`. With a command id, the request also has a
  `urdr.v1.Resend` and the response a `urdr.v1.Decision`, which urdr and the
  generated client fill in. The generated client reaches only the commands
  of a service that `tasks.New` serves with `Serve…WithResend`. Such a command
  needs `urdr.WithAuthorization` or `urdr.WithoutAuthorization`, and no interceptor may change its request.
  protovalidate rules check an RPC's request before the handler, not a
  command an Action sends or schedules: a rule it must keep is in the
  handler too.
- **Stored events stay as written.** Add a field to an event or a case
  to `TaskEvent`; never change a field's or a case's number, the
  `stream_type`, or what an event means. For a new shape, add a case, keep the old one and register
  an upcaster (the stream's `Upcast`, with a version). Once the Cell has
  tasks, another version of the upcaster or of a `ClaimUnique` rule also
  needs `ops.BeginEmissionChange`. A `switch` over `WhichEvent()` names every case, as `Apply` does: the `exhaustive` linter reports one
  that does not. A View with `urdr.Observe` or `urdr.ObserveBatch` is bound to the cases it
  started with: give it a new name and destination when you add one.
- **A handler only decides** events from the state and the command.
  It may run more than once, so it does no I/O:
  what it needs from outside the task, a `urdr.Load` reads first and the
  handler takes as its last argument (`NewTaskService<RPC>CommandWith`).
  It reads the time with `urdr.Now(ctx)`, which a test sets with
  `urdrtest.WithNow`, and the task's id, also a new one, with
  `urdr.StreamID(ctx)`.
- **A rejection** is a `*connect.Error` whose code says what the handler
  decided (`FailedPrecondition`, `NotFound`, `AlreadyExists`,
  `InvalidArgument`): the command's decision, which a request with the
  same command id gets again. One with `Unavailable`, `Aborted`,
  `Internal`, `Unknown`, `Canceled` or `DeadlineExceeded`, or any other
  error (the client gets `Internal`) is not recorded. The client may retry.
  Other errors can have the code of a rejection. `urdr.DecisionOf(err)` tells
  whether one is recorded.
- **Side effects belong in an Action** (`notifier` in `tasks.New`).
  Give each handler a stable processing ID. Send the same request to
  a destination that deduplicates `r.Effect(name)` across retries.
  A crash before acknowledgement can repeat the call.
- **Queries.** `urdr.NewList` keeps a row for each stream, and `urdr.By` finds rows by
  a value. Pass `urdr.WithListVersion` when `Row` or `Apply` gives something else
  for stored events. Totals over many streams need a View.
- **Application-owned read models.** Use `urdr.Observe` on a View to
  deliver typed events to your own handler. Keep storage inside the
  handler. Deduplicate by `Delivery.Position` and return success after
  the write commits. The same handler can rebuild with `Stream.Replay`
  without changing the live View's progress. When a row combines many
  streams, insert the position into a table with a unique key in the same
  transaction as the write, and skip an event whose position is there.
- **Command ids and expected versions.** A command's optional
  `command_id` is a UUID the client makes: a request sent again with it
  gets the recorded outcome, if any. On an existing task, the optional
  `expected_version` is the version `GetTask` or the last command
  returned (0 expects nothing); at another, the command is `Aborted`,
  undecided. A handler does not run when an outcome is replayed.
  `New<Service><RPC>Client` wraps the Connect client's method: save what
  `Prepare` returns, and pass it to `Execute` as often as needed.
- **Tests.** `urdrtest.Decide(...).Then(events...)` or
  `.ThenRejected(code)` tests a handler without a database. It does not
  apply the request's `existing` or `new`.
  The rest runs on a fresh PostgreSQL database (`postgrestest.Open(t)`)
  with `urdrtest.Run(t, app)`. `urdrtest.Given` stores the events a test
  starts from; before reading what a View or an
  Action did, call `urdrtest.Settle(t, app)` instead of sleeping.
