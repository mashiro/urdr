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
  inline `StreamView` (`tasks`) indexed by `ownerIndex`, and `New`, which
  wires them and the reactor. `tasks/auth.go` is the bearer-token check.
- `cmd/server/main.go`: the server, set up from environment variables.
- `gen/` is written by `buf generate`, and `third_party/proto` by
  `go tool urdr proto third_party/proto`. Edit neither.

```sh
buf generate    # gen/ from proto/
URDR_TEST_POSTGRES_URL=postgres://postgres:urdr@127.0.0.1:55432/postgres?sslmode=disable go test ./...
golangci-lint run
USERS=alice:dev-token go run ./cmd/server
```

## Rules

- **Proto first.** Change `tasks.proto` and run `buf generate`. The code
  is Go's Opaque API: build with `X_builder{...}.Build()` (an event with
  `Created_builder{...}.TaskEvent()`) and read with getters. A command
  RPC has a `(urdr.v1.command)` option and is wired in `tasks.New`.
  protovalidate rules check an RPC's request before the handler, not a
  command a reactor sends or schedules: a rule it must keep is in the
  handler too.
- **Stored events stay as written.** Add a field to an event or a case
  to `TaskEvent`; never change a field's or a case's number, or what an
  event means. For a new shape, add a case, keep the old one and register
  an upcaster (the stream's `Upcast`). A `switch` over `WhichEvent()`
  names every case, as `Apply` does: the `exhaustive` linter reports one
  that does not.
- **A handler only decides** events from the state, the command and the
  actor (`urdr.ActorFrom`). It may run more than once, so it does no I/O:
  what it needs from outside the task, a `urdr.Load` reads first and the
  handler takes as its last argument (`NewTaskService<RPC>CommandWith`).
- **A rejection** is a `*connect.Error` whose code says what the handler
  decided (`FailedPrecondition`, `NotFound`, `AlreadyExists`,
  `InvalidArgument`): the command's decision, which a request with the
  same command id gets again. One with `Unavailable`, `Aborted`,
  `Internal`, `Unknown`, `Canceled` or `DeadlineExceeded`, any other
  error (the client gets `Internal`) and what `owned` refuses are not
  recorded: the client may send the command again.
- **Side effects belong in a reactor** (`notifier` in `tasks.New`),
  which handles each event at least once: give an outside service
  `r.IdempotencyKey(name)`, and do an effect in `urdr.Step` (or
  `urdr.StepResult`, for what it returns) so that a retried reaction
  does not do it again once it is done. A reaction sends a command (kept in a
  variable in `tasks.New`) with its `Send` or `Schedule`, which give it an
  id from the event; `Send` returns a rejection as a value to handle.
- **Views and projections.** `tasks` is kept by an inline
  `urdr.NewStreamView` derived from `Task` via `projectTask` in the
  command's PostgreSQL transaction, so it is current when the command
  returns; cross-stream or background read models use `urdr.NewView`
  (`urdr.AwaitQuery` waits for a command's consistency token). When
  `projectTask` or its indexes change, pass `urdr.WithViewVersion(2)`
  (default is 1) and raise it on each later change: `app.Migrate` then
  rebuilds the view from every event.
- **Application-owned read models.** Use `urdr.Observe` on a reactor to
  deliver typed events to your own handler. Keep storage inside the
  handler. Deduplicate by `Delivery.Position` and return success after
  the write commits. The same handler can rebuild with `Stream.Replay`
  without changing the live reactor's progress.
- **Command ids and expected versions.** A command's optional
  `command_id` is a UUID the client makes: a request sent again with it
  gets the recorded outcome, if any. On an existing task, the optional
  `expected_version` is the version `GetTask` or the last command
  returned (0 expects nothing); at another, the command is `Aborted`,
  undecided. `owned`, the check that the task is the user's, runs on
  every attempt; a handler does not run when an outcome is replayed.
- **Tests.** `urdrtest.Decide(...).Then(events...)` or
  `.ThenRejected(code)` tests a handler without a database, with
  `urdrtest.WithActor("alice")`: the handlers decide by the actor. The
  rest runs on a fresh PostgreSQL database (`postgrestest.Open(t)`)
  with `urdrtest.Run(t, app)`; before reading what a reactor or a
  background view did, call `urdrtest.Settle(t, app)` instead of sleeping.
