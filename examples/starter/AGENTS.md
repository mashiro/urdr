# AGENTS.md

Guidance for coding agents working on starter, a web service on
[urdr](https://github.com/mashiro/urdr). Its commands, events and queries
are defined in `.proto`; the state, the command handlers, the projection
and the reactor are Go on urdr. urdr's documentation is in its repository:
`docs/API.md` is the developer API, and `docs/SPEC.md` says what urdr does
and why. [README.md](README.md) says how to set this application up.

- `proto/tasks/v1/tasks.proto`: the service, its requests and responses,
  and a task's events (`TaskEvent`, a `oneof`).
- `tasks/tasks.go`: the state (`Task` and its `Apply`), the handlers, the
  projection keeping the `tasks` table, and `New`, which wires them and
  the reactor. `tasks/auth.go` is the bearer-token check.
- `cmd/server/main.go`: the server, set up from environment variables.
- `gen/` is written by `buf generate`, and `third_party/proto` by
  `go tool urdr proto third_party/proto`. Edit neither.

```sh
buf generate    # gen/ from proto/
go test ./...
golangci-lint run
USERS=alice:dev-token go run ./cmd/server
```

## Rules

- **Proto first.** Change `tasks.proto` and run `buf generate`. The code
  is Go's Opaque API: build with `X_builder{...}.Build()` (an event with
  `Created_builder{...}.TaskEvent()`) and read with getters. A command
  RPC has a `(urdr.v1.command)` option and is wired in `tasks.New`.
- **Stored events stay as written**, and later code reads them. Add a
  field to an event or a case to `TaskEvent`; never change a field's or a
  case's number, or what an existing event means. For a new shape, add a
  case, keep the old one and register an upcaster (the stream's `Upcast`).
  A `switch` over `WhichEvent()` names every case, as `Apply` and
  `projectTasks` do: the `exhaustive` linter reports one that does not.
- **A handler only decides** events from the state, the command and the
  actor (`urdr.ActorFrom`). It may run more than once, so it does no I/O:
  what it needs from outside the task, a `urdr.Load` reads first and the
  handler takes as its last argument (`NewTaskService<RPC>CommandWith`).
- **Side effects belong in a reactor** (`notifier` in `tasks.New`), which
  handles each event at least once, so a reaction must tolerate a repeat:
  give an outside service `r.IdempotencyKey(name)`, and send commands with
  `Send` or `Schedule`, whose ids come from the event.
- **A rejection is a `*connect.Error`** (`FailedPrecondition`, `NotFound`,
  `AlreadyExists`): the command's decision, recorded under its command id.
  Any other error is a failure, not a decision: the client gets `Internal`
  and may send the command again. Returning no events succeeds. The
  proto's protovalidate rules check a request's shape before the handler.
- **Projections.** `tasks` is kept by an inline projection
  (`urdr.NewInline`), in the command's transaction, so it is current when
  the command returns. A background one (`urdr.NewBackground`) may lag; a
  query waits for it with `urdr.AwaitQuery`. All SQL here runs on SQLite
  and on PostgreSQL. When the schema or what `projectTasks` writes
  changes, raise `urdr.WithVersion` (0 now): `app.Migrate` then builds the
  table again from every event, and fails on a schema changed without it.
- **Command ids and expected versions.** Each command's request has an
  optional `command_id` (a UUID the client makes: a request sent again
  with it gets the first outcome). A command on an existing task has an
  optional `expected_version` (the version `GetTask` returned: at another
  one the command is `Aborted`, undecided) and takes `owned`, the check
  that the task is the user's: it runs on every attempt, while a handler
  does not run when a recorded outcome is replayed.
- **Tests.** `urdrtest.Decide(...).Then(events...)` or
  `.ThenRejected(code)` tests a handler without a database. The rest runs
  on an empty SQLite database (`sqlitetest.Store(t)`), with
  `urdrtest.Run(t, app)` for the background work; before reading what a
  reactor did, call `urdrtest.Settle(t, app)` instead of sleeping.
