# starter

This [urdr](https://github.com/mashiro/urdr) starter lets you create,
rename, complete and list tasks.

The starter has no authentication, so [add authentication](https://github.com/mashiro/urdr/blob/main/docs/API.md#adding-authentication)
before making the service public.

- `proto/tasks/v1/tasks.proto`: the service, its commands and queries, and
  the task's events.
- `tasks/`: the state, command decisions, the task queries and the completion reactor.
- `cmd/server/`: the server, set up from environment variables.
- `.env`: those variables for running locally, without secrets. Put your
  own in `.env.local`, which Git ignores and which wins.

This starter opens a PostgreSQL Cell for its commands, recorded reaction
and admin server. To switch to FoundationDB, change the opener and
[set DATABASE_URL](https://github.com/mashiro/urdr/blob/main/docs/API.md#choosing-a-database-by-import).
Both support the same handlers. To use a storage server, pass the Cell
returned by `urdr.Connect` to `urdr.New`.
Keep using Execute unless the decision is pure and
safe to discard on replay. See [ExecuteSpeculative](https://github.com/mashiro/urdr/blob/main/docs/API.md#speculative-execution).

## Setting up

Start a local PostgreSQL node (for tests and running locally):

```sh
docker run --rm -p 127.0.0.1:55432:5432 -e POSTGRES_PASSWORD=urdr -e POSTGRES_INITDB_ARGS="--locale=C" postgres:19.0
```

Then build and test:

```sh
mise install    # Go, buf and golangci-lint, as mise.toml pins them
go get tool     # urdr and the code generators
buf generate    # gen/ from proto/
go mod tidy
URDR_TEST_POSTGRES_URL=postgres://postgres:urdr@127.0.0.1:55432/postgres?sslmode=disable go test ./...
golangci-lint run
```

`.golangci.yml` turns on the `exhaustive` linter: a `switch` over a
stream's events must name each of them, so that an event added to the
proto shows every `Apply` and reaction that has to handle it.

`third_party/proto` holds the protos that `proto/` imports (urdr's options
and protovalidate's rules). Commit it, and write it again with
`go tool urdr proto third_party/proto` after upgrading urdr.

## Running

```sh
go run ./cmd/server
```

It reads its settings from `.env.local` and `.env` in the directory it is run
from: the PostgreSQL in `DATABASE_URL` and the listener in `ADDR`. Variables
set in the environment win over the files'.

```sh
curl -H 'Content-Type: application/json' \
  -d '{"title": "Write the docs"}' http://localhost:8080/tasks.v1.TaskService/CreateTask
curl -H 'Content-Type: application/json' \
  -d '{}' http://localhost:8080/tasks.v1.TaskService/ListTasks
```

`/readyz` answers a load balancer's readiness probe, and the admin console
is at http://127.0.0.1:9090/. A web front end on another origin is let in
with `CORS_ORIGINS=http://localhost:5173`.

The example reads up to 100 task IDs individually and omits missing tasks.
It folds history on demand for `ListTasks`. For larger workloads, maintain an
application index with `urdr.ObserveBatch` and query it directly.

## Scaling storage

This starter uses one event database. Multiple servers can share it.
Keep the generated single-stream commands and state query. Supply stable
task IDs on retryable creates. Replace the list scan with a shared index
maintained by an observer and use an observer for completion notices.
