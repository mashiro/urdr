# starter

A web service on [urdr](https://github.com/mashiro/urdr), started by
`urdr new`: tasks, each belonging to the user who created it, that the
user renames and completes.

- `proto/tasks/v1/tasks.proto`: the service, its commands and queries, and
  the task's events.
- `tasks/`: the state, command decisions, the `ListTasks` query, and the
  bearer-token check.
- `cmd/server/`: the server, set up from environment variables.

For an independently deployed storage service, see the
[cluster example](https://github.com/mashiro/urdr/blob/main/docs/CLUSTER_SERVER.md).
Single-stream command bindings also accept streams registered on an
`urdr.Connect` application. This starter uses embedded PostgreSQL and
a recorded reaction. For an application that selects PostgreSQL or
FoundationDB at startup, see the [backend example](https://github.com/mashiro/urdr/blob/main/docs/API.md#choosing-a-database-at-startup).
This starter runs on PostgreSQL only: its recorded reaction (`ReactTo`)
and `AdminServer` are among the features a FoundationDB App lacks. On
FoundationDB, register the task stream and commands on the returned App
and use an observer for notifications.
On a connected App, keep using Execute unless the decision is pure and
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
USERS=alice:dev-token go run ./cmd/server
```

It serves on `:8080` against PostgreSQL at `DATABASE_URL`
(`postgres://postgres:urdr@127.0.0.1:55432/postgres?sslmode=disable` by default).
Each request names its user's token:

```sh
curl -H 'Authorization: Bearer dev-token' -H 'Content-Type: application/json' \
  -d '{"title": "Write the docs"}' http://localhost:8080/tasks.v1.TaskService/CreateTask
curl -H 'Authorization: Bearer dev-token' -H 'Content-Type: application/json' \
  -d '{}' http://localhost:8080/tasks.v1.TaskService/ListTasks
```

`/readyz` answers a load balancer's readiness probe, and the admin console
is at http://127.0.0.1:9090/. A web front end on another origin is let in
with `CORS_ORIGINS=http://localhost:5173`.

The example reads up to 100 task IDs individually and filters by owner.
It folds history on demand for `ListTasks`. For larger workloads, maintain an
application index with `urdr.ObserveBatch` and filter by owner in the query.

## Scaling storage

This starter uses one event database. Multiple servers can share it.
For independent event databases, see the [storage cluster API](https://github.com/mashiro/urdr/blob/main/docs/API.md#storage-clusters).
Keep the generated single-stream commands and state query. Supply stable
task IDs on retryable creates. Replace the list scan with a shared index
maintained by an observer and use an observer for completion notices.
