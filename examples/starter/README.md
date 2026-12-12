# starter

A web service on [urdr](https://github.com/mashiro/urdr), started by
`urdr new`: tasks, each belonging to the user who created it, that the
user renames and completes.

- `proto/tasks/v1/tasks.proto`: the service, its commands and queries, and
  the task's events.
- `tasks/`: a task's state and the commands' decisions, the inline
  `StreamView` that lists the tasks, the `ListTasks` query, and the
  bearer-token check.
- `cmd/server/`: the server, set up from environment variables.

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
proto shows every `Apply`, view and reaction that has to handle it.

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

`GetTasks` reads up to 100 requested task IDs with `StreamView.GetMany`, then
filters them by the authenticated owner. Missing and other owners' tasks are
both omitted; the response is keyed by task ID. This avoids one database read
per task without changing the authorization boundary.
