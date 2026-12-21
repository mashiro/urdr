// Command server serves CreateTask and GetTask of the starter's
// TaskService on the database URDR_BACKEND names:
//
//   - postgres (the default): PostgreSQL at DATABASE_URL, a pgx connection
//     string; empty uses pgx's defaults and the PG* environment variables.
//     Its pool_max_conns sizes the pool for the requests and the background
//     work.
//   - foundationdb: the domain FDB_DOMAIN ("tasks" by default) of the
//     FoundationDB cluster FDB_CLUSTER_FILE names (the client's default when
//     empty). It needs a binary built with -tags=fdb and the native client;
//     other builds report that at startup. There a CreateTask with a
//     command_id names its task_id; without a command_id the server
//     generates one, as on PostgreSQL.
//
// It listens at ADDR (":8080" by default) and lets in the users of USERS
// ("alice:token,bob:token").
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/backend"
	tasksv1 "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/gen/tasks/v1/tasksv1connect"
	"github.com/mashiro/urdr/examples/starter/tasks"
	"github.com/mashiro/urdr/store/foundationdb"
	"github.com/mashiro/urdr/store/postgres"
)

// retention is how long either database keeps a command's outcome, for a
// request sent again with its command id.
const retention = 7 * 24 * time.Hour

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

// chooseBackend returns the configuration of the database name selects.
func chooseBackend(name string) (backend.Opener, error) {
	switch name {
	case "postgres":
		return backend.Postgres{
			StreamTypes: []string{"task"},
			ConnString:  os.Getenv("DATABASE_URL"),
			Options:     []postgres.Option{postgres.WithOutcomeRetention(retention)},
		}, nil
	case "foundationdb":
		domain := cmp.Or(os.Getenv("FDB_DOMAIN"), "tasks")
		return backend.FoundationDB{
			ClusterFile: os.Getenv("FDB_CLUSTER_FILE"),
			Domain:      domain, Source: domain, Shards: 2,
			StreamTypes: []string{"task"},
			Options:     []foundationdb.Option{foundationdb.WithOutcomeRetention(retention)},
		}, nil
	}
	return nil, fmt.Errorf("URDR_BACKEND %q: want postgres or foundationdb", name)
}

func run(ctx context.Context) (err error) {
	users, err := parseUsers(os.Getenv("USERS"))
	if err != nil {
		return err
	}
	opener, err := chooseBackend(cmp.Or(os.Getenv("URDR_BACKEND"), "postgres"))
	if err != nil {
		return err
	}
	app, err := opener.Open(ctx)
	if err != nil {
		return err
	}
	// Close stops the App and releases what Open opened, after Serve.
	defer func() { err = errors.Join(err, app.Close()) }()

	// The code below uses only features FoundationDB has too: no reactions,
	// timers, Unique or AdminServer (docs/API.md lists what it lacks).
	stream := urdr.NewStream[tasks.Task, *tasksv1.TaskEvent](app, "task")
	service := taskService{
		create: tasksv1.RespondTaskServiceCreateTask(tasksv1.NewTaskServiceCreateTaskCommand(stream, tasks.Task.Create)),
		get:    tasksv1.NewTaskServiceGetTaskQuery(stream, tasks.Task.Get),
	}
	// An observer gets each event at least once; one that writes elsewhere
	// deduplicates by d.Position.
	urdr.Observe(urdr.NewReactor(app, "log"), stream, func(ctx context.Context, d urdr.Delivery[*tasksv1.TaskEvent]) error {
		slog.InfoContext(ctx, "task event", "task", d.ID, "version", d.Version, "position", d.Position)
		return nil
	})
	if err := app.Migrate(ctx); err != nil {
		return err
	}
	if err := app.Check(ctx); err != nil {
		return err
	}
	addr := cmp.Or(os.Getenv("ADDR"), ":8080")
	slog.InfoContext(ctx, "serving", "addr", addr)
	return app.Serve(ctx, addr,
		tasksv1connect.ServeTaskService(service),
		urdr.Middleware(tasks.Authenticate(users)))
}

// taskService serves CreateTask and GetTask. examples/starter serves the
// other RPCs, with commands that check the task's owner first.
type taskService struct {
	tasksv1connect.UnimplementedTaskServiceHandler
	create urdr.Handler[*tasksv1.CreateTaskRequest, *tasksv1.CreateTaskResponse]
	get    urdr.Handler[*tasksv1.GetTaskRequest, *tasksv1.GetTaskResponse]
}

func (s taskService) CreateTask(ctx context.Context, req *tasksv1.CreateTaskRequest) (*tasksv1.CreateTaskResponse, error) {
	return s.create(ctx, req)
}

func (s taskService) GetTask(ctx context.Context, req *tasksv1.GetTaskRequest) (*tasksv1.GetTaskResponse, error) {
	return s.get(ctx, req)
}

// parseUsers reads USERS: user:token pairs, separated by commas.
func parseUsers(s string) (map[string]string, error) {
	users := map[string]string{}
	for pair := range strings.SplitSeq(s, ",") {
		user, token, ok := strings.Cut(strings.TrimSpace(pair), ":")
		if !ok || user == "" || token == "" {
			return nil, fmt.Errorf("USERS %q: want user:token pairs separated by commas", s)
		}
		users[user] = token
	}
	return users, nil
}
