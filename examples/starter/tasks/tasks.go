// Package tasks is the application: tasks that each belong to the user who
// created it. A task's events are its stream; GetTask reads a task from
// them, and ListTasks lists a user's tasks from a table that an inline
// projection keeps in the command's transaction.
package tasks

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"

	"connectrpc.com/connect/v2"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/store"

	tasksv1 "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/gen/tasks/v1/tasksv1connect"
)

// Task is a task's state, folded from its events.
type Task struct {
	Created bool
	Title   string
	Owner   string
	Done    bool
}

// Apply folds one event into the state.
func (t Task) Apply(e *tasksv1.TaskEvent) Task {
	switch e.WhichEvent() {
	case tasksv1.TaskEvent_Created_case:
		t.Created = true
		t.Title = e.GetCreated().GetTitle()
		t.Owner = e.GetCreated().GetOwner()
	case tasksv1.TaskEvent_Renamed_case:
		t.Title = e.GetRenamed().GetTitle()
	case tasksv1.TaskEvent_Completed_case:
		t.Done = true
	}
	return t
}

// notFound answers for a task that does not exist and for another user's,
// so that nobody learns which other tasks exist.
func notFound() *connect.Error {
	return connect.NewError(connect.CodeNotFound, "no such task")
}

// mine returns notFound unless the task exists and belongs to the
// request's user.
func (t Task) mine(ctx context.Context) error {
	if !t.Created || t.Owner != urdr.ActorFrom(ctx) {
		return notFound()
	}
	return nil
}

// owned is the authorization check of the commands on a task: the task
// must be the request's user's, as the tasks table says, or it is not
// found. It runs before the stream's version is compared with the
// request's expected version and before a recorded outcome is replayed,
// so that neither tells anything about another user's task.
func owned[C interface {
	proto.Message
	GetTaskId() string
}](db *sql.DB) urdr.CommandOption[C] {
	return urdr.WithAuthorization(func(ctx context.Context, req C) *connect.Error {
		var owner string
		err := db.QueryRowContext(ctx, `SELECT owner FROM tasks WHERE task_id = $1`, req.GetTaskId()).Scan(&owner)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			return notFound()
		case err != nil:
			slog.ErrorContext(ctx, "tasks: reading a task's owner failed", "err", err)
			return connect.NewError(connect.CodeUnavailable, "the tasks cannot be read now")
		case owner != urdr.ActorFrom(ctx):
			return notFound()
		}
		return nil
	})
}

// Create creates the task, owned by the request's user. A task id the
// request names that another user's task has is refused as one that
// exists: ids are UUIDs, which nobody guesses.
func (t Task) Create(ctx context.Context, cmd *tasksv1.CreateTaskRequest) ([]*tasksv1.TaskEvent, error) {
	if t.Created {
		return nil, connect.Errorf(connect.CodeAlreadyExists, "the task exists")
	}
	return urdr.Events(tasksv1.Created_builder{Title: cmd.GetTitle(), Owner: urdr.ActorFrom(ctx)}.TaskEvent()), nil
}

// Rename renames the task, unless it is done.
func (t Task) Rename(ctx context.Context, cmd *tasksv1.RenameTaskRequest) ([]*tasksv1.TaskEvent, error) {
	if err := t.mine(ctx); err != nil {
		return nil, err
	}
	if t.Done {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "the task is done")
	}
	if cmd.GetTitle() == t.Title {
		return nil, nil
	}
	return urdr.Events(tasksv1.Renamed_builder{Title: cmd.GetTitle()}.TaskEvent()), nil
}

// Complete marks the task done; completing it again changes nothing.
func (t Task) Complete(ctx context.Context, _ *tasksv1.CompleteTaskRequest) ([]*tasksv1.TaskEvent, error) {
	if err := t.mine(ctx); err != nil {
		return nil, err
	}
	if t.Done {
		return nil, nil
	}
	return urdr.Events(tasksv1.Completed_builder{}.TaskEvent()), nil
}

// Get answers GetTask from the task's state.
func (t Task) Get(ctx context.Context, req *tasksv1.GetTaskRequest) (*tasksv1.GetTaskResponse, error) {
	if err := t.mine(ctx); err != nil {
		return nil, err
	}
	return tasksv1.GetTaskResponse_builder{Task: tasksv1.Task_builder{
		TaskId: req.GetTaskId(), Title: t.Title, Owner: t.Owner, Done: t.Done,
	}.Build()}.Build(), nil
}

// The table the inline projection keeps, which app.Migrate creates.
const tasksSchema = `
CREATE TABLE tasks (
    task_id text PRIMARY KEY,
    owner text NOT NULL,
    title text NOT NULL,
    done boolean NOT NULL
);
CREATE INDEX tasks_owner ON tasks (owner, task_id)`

func projectTasks(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*tasksv1.TaskEvent]) error {
	var err error
	switch e.Event.WhichEvent() {
	case tasksv1.TaskEvent_Created_case:
		ev := e.Event.GetCreated()
		_, err = tx.ExecContext(ctx, `INSERT INTO tasks (task_id, owner, title, done) VALUES ($1, $2, $3, false)`,
			e.ID, ev.GetOwner(), ev.GetTitle())
	case tasksv1.TaskEvent_Renamed_case:
		_, err = tx.ExecContext(ctx, `UPDATE tasks SET title = $2 WHERE task_id = $1`, e.ID, e.Event.GetRenamed().GetTitle())
	case tasksv1.TaskEvent_Completed_case:
		_, err = tx.ExecContext(ctx, `UPDATE tasks SET done = true WHERE task_id = $1`, e.ID)
	}
	return err
}

// Server implements TaskService.
type Server struct {
	// The command and query RPCs, from protoc-gen-urdr.
	tasksv1.TaskServiceCommands
	tasksv1.TaskServiceQueries
	// Tasks is the task stream type, for the admin server to read.
	Tasks *urdr.Stream[Task, *tasksv1.TaskEvent]
	db    *sql.DB
}

var _ tasksv1connect.TaskServiceHandler = (*Server)(nil)

// New wires the application on the store (PostgreSQL or SQLite), with the
// App's options, and creates its tables. app.Serve (or app.Handler) serves
// the Server with tasksv1connect.ServeTaskService.
func New(ctx context.Context, s store.Store, opts ...urdr.Option) (*urdr.App, *Server, error) {
	app := urdr.New(s, opts...)
	tasks := urdr.NewStream[Task, *tasksv1.TaskEvent](app, "task")
	urdr.On(urdr.NewInline(app, "tasks", urdr.WithSchema(tasksSchema, "tasks")), tasks, projectTasks)

	// A reactor runs side effects in the background, at least once per
	// event: here it only logs, where an application would send a mail or
	// call another service, passing the key for it to drop repeats.
	notifier := urdr.NewReactor(app, "notifier")
	urdr.ReactTo(notifier, tasks, (*tasksv1.TaskEvent).GetCompleted,
		func(ctx context.Context, r urdr.Reaction[*tasksv1.TaskEvent], _ *tasksv1.Completed) error {
			slog.InfoContext(ctx, "tasks: a task is done", "task", r.ID, "idempotency_key", r.IdempotencyKey("done-notice"))
			return nil
		})

	if err := app.Migrate(ctx); err != nil {
		return nil, nil, err
	}
	db := app.DB()
	server := &Server{
		TaskServiceCommands: tasksv1.BindTaskServiceCommands(
			tasksv1.NewTaskServiceCreateTaskCommand(tasks, Task.Create),
			tasksv1.NewTaskServiceRenameTaskCommand(tasks, Task.Rename, owned[*tasksv1.RenameTaskRequest](db)),
			tasksv1.NewTaskServiceCompleteTaskCommand(tasks, Task.Complete, owned[*tasksv1.CompleteTaskRequest](db)),
		),
		TaskServiceQueries: tasksv1.BindTaskServiceQueries(
			tasksv1.NewTaskServiceGetTaskQuery(tasks, Task.Get),
		),
		Tasks: tasks,
		db:    db,
	}
	return app, server, nil
}

// ListTasks lists the user's tasks by id, a page at a time.
func (s *Server) ListTasks(ctx context.Context, req *tasksv1.ListTasksRequest) (*tasksv1.ListTasksResponse, error) {
	owner := urdr.ActorFrom(ctx)
	page, err := urdr.Paginate(ctx, req.GetPageToken(), req.GetPageSize(),
		func(ctx context.Context, after *string, limit int) ([]*tasksv1.Task, error) {
			var from string
			if after != nil {
				from = *after
			}
			rows, err := s.db.QueryContext(ctx, `
				SELECT task_id, title, done FROM tasks WHERE owner = $1 AND task_id > $2
				ORDER BY task_id LIMIT $3`, owner, from, limit)
			if err != nil {
				return nil, err
			}
			defer func() { _ = rows.Close() }()
			var tasks []*tasksv1.Task
			for rows.Next() {
				var id, title string
				var done bool
				if err := rows.Scan(&id, &title, &done); err != nil {
					return nil, err
				}
				tasks = append(tasks, tasksv1.Task_builder{TaskId: id, Title: title, Owner: owner, Done: done}.Build())
			}
			return tasks, rows.Err()
		},
		(*tasksv1.Task).GetTaskId)
	if err != nil {
		return nil, err
	}
	return tasksv1.ListTasksResponse_builder{Tasks: page.Items, NextPageToken: page.Next}.Build(), nil
}
