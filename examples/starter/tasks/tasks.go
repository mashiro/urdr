// Package tasks demonstrates commands, queries and a completion reactor.
// Each task has its own event stream.
package tasks

import (
	"context"
	"log/slog"
	"maps"
	"slices"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/admin"
	"github.com/mashiro/urdr/run"

	tasksv1 "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/gen/tasks/v1/tasksv1connect"
)

// Task is a task's state, folded from its events.
type Task struct {
	Created bool
	Title   string
	Done    bool
}

// Apply folds one event into the state.
func (t Task) Apply(e *tasksv1.TaskEvent) Task {
	switch e.WhichEvent() {
	case tasksv1.TaskEvent_Created_case:
		t.Created = true
		t.Title = e.GetCreated().GetTitle()
	case tasksv1.TaskEvent_Renamed_case:
		t.Title = e.GetRenamed().GetTitle()
	case tasksv1.TaskEvent_Completed_case:
		t.Done = true
	}
	return t
}

// Create creates the task unless it already exists.
func (t Task) Create(_ context.Context, cmd *tasksv1.CreateTaskRequest) ([]*tasksv1.TaskEvent, error) {
	if t.Created {
		return nil, connect.Errorf(connect.CodeAlreadyExists, "the task exists")
	}
	return urdr.Events(tasksv1.Created_builder{Title: cmd.GetTitle()}.TaskEvent()), nil
}

// Rename renames the task, unless it is done.
func (t Task) Rename(_ context.Context, cmd *tasksv1.RenameTaskRequest) ([]*tasksv1.TaskEvent, error) {
	if !t.Created {
		return nil, connect.NewError(connect.CodeNotFound, "no such task")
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
func (t Task) Complete(_ context.Context, _ *tasksv1.CompleteTaskRequest) ([]*tasksv1.TaskEvent, error) {
	if !t.Created {
		return nil, connect.NewError(connect.CodeNotFound, "no such task")
	}
	if t.Done {
		return nil, nil
	}
	return urdr.Events(tasksv1.Completed_builder{}.TaskEvent()), nil
}

// Get answers GetTask from the task's state.
func (t Task) Get(_ context.Context, req *tasksv1.GetTaskRequest) (*tasksv1.GetTaskResponse, error) {
	if !t.Created {
		return nil, connect.NewError(connect.CodeNotFound, "no such task")
	}
	return tasksv1.GetTaskResponse_builder{Task: projectTask(req.GetTaskId(), t)}.Build(), nil
}

// projectTask derives a task's response from its state.
func projectTask(id string, t Task) *tasksv1.Task {
	return tasksv1.Task_builder{TaskId: id, Title: t.Title, Done: t.Done}.Build()
}

// Server implements TaskService.
type Server struct {
	// The command and query RPCs, from protoc-gen-urdr.
	tasksv1.TaskServiceCommands
	tasksv1.TaskServiceQueries
	// Tasks is the task stream type, for the admin server to read.
	Tasks *urdr.Stream[Task, *tasksv1.TaskEvent]
}

var _ tasksv1connect.TaskServiceHandler = (*Server)(nil)

// New registers the application and describes its servers.
func New(s urdr.Cell, opts ...urdr.Option) (*urdr.App, run.Server) {
	app := urdr.New(s, opts...)
	tasks := urdr.NewStream[Task, *tasksv1.TaskEvent](app, "task")
	// A reactor runs side effects in the background, at least once per
	// event: here it only logs, where an application would send a mail or
	// call another service, passing the key for it to drop repeats.
	notifier := urdr.NewReactor(app, "notifier")
	urdr.ReactTo(notifier, tasks, (*tasksv1.TaskEvent).GetCompleted,
		func(ctx context.Context, r urdr.Reaction[*tasksv1.TaskEvent], _ *tasksv1.Completed) error {
			slog.InfoContext(ctx, "tasks: a task is done", "task", r.ID, "idempotency_key", r.IdempotencyKey("done-notice"))
			return nil
		})

	server := &Server{
		TaskServiceCommands: tasksv1.BindTaskServiceCommands(
			tasksv1.NewTaskServiceCreateTaskCommand(tasks, Task.Create),
			tasksv1.NewTaskServiceRenameTaskCommand(tasks, Task.Rename),
			tasksv1.NewTaskServiceCompleteTaskCommand(tasks, Task.Complete),
		),
		TaskServiceQueries: tasksv1.BindTaskServiceQueries(
			tasksv1.NewTaskServiceGetTaskQuery(tasks, Task.Get),
		),
		Tasks: tasks,
	}
	return app, run.Server{
		Services: []urdr.ServeOption{tasksv1connect.ServeTaskService(server)},
		Admin:    []urdr.AdminOption{urdr.AdminStreams(tasks), urdr.ServeReflection(), admin.Console("/")},
	}
}

// ListTasks lists tasks by id, a page at a time.
func (s *Server) ListTasks(ctx context.Context, req *tasksv1.ListTasksRequest) (*tasksv1.ListTasksResponse, error) {
	page, err := urdr.Paginate(ctx, req.GetPageToken(), req.GetPageSize(), func(ctx context.Context, after *string, limit int) ([]*tasksv1.Task, error) {
		states := map[string]Task{}
		err := s.Tasks.Replay(ctx, func(_ context.Context, d urdr.Delivery[*tasksv1.TaskEvent]) error {
			if after == nil || d.ID > *after {
				states[d.ID] = states[d.ID].Apply(d.Event)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		var rows []*tasksv1.Task
		for _, id := range slices.Sorted(maps.Keys(states)) {
			if states[id].Created {
				rows = append(rows, projectTask(id, states[id]))
			}
			if len(rows) == limit {
				break
			}
		}
		return rows, nil
	}, (*tasksv1.Task).GetTaskId)
	if err != nil {
		return nil, err
	}
	return tasksv1.ListTasksResponse_builder{Tasks: page.Items, NextPageToken: page.Next}.Build(), nil
}

// GetTasks returns the requested tasks, omitting missing IDs.
func (s *Server) GetTasks(ctx context.Context, req *tasksv1.GetTasksRequest) (*tasksv1.GetTasksResponse, error) {
	tasks := map[string]*tasksv1.Task{}
	for _, id := range req.GetTaskIds() {
		state, _, err := s.Tasks.StateAt(ctx, id, 0)
		if err != nil {
			return nil, err
		}
		if state.Created {
			tasks[id] = projectTask(id, state)
		}
	}
	return tasksv1.GetTasksResponse_builder{Tasks: tasks}.Build(), nil
}
