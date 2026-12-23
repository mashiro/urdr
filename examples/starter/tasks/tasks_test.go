package tasks_test

import (
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"

	tasksv1 "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/gen/tasks/v1/tasksv1connect"
	"github.com/mashiro/urdr/examples/starter/tasks"
)

func created(title string) *tasksv1.TaskEvent {
	return tasksv1.Created_builder{Title: title}.TaskEvent()
}

func rename(title string) *tasksv1.RenameTaskRequest {
	return tasksv1.RenameTaskRequest_builder{TaskId: "1", Title: title}.Build()
}

// The handlers' decisions, without a database: given events, a command,
// and what it decides.
func TestRename(t *testing.T) {
	t.Parallel()
	given := urdr.Events(created("Write the docs"))
	urdrtest.Decide(t, tasks.Task.Rename, given, rename("Write the README")).
		Then(tasksv1.Renamed_builder{Title: "Write the README"}.TaskEvent())
	// A task done is not renamed.
	done := urdr.Events(created("Write the docs"), tasksv1.Completed_builder{}.TaskEvent())
	urdrtest.Decide(t, tasks.Task.Rename, done, rename("Too late")).
		ThenRejected(connect.CodeFailedPrecondition)
}

// serve runs the application on a fresh PostgreSQL database.
func serve(t *testing.T) (tasksv1connect.TaskServiceClient, *urdr.App) {
	t.Helper()
	app, server := tasks.New(postgrestest.Open(t))
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	srv := httptest.NewServer(app.Handler(server.Services...))
	t.Cleanup(srv.Close)
	return tasksv1connect.NewTaskServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL))), app
}

// A test of the service can start from events, without the commands that lead
// there.
func TestRenameThroughTheService(t *testing.T) {
	t.Parallel()
	client, app := serve(t)
	urdrtest.Given(t, app, tasksv1.TaskStreamType, "1", created("Write the docs"), tasksv1.Completed_builder{}.TaskEvent())
	if _, err := client.RenameTask(t.Context(), rename("Too late")); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("renaming a done task: %v, want failed_precondition", err)
	}
}

// The service end to end: commands, the state read back, the list, and
// an edit from a stale screen.
func TestTasks(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	client, _ := serve(t)

	if _, err := client.GetTask(ctx, tasksv1.GetTaskRequest_builder{TaskId: "missing"}.Build()); connect.CodeOf(err) != connect.CodeNotFound {
		t.Errorf("reading a missing task: %v, want not_found", err)
	}
	if _, err := client.CompleteTask(ctx, tasksv1.CompleteTaskRequest_builder{TaskId: "missing"}.Build()); connect.CodeOf(err) != connect.CodeNotFound {
		t.Errorf("completing a missing task: %v, want not_found", err)
	}
	task, err := client.CreateTask(ctx, tasksv1.CreateTaskRequest_builder{Title: "Write the docs"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	id := task.GetTaskId()
	if _, err := client.CreateTask(ctx, tasksv1.CreateTaskRequest_builder{TaskId: id, Title: "Again"}.Build()); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Errorf("creating the task again: %v, want already_exists", err)
	}
	got, err := client.GetTask(ctx, tasksv1.GetTaskRequest_builder{TaskId: id}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if got.GetTask().GetTitle() != "Write the docs" || got.GetVersion() != task.GetVersion() {
		t.Errorf("task = %v, want Write the docs at version %d", got, task.GetVersion())
	}
	batch, err := client.GetTasks(ctx, tasksv1.GetTasksRequest_builder{TaskIds: []string{id, id, "missing"}}.Build())
	if err != nil || len(batch.GetTasks()) != 1 || batch.GetTasks()[id].GetTitle() != "Write the docs" {
		t.Fatalf("batch=%v err=%v", batch, err)
	}
	// Renamed at the version read; then completed from the screen as it was
	// before the rename, which is refused.
	if _, err := client.RenameTask(ctx, tasksv1.RenameTaskRequest_builder{
		TaskId: id, Title: "Write the README", ExpectedVersion: got.GetVersion(),
	}.Build()); err != nil {
		t.Fatal(err)
	}
	_, err = client.CompleteTask(ctx, tasksv1.CompleteTaskRequest_builder{TaskId: id, ExpectedVersion: got.GetVersion()}.Build())
	if connect.CodeOf(err) != connect.CodeAborted {
		t.Errorf("completing from a stale screen: %v, want aborted", err)
	}

	list, err := client.ListTasks(ctx, tasksv1.ListTasksRequest_builder{}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if tasks := list.GetTasks(); len(tasks) != 1 || tasks[0].GetTitle() != "Write the README" || tasks[0].GetDone() {
		t.Errorf("tasks = %v, want the renamed one, not done", tasks)
	}
}
