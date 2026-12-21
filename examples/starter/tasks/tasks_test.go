package tasks_test

import (
	"net/http"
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

func created(title, owner string) *tasksv1.TaskEvent {
	return tasksv1.Created_builder{Title: title, Owner: owner}.TaskEvent()
}

func rename(title string) *tasksv1.RenameTaskRequest {
	return tasksv1.RenameTaskRequest_builder{TaskId: "1", Title: title}.Build()
}

// The handlers' decisions, without a database: given events, a command,
// and what it decides.
func TestRename(t *testing.T) {
	t.Parallel()
	given := urdr.Events(created("Write the docs", "alice"))
	urdrtest.Decide(t, tasks.Task.Rename, given, rename("Write the README"), urdrtest.WithActor("alice")).
		Then(tasksv1.Renamed_builder{Title: "Write the README"}.TaskEvent())
	// Another user's task is not found, as one that does not exist.
	urdrtest.Decide(t, tasks.Task.Rename, given, rename("Mine now"), urdrtest.WithActor("bob")).
		ThenRejected(connect.CodeNotFound)
	urdrtest.Decide(t, tasks.Task.Rename, nil, rename("Nothing"), urdrtest.WithActor("alice")).
		ThenRejected(connect.CodeNotFound)
	// A task done is not renamed.
	done := urdr.Events(created("Write the docs", "alice"), tasksv1.Completed_builder{}.TaskEvent())
	urdrtest.Decide(t, tasks.Task.Rename, done, rename("Too late"), urdrtest.WithActor("alice")).
		ThenRejected(connect.CodeFailedPrecondition)
}

// bearer adds a user's token to each request.
type bearer struct {
	token string
	next  http.RoundTripper
}

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return b.next.RoundTrip(r)
}

// serve serves the application on a fresh PostgreSQL database and returns
// clients sending a token.
func serve(t *testing.T) func(token string) tasksv1connect.TaskServiceClient {
	t.Helper()
	app, server := tasks.New(postgrestest.Open(t, "task"))
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	users := map[string]string{"alice": "alice-token", "bob": "bob-token"}
	srv := httptest.NewServer(app.Handler(append(server.Services, urdr.Middleware(tasks.Authenticate(users)))...))
	t.Cleanup(srv.Close)
	return func(token string) tasksv1connect.TaskServiceClient {
		c := &http.Client{Transport: bearer{token, srv.Client().Transport}}
		return tasksv1connect.NewTaskServiceClient(connect.NewClient(connecthttp.NewTransport(c, srv.URL)))
	}
}

// The service end to end: commands, the state read back, the list, and
// an edit from a stale screen.
func TestTasks(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	client := serve(t)
	alice, bob := client("alice-token"), client("bob-token")

	task, err := alice.CreateTask(ctx, tasksv1.CreateTaskRequest_builder{Title: "Write the docs"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	id := task.GetTaskId()
	if _, err := bob.CreateTask(ctx, tasksv1.CreateTaskRequest_builder{Title: "Bob's"}.Build()); err != nil {
		t.Fatal(err)
	}

	got, err := alice.GetTask(ctx, tasksv1.GetTaskRequest_builder{TaskId: id}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if got.GetTask().GetTitle() != "Write the docs" || got.GetTask().GetOwner() != "alice" || got.GetVersion() != task.GetVersion() {
		t.Errorf("task = %v, want alice's at version %d", got, task.GetVersion())
	}
	if _, err := bob.GetTask(ctx, tasksv1.GetTaskRequest_builder{TaskId: id}.Build()); connect.CodeOf(err) != connect.CodeNotFound {
		t.Errorf("bob reading alice's task: %v, want not_found", err)
	}

	batch, err := alice.GetTasks(ctx, tasksv1.GetTasksRequest_builder{TaskIds: []string{id, id, "missing"}}.Build())
	if err != nil || len(batch.GetTasks()) != 1 || batch.GetTasks()[id].GetOwner() != "alice" {
		t.Fatalf("batch=%v err=%v", batch, err)
	}
	hidden, err := bob.GetTasks(ctx, tasksv1.GetTasksRequest_builder{TaskIds: []string{id, "missing"}}.Build())
	if err != nil || len(hidden.GetTasks()) != 0 {
		t.Fatalf("batch exposed another owner's task: %v %v", hidden, err)
	}
	// Renamed at the version read; then completed from the screen as it was
	// before the rename, which is refused.
	if _, err := alice.RenameTask(ctx, tasksv1.RenameTaskRequest_builder{
		TaskId: id, Title: "Write the README", ExpectedVersion: got.GetVersion(),
	}.Build()); err != nil {
		t.Fatal(err)
	}
	_, err = alice.CompleteTask(ctx, tasksv1.CompleteTaskRequest_builder{TaskId: id, ExpectedVersion: got.GetVersion()}.Build())
	if connect.CodeOf(err) != connect.CodeAborted {
		t.Errorf("completing from a stale screen: %v, want aborted", err)
	}

	// Another user learns nothing of the task, whatever version they name.
	_, err = bob.CompleteTask(ctx, tasksv1.CompleteTaskRequest_builder{TaskId: id, ExpectedVersion: 99}.Build())
	if connect.CodeOf(err) != connect.CodeNotFound {
		t.Errorf("bob completing alice's task: %v, want not_found", err)
	}

	list, err := alice.ListTasks(ctx, tasksv1.ListTasksRequest_builder{}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if tasks := list.GetTasks(); len(tasks) != 1 || tasks[0].GetTitle() != "Write the README" || tasks[0].GetDone() {
		t.Errorf("alice's tasks = %v, want the renamed one, not done", tasks)
	}

	_, err = client("wrong").ListTasks(ctx, tasksv1.ListTasksRequest_builder{}.Build())
	if connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Errorf("listing with a wrong token: %v, want unauthenticated", err)
	}
}
