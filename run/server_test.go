package run_test

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	tasksv1 "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/gen/tasks/v1/tasksv1connect"
	"github.com/mashiro/urdr/examples/starter/tasks"
	"github.com/mashiro/urdr/run"
	"github.com/mashiro/urdr/run/postgres"
	pg "github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestRunPostgres(t *testing.T) {
	t.Setenv("DATABASE_URL", postgrestest.Pool(t).Config().ConnString())
	exerciseRun(t, postgres.Driver{Options: []pg.Option{pg.WithOutcomeRetention(7 * 24 * time.Hour)}}.Open)
}

// exerciseRun runs the server as the environment configures it, creates a
// task over Connect, reads it back, and stops the server.
func exerciseRun(t *testing.T, open run.OpenCell) {
	cfg := run.Config{Open: open, StreamTypes: []string{"task"}, App: tasks.New, CORS: true}
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ADDR", addr)
	t.Setenv("ADMIN_ADDR", "127.0.0.1:0")

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	serving, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- run.Run(serving, cfg); close(done) }()
	defer func() {
		stop()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("run: %v", err)
			}
		case <-ctx.Done():
			t.Error("run did not return after its context was canceled")
		}
	}()

	base := "http://" + addr
	for {
		res, err := http.Get(base + "/readyz")
		if err == nil {
			_ = res.Body.Close()
			if res.StatusCode == http.StatusOK {
				break
			}
		}
		select {
		case err := <-done:
			t.Fatalf("run returned before serving: %v", err)
		case <-ctx.Done():
			t.Fatal("the server never got ready")
		case <-time.After(20 * time.Millisecond):
		}
	}
	client := tasksv1connect.NewTaskServiceClient(connect.NewClient(connecthttp.NewTransport(http.DefaultClient, base)))
	created, err := client.CreateTask(ctx, tasksv1.CreateTaskRequest_builder{Title: "Pack"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	got, err := client.GetTask(ctx, tasksv1.GetTaskRequest_builder{TaskId: created.GetTaskId()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if got.GetTask().GetTitle() != "Pack" || got.GetVersion() != created.GetVersion() {
		t.Errorf("GetTask = %v, want Pack at version %d", got, created.GetVersion())
	}
	list, err := client.ListTasks(ctx, tasksv1.ListTasksRequest_builder{}.Build())
	if err != nil || len(list.GetTasks()) != 1 || list.GetTasks()[0].GetTaskId() != created.GetTaskId() || list.GetTasks()[0].GetTitle() != "Pack" {
		t.Fatalf("ListTasks = %v, %v", list, err)
	}
}
