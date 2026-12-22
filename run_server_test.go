package urdr_test

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	tasksv1 "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/gen/tasks/v1/tasksv1connect"
	"github.com/mashiro/urdr/examples/starter/tasks"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestRunPostgres(t *testing.T) {
	t.Setenv("DATABASE_URL", postgrestest.Pool(t).Config().ConnString())
	exerciseRun(t, postgres.Driver{Options: []postgres.Option{postgres.WithOutcomeRetention(7 * 24 * time.Hour)}}.Open)
}

func TestRunAppPanicClosesPool(t *testing.T) {
	noEnvFiles(t)
	t.Setenv("DATABASE_URL", postgrestest.Pool(t).Config().ConnString())
	var captured *urdr.App
	defer func() {
		if recover() == nil || captured == nil {
			t.Fatal("expected app initialization panic")
		}
		if captured.Check(t.Context()) == nil {
			t.Fatal("pool still open after panic")
		}
	}()
	_ = urdr.RunContext(t.Context(), urdr.Config{
		Open: postgres.Open,
		App: func(c urdr.Cell, _ ...urdr.Option) (*urdr.App, urdr.Server) {
			return urdr.New(c, func(app *urdr.App) { captured = app }, urdr.WithMaxAttempts(0)), urdr.Server{}
		},
	})
}

// exerciseRun runs the server as the environment configures it, creates a
// task over Connect, reads it back, and stops the server.
func exerciseRun(t *testing.T, open urdr.OpenCell) {
	t.Helper()
	noEnvFiles(t)
	cfg := urdr.Config{Open: open, App: tasks.New}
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
	go func() { done <- urdr.RunContext(serving, cfg); close(done) }()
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
