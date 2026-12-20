package main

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
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestChooseBackend(t *testing.T) {
	for _, name := range []string{"postgres", "foundationdb"} {
		if o, err := chooseBackend(name); err != nil || o == nil {
			t.Errorf("chooseBackend(%q) = %v, %v", name, o, err)
		}
	}
	if o, err := chooseBackend("mysql"); err == nil || o != nil {
		t.Errorf("chooseBackend(mysql) = %v, %v; want an error", o, err)
	}
}

func TestParseUsers(t *testing.T) {
	users, err := parseUsers("alice:a, bob:b")
	if err != nil || len(users) != 2 || users["alice"] != "a" || users["bob"] != "b" {
		t.Errorf("parseUsers = %v, %v", users, err)
	}
	for _, bad := range []string{"", "alice", "alice:", ":a"} {
		if _, err := parseUsers(bad); err == nil {
			t.Errorf("parseUsers(%q) succeeded", bad)
		}
	}
}

func TestRunPostgres(t *testing.T) {
	t.Setenv("URDR_BACKEND", "postgres")
	t.Setenv("DATABASE_URL", postgrestest.Pool(t).Config().ConnString())
	exerciseRun(t)
}

// exerciseRun runs the server as the environment configures it, creates a
// task over Connect, reads it back, and stops the server.
func exerciseRun(t *testing.T) {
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
	t.Setenv("USERS", "alice:alice-token")
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	serving, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- run(serving) }()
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
	c := &http.Client{Transport: bearer{"alice-token", http.DefaultTransport}}
	client := tasksv1connect.NewTaskServiceClient(connect.NewClient(connecthttp.NewTransport(c, base)))
	created, err := client.CreateTask(ctx, tasksv1.CreateTaskRequest_builder{Title: "Pack"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	got, err := client.GetTask(ctx, tasksv1.GetTaskRequest_builder{TaskId: created.GetTaskId()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if got.GetTask().GetTitle() != "Pack" || got.GetTask().GetOwner() != "alice" || got.GetVersion() != created.GetVersion() {
		t.Errorf("GetTask = %v, want alice's Pack at version %d", got, created.GetVersion())
	}
	if _, err := client.ListTasks(ctx, tasksv1.ListTasksRequest_builder{}.Build()); connect.CodeOf(err) != connect.CodeUnimplemented {
		t.Errorf("ListTasks: %v, want unimplemented", err)
	}
}

// bearer sends a token with each request.
type bearer struct {
	token string
	next  http.RoundTripper
}

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return b.next.RoundTrip(r)
}
