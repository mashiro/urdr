//go:build unix

package urdr_test

import (
	"context"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/urdrtest"
)

func TestRunSIGTERM(t *testing.T) {
	// Isolate Run's process-wide signal registration and exit status.
	if os.Getenv("URDR_RUN_SIGNAL_CHILD") != "1" {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		self, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, self, "-test.run=^TestRunSIGTERM$")
		cmd.Dir = t.TempDir() // without .env files
		cmd.Env = append(os.Environ(), "URDR_RUN_SIGNAL_CHILD=1", "DATABASE_URL=test://db", "ADDR=127.0.0.1:0", "ADMIN_ADDR=", "CORS_ORIGINS=", "APP_ENV=")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("Run: %v\n%s", err, out)
		}
		return
	}
	open := func(context.Context, string) (urdr.Cell, error) {
		return urdrtest.NewCluster(), nil
	}
	stopped := false
	onStart := func(x *urdr.Extender) {
		x.OnStart(func(context.Context) (func(context.Context) error, error) {
			return func(context.Context) error { stopped = true; return nil }, syscall.Kill(os.Getpid(), syscall.SIGTERM)
		})
	}
	urdr.Run(urdr.Config{
		Open: open,
		App: func(cell urdr.Cell, _ ...urdr.Option) (*urdr.App, urdr.Server) {
			return urdr.New(cell, urdr.WithExtensions(onStart)), urdr.Server{}
		},
	})
	if !stopped {
		t.Fatal("Run returned without stopping the server extension")
	}
}
