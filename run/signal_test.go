//go:build unix

package run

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

func TestMainSIGTERM(t *testing.T) {
	// Isolate Main's process-wide signal registration and exit status.
	if os.Getenv("URDR_RUN_SIGNAL_CHILD") != "1" {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMainSIGTERM$")
		cmd.Env = append(os.Environ(), "URDR_RUN_SIGNAL_CHILD=1", "DATABASE_URL=test://db", "ADDR=127.0.0.1:0")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("Main: %v\n%s", err, out)
		}
		return
	}
	driver := testDriver{func(context.Context, []string) (urdr.Cell, error) {
		return urdrtest.NewCluster("task"), nil
	}}
	stopped := false
	onStart := func(x *urdr.Extender) {
		x.OnStart(func(context.Context) (func(context.Context) error, error) {
			return func(context.Context) error { stopped = true; return nil }, syscall.Kill(os.Getpid(), syscall.SIGTERM)
		})
	}
	Main(Config{
		Drivers:     []Driver{driver},
		StreamTypes: []string{"task"},
		App: func(cell urdr.Cell, _ ...urdr.Option) (*urdr.App, Server) {
			return urdr.New(cell, urdr.WithExtensions(onStart)), Server{}
		},
	})
	if !stopped {
		t.Fatal("Main returned without stopping the server extension")
	}
}
