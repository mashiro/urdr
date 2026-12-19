package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

func TestServiceExit(t *testing.T) {
	t.Chdir(t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	group := newGroup(ctx)
	defer func() { _ = group.stop() }()
	if err := group.start("child", []string{"sh", "-c", "exit 1"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-group.ctx.Done():
	case <-ctx.Done():
		t.Fatal("exit unnoticed")
	}
	if group.stop() == nil {
		t.Fatal("early death was successful")
	}
}
func TestCleanStop(t *testing.T) {
	t.Chdir(t.TempDir())
	group := newGroup(t.Context())
	defer func() { _ = group.stop() }()
	if err := group.start("child", []string{"sh", "-c", "trap 'exit 0' TERM; touch started; while true; do sleep .1; done"}); err != nil {
		t.Fatal(err)
	}
	for i := range 100 {
		if _, err := os.Stat("started"); err == nil {
			break
		}
		if i == 99 {
			t.Fatal(fmt.Errorf("child unavailable"))
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := group.stop(); err != nil {
		t.Fatal(err)
	}
}

func TestEvidence(t *testing.T) {
	t.Chdir(t.TempDir())
	long := strings.Repeat("x", logTail) + "end"
	for name, data := range map[string]string{"ready": "1", "subscriber-a-0.log": "stuck\n", "app.log": long, "password": "secret"} {
		if err := os.WriteFile(name, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	files, err := evidence()
	if err != nil || files["subscriber-a-0.log"] != "stuck\n" || len(files["app.log"]) != logTail || !strings.HasSuffix(files["app.log"], "end") || files["ready"] != "1" || len(files) != 3 {
		t.Fatal(err, len(files))
	}
}
