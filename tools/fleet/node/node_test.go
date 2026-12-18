package main

import (
	"context"
	"fmt"
	"os"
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
