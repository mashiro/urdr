package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

func TestGenerator(t *testing.T) {
	var out bytes.Buffer
	if err := relay(strings.NewReader("1 row\nSTART 123\n0 row\nEND 2\n"), &out); err != nil || out.String() != "START 123\n1 row\n0 row\nEND 2\n" {
		t.Fatal(out.String(), err)
	}
	if relay(strings.NewReader("1 row\n"), &out) == nil {
		t.Fatal("missing start")
	}
}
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

func TestGatewayRoutes(t *testing.T) {
	n := host{ips: []string{"", "", "", "10.0.0.4", "10.0.0.5"}}
	if got := n.gatewayRoutes(); got != "http://10.0.0.4:8401,http://10.0.0.5:8401" {
		t.Fatal(got)
	}
	for slot := range 2 {
		n.rank = slot + 3
		want := fmt.Sprintf("./gateway -listen %s:8401 -domain shop -source shop-1 -write-slot %d", n.ip(), slot)
		if got := strings.Join(n.gatewayArgs(), " "); got != want {
			t.Fatal(got)
		}
	}
}
