//go:build fdb

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mashiro/urdr/tools/fleet/internal/drive"
)

func results(t *testing.T, out string, tag string, into any) int {
	t.Helper()
	n := 0
	for _, line := range strings.Split(out, "\n") {
		fields := strings.SplitN(line, " ", 3)
		if len(fields) == 3 && fields[0] == tag {
			if err := json.Unmarshal([]byte(fields[2]), into); err != nil {
				t.Fatal(line, err)
			}
			n++
		}
	}
	return n
}

// TestNative runs the three roles against a real database: an App and a
// subscriber over HTTP, and two driver stages on the same cluster.
func TestNative(t *testing.T) {
	if os.Getenv("ROLE") != "native" {
		t.Skip()
	}
	const file = "/tmp/fdb.cluster"
	ctx, cancel := context.WithTimeout(t.Context(), 95*time.Second)
	defer cancel()
	db, err := database(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(ctx, schema); err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 2)
	a, h, err := app(file)
	if err != nil {
		t.Fatal(err)
	}
	go func() { served <- serve(ctx, "127.0.0.1:18401", a, h) }()
	sub, err := subscriber(file, db)
	if err != nil {
		t.Fatal(err)
	}
	go func() { served <- serve(ctx, "127.0.0.1:18500", sub, nil) }()
	for _, addr := range []string{"127.0.0.1:18401", "127.0.0.1:18500"} {
		for {
			resp, e := http.Get("http://" + addr + "/readyz")
			if e == nil {
				resp.Body.Close()
				break
			}
			if ctx.Err() != nil {
				t.Fatal(e)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	stage := func(name string, seed, base int) (string, int) {
		var out bytes.Buffer
		d := driver{stage: name, apps: "127.0.0.1:18401,127.0.0.1:18401", rates: "50,100", status: t.TempDir(), fdbcli: "fdbcli",
			lanes: 8, seed: seed, base: base, warm: 50, window: time.Second, settle: 40 * time.Second, drain: 20 * time.Second, chunk: 3 * time.Second, out: &out}
		if err := d.run(ctx, file, db); err != nil {
			t.Fatal(name, err, out.String())
		}
		var next int
		if results(t, out.String(), "NEXT", &next) != 1 {
			t.Fatal(out.String())
		}
		samples, _ := os.ReadDir(d.status)
		if len(samples) < 5 {
			t.Fatal("status samples", len(samples))
		}
		return out.String(), next
	}
	out, next := stage("A", 64, 0)
	var gate drive.Gate
	// One storage process takes every write. The gate opens three
	// samples after status first reports its write rate.
	if results(t, out, "GATE", &gate) != 1 || !gate.Settled || gate.Commands < 450 || gate.Commands%150 != 0 {
		t.Fatal(out)
	}
	var w drive.Window
	if results(t, out, "WINDOW", &w) != 2 || w.Target != 100 || w.Offered != 100 || w.OK != 100 || w.Failed != 0 || w.ServeP99 <= 0 {
		t.Fatal(out)
	}
	var audit drive.Audit
	if results(t, out, "AUDIT", &audit) != 1 || audit.Confirmed != next || next != 64+gate.Commands+50+100 || audit.Lost+audit.Invalid != 0 {
		t.Fatal(out, next)
	}
	// A later stage on the same cluster continues after the earlier carts.
	out, last := stage("B", 0, next)
	if results(t, out, "GATE", &gate) != 1 || !gate.Settled {
		t.Fatal(out)
	}
	if results(t, out, "AUDIT", &audit) != 1 || audit.Confirmed != last || last != next+gate.Commands+50+100 {
		t.Fatal(out, last)
	}
	if results(t, out, "SEED", new(drive.Drained)) != 0 {
		t.Fatal("a reused cluster is not seeded again")
	}
	cancel()
	for range 2 {
		if e := <-served; e != nil && ctx.Err() == nil {
			t.Fatal(e)
		}
	}
}
