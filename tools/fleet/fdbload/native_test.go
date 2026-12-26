package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mashiro/urdr/internal/commandtoken"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	rpc "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1/loadv1connect"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres/postgrestest"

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

// windows returns how many commands the stage's windows had answered and how
// many were left unsent. A busy machine may not send all that the rates ask
// for, but every command is accounted for.
func windows(t *testing.T, out string, offered ...int) (answered, unsent int) {
	t.Helper()
	for _, line := range strings.Split(out, "\n") {
		var w drive.Window
		if results(t, line, "WINDOW", &w) == 0 {
			continue
		}
		if len(offered) == 0 || w.Offered != offered[0] || w.Sent+w.Unsent != w.Offered || w.OK == 0 || w.OK != w.Sent || w.Failed != 0 || w.ServeP99 <= 0 {
			t.Fatal(line, "\n", out)
		}
		if w.Unsent > 0 {
			t.Logf("%d of %d commands unsent", w.Unsent, w.Offered)
		}
		offered = offered[1:]
		answered += w.OK
		unsent += w.Unsent
	}
	if len(offered) != 0 {
		t.Fatal("no window of", offered, out)
	}
	return answered, unsent
}

func TestCartIDs(t *testing.T) {
	d := driver{}
	if id := d.cartID(42); id != drive.ID(42) || !validCartID(id) {
		t.Fatal(id)
	}
	d.timeIDs = true
	id := d.cartID(42)
	if id == drive.ID(42) || !validCartID(id) || id == d.cartID(42) {
		t.Fatal(id)
	}
	for _, bad := range []string{"", "cart7", "018f710f-7234-4b01-995f-55c0842232ac", "018f710f-7234-7b01-095f-55c0842232ac"} {
		if validCartID(bad) {
			t.Fatal(bad)
		}
	}
}

func TestNative(t *testing.T)       { runNative(t, 0) }
func TestNativeClaims(t *testing.T) { runNative(t, drive.Space) }

// runNative exercises all three roles and compares the receipt database
// with the outcome and log in FoundationDB.
func runNative(t *testing.T, claimants int) {
	if os.Getenv("ROLE") != "native" {
		t.Skip()
	}
	const file = "/tmp/fdb.cluster"
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	db, err := database(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if claimants > 0 {
		db = postgrestest.Pool(t)
	}
	if _, err = db.Exec(ctx, schema); err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 2)
	a, h, err := app(file, claimants)
	if err != nil {
		t.Fatal(err)
	}
	go func() { served <- serve(ctx, "127.0.0.1:18401", a, h) }()
	sub, err := subscriber(file, db, claimants)
	if err != nil {
		t.Fatal(err)
	}
	go func() { served <- serve(ctx, "127.0.0.1:18500", sub, nil) }()
	for _, addr := range []string{"127.0.0.1:18401", "127.0.0.1:18500"} {
		for {
			resp, e := http.Get("http://" + addr + "/readyz")
			if e == nil {
				_ = resp.Body.Close()
				break
			}
			if ctx.Err() != nil {
				t.Fatal(e)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	defer func() {
		cancel()
		for range 2 {
			if err := <-served; err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}
	}()
	stage := func(name string, seed, base, lanes int, rates string) (string, int) {
		var out bytes.Buffer
		d := driver{claimants: claimants, stage: name, apps: "127.0.0.1:18401,127.0.0.1:18401", rates: rates, status: t.TempDir(), fdbcli: "fdbcli",
			lanes: lanes, seed: seed, base: base, warm: 50, window: time.Second, settle: 40 * time.Second, drain: 20 * time.Second, chunk: 3 * time.Second, out: &out}
		if claimants > 0 {
			d.settle = 0
		}
		if name == "D" {
			d.carts = 1
		}
		if err := d.run(ctx, file, db); err != nil {
			t.Fatal(name, err, out.String())
		}
		var next int
		if results(t, out.String(), "NEXT", &next) != 1 {
			t.Fatal(out.String())
		}
		samples, _ := os.ReadDir(d.status)
		if claimants == 0 && len(samples) < 4 {
			t.Fatal("status samples", len(samples))
		}
		return out.String(), next
	}
	if claimants > 0 {
		out, _ := stage("U", 2, 0, 4, "20")
		var w drive.Window
		var audit drive.Audit
		if results(t, out, "WINDOW", &w) != 1 || results(t, out, "AUDIT", &audit) != 1 || w.OK != 1 || w.Conflicts < 1 || w.OK+w.Conflicts != w.Sent || audit.Conflicts != w.Conflicts || audit.Confirmed != 3 || audit.ClaimValues != 1 || audit.Invalid+audit.Lost != 0 {
			t.Fatal(out)
		}
		return
	}
	out, next := stage("A", 64, 0, 8, "50,100")
	var gate drive.Gate
	// One storage process takes every write. The gate opens three
	// samples after status first reports its write rate.
	if results(t, out, "GATE", &gate) != 1 || !gate.Settled || gate.Commands+gate.Unsent < 450 || (gate.Commands+gate.Unsent)%150 != 0 {
		t.Fatal(out)
	}
	ok, unsent := windows(t, out, 50, 100)
	var audit drive.Audit
	if results(t, out, "AUDIT", &audit) != 1 || audit.Confirmed != 64+gate.Commands+ok || next != audit.Confirmed+gate.Unsent+unsent || audit.Lost+audit.Invalid != 0 {
		t.Fatal(out, next)
	}
	// A later stage on the same cluster continues after the earlier carts.
	answered := audit.Confirmed
	out, last := stage("B", 0, next, 8, "50,100")
	if results(t, out, "GATE", &gate) != 1 || !gate.Settled {
		t.Fatal(out)
	}
	ok, _ = windows(t, out, 50, 100)
	if results(t, out, "AUDIT", &audit) != 1 || audit.Confirmed != answered+gate.Commands+ok || last != next+gate.Commands+gate.Unsent+50+100 {
		t.Fatal(out, last)
	}
	var seed drive.Drained
	if results(t, out, "SEED", &seed) != 1 || !seed.Complete || seed.Committed != uint64(answered) {
		t.Fatal("a reused cluster starts from its receipts", out)
	}
	// One lane cannot send what the rate asks for. The commands left
	// unsent take their carts with them, and the stage after still
	// finds every answer in the receipts.
	answered = audit.Confirmed
	out, over := stage("C", 0, last, 1, "20000")
	if results(t, out, "GATE", &gate) != 1 {
		t.Fatal(out)
	}
	ok, unsent = windows(t, out, 20000)
	if unsent == 0 || over != last+gate.Commands+gate.Unsent+20000 {
		t.Fatal(out, over)
	}
	if results(t, out, "AUDIT", &audit) != 1 || audit.Confirmed != answered+gate.Commands+ok || audit.Lost+audit.Invalid+audit.Unanswered != 0 {
		t.Fatal(out)
	}
	answered = audit.Confirmed
	// Simulate a lost answer in the preceding window. Select an operation
	// with no replay, so only its saved decision can resolve it. The replay at
	// the end of stage C can be of an operation from an earlier stage.
	tag, err := db.Exec(ctx, "UPDATE attempts SET position='', version=0, response='unanswered',failure='lost answer' WHERE attempt=(SELECT min(attempt) FROM attempts WHERE NOT skipped GROUP BY command HAVING count(*)=1 AND min(stage)='C' LIMIT 1)")
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatal(tag, err)
	}
	out, _ = stage("D", 0, over, 8, "50")
	ok, _ = windows(t, out, 50)
	if results(t, out, "GATE", &gate) != 1 || results(t, out, "AUDIT", &audit) != 1 || audit.Unanswered != 1 || audit.Confirmed != answered+gate.Commands+ok || audit.Lost+audit.Invalid != 0 {
		t.Fatal(out)
	}
	var version, units int
	if err := db.QueryRow(ctx, "SELECT version, units FROM totals WHERE cart=$1", drive.ID(0)).Scan(&version, &units); err != nil || version < 2 || units != 2*version {
		t.Fatalf("repeated updates: version %d, units %d, err %v", version, units, err)
	}
}

type stalledWarmupClient struct{ rpc.LoadServiceClient }

func (stalledWarmupClient) AddItem(_ context.Context, r *load.AddItemRequest) (*load.AddItemResponse, error) {
	time.Sleep(3 * time.Second)
	issuer := commandtoken.NewIssuer(source, "epoch", make([]byte, 16))
	event := commandtoken.Appended(store.StreamRef{Type: "cart", ID: r.GetCartId()}, 1, 1, store.Position{Source: source, Epoch: "epoch", Key: "key"}.String())
	return load.AddItemResponse_builder{Version: 1, Token: issuer.Issue(issuer.Epoch(), time.Now().Add(time.Hour), event)}.Build(), nil
}

func TestWarmupExcludesUnsentCommands(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := driver{lanes: 1, warm: 1, settle: time.Second, chunk: 3 * time.Second, source: source, epoch: "epoch", sent: map[operation]event{}, clients: []rpc.LoadServiceClient{stalledWarmupClient{}}}
		gate, err := d.warmup(t.Context(), "")
		if err != nil || gate.Failed != 0 || gate.Commands != 1 || gate.Unsent != 2 || len(d.sent) != 1 || d.next != 3 {
			t.Fatalf("gate %+v, answered %d, next %d: %v", gate, len(d.sent), d.next, err)
		}
	})
}
