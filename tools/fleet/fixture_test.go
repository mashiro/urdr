package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mashiro/urdr/tools/fleet/internal/drive"
	"github.com/mashiro/urdr/tools/fleet/internal/spec"
)

const kind = "c7i.xlarge"

// seven is a cart workload of seven hosts of one type.
func seven() run {
	two := spec.Role{Count: 2, Type: kind}
	c := spec.Cart{DB: spec.Role{Count: 1, Type: kind}, App: spec.Role{Count: 3, Type: kind}, K6: two, Otelop: spec.Role{Count: 1, Type: kind}, Sample: .01, Mode: "cart", VUs: "1", Duration: "5s"}
	return run{cart: &c, layout: c, pool: pool{Types: c.Types()}}
}

// planSeven makes the CLI read the seven-host workload.
func planSeven(t *testing.T) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cart.json")
	b, _ := json.Marshal(seven().layout)
	if err := os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LOAD_CART", path)
}

// small is a FoundationDB workload of eight hosts of one type that
// measures two stages on one cluster.
func small(t *testing.T) run {
	t.Helper()
	one := spec.Role{Count: 1, Type: kind}
	stage := spec.Stage{Name: "A", Storage: 2, App: 1, Logs: 3, CommitProxies: 3, GRVProxies: 1, Resolvers: 1, Lanes: 4, Rates: []int{50, 100}}
	again := stage
	again.Name, again.Reuse = "B", true
	f := spec.FDB{
		Log:     spec.Hosts{Count: 3, Type: kind, Transaction: 1, Stateless: 3},
		Storage: spec.Hosts{Count: 2, Type: kind, Storage: 2},
		App:     one, Driver: one, SQL: one,
		Ports: []int{4500, 4501, 4502, 4503}, Redundancy: "double", Engine: "ssd", Telemetry: "sql",
		Stages: []spec.Stage{stage, again}, Seed: 64, DataDir: "/data",
		Window: "1s", Settle: "1m", Drain: "1m", Deadline: "60m", Sample: 1,
	}
	if err := f.Validate(); err != nil {
		t.Fatal(err)
	}
	return run{fdb: &f, layout: f, pool: pool{Types: f.Types()}}
}

// driverLog is what the driver prints for the first stages of a
// workload. Its last window of every stage is beyond what the lanes can
// send: a tenth of its commands stay unsent.
func driverLog(f *spec.FDB, stages int) string {
	var log strings.Builder
	carts, answered := f.Seed, f.Seed
	for _, s := range f.Stages[:stages] {
		log.WriteString("STEP " + s.Name + " 1 serving\n")
		if !s.Reuse {
			drive.Emit(&log, "SEED", s.Name, drive.Drained{Complete: true})
		}
		drive.Emit(&log, "GATE", s.Name, drive.Gate{Settled: true, Commands: 10})
		carts, answered = carts+10, answered+10
		for i, rate := range s.Rates {
			unsent := 0
			if i == len(s.Rates)-1 {
				unsent = rate / 10
			}
			sent := rate - unsent
			answered += sent
			drive.Emit(&log, "WINDOW", s.Name, drive.Measured{Start: 1700000000000000 + int64(carts)*1000000 + int64(i), Window: drive.Window{Target: rate, Offered: rate, Sent: sent, Unsent: unsent, OK: sent, InWindow: sent}})
			drive.Emit(&log, "DRAIN", s.Name, struct {
				Target int
				drive.Drained
			}{rate, drive.Drained{Complete: true}})
			carts += rate
		}
		drive.Emit(&log, "NEXT", s.Name, carts)
		drive.Emit(&log, "AUDIT", s.Name, drive.Audit{Receipts: answered, Confirmed: answered})
	}
	return log.String()
}

func TestVerify(t *testing.T) {
	f := small(t).fdb
	log := driverLog(f, 2)
	r, err := verify(f, log)
	if err != nil || len(r.Stages) != 2 || r.Stages[1].Windows[1].Target != 100 {
		t.Fatal(r, err)
	}
	for name, bad := range map[string]string{
		"missing stage":    driverLog(f, 1),
		"lost receipt":     strings.Replace(log, `"Lost":0`, `"Lost":1`, 1),
		"missing decision": strings.Replace(log, `"Unconfirmed":0`, `"Unconfirmed":1`, 1),
		"unconfirmed":      log[:strings.LastIndex(log, "AUDIT B ")] + "AUDIT B \"unconfirmed\"\n",
		"unsettled":        strings.Replace(log, `"Settled":true`, `"Settled":false`, 1),
		"failed":           strings.Replace(log, `"Failed":0`, `"Failed":3`, 1),
		"invalid":          strings.Replace(log, `"Invalid":0`, `"Invalid":2`, 1),
		"stage failed":     driverLog(f, 1) + "FAILED B \"no roles\"\n",
	} {
		if r, err = verify(f, bad); err == nil || len(r.Stages) == 0 {
			t.Fatal("accepted", name)
		}
	}
}

func TestVerifyClaimEvidence(t *testing.T) {
	f := small(t).fdb
	log := driverLog(f, 2)
	f.Stages[0].Claimants = 1
	if _, err := verify(f, log); err == nil {
		t.Fatal("ordinary run passed as a trial with unique claims")
	}
}
