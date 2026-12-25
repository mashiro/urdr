package main

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/mashiro/urdr/tools/fleet/internal/spec"
)

func fdbHost(t *testing.T, rank int) host {
	t.Helper()
	b, err := os.ReadFile("../fdb.json")
	if err != nil {
		t.Fatal(err)
	}
	var f spec.FDB
	if err = json.Unmarshal(b, &f); err != nil || f.Validate() != nil {
		t.Fatal(err, f.Validate())
	}
	ips := make([]string, len(f.Types()))
	for i := range ips {
		ips[i] = fmt.Sprintf("10.0.0.%d", i+1)
	}
	return host{rank: rank, ips: ips, stopUnix: 77, fdb: &f, layout: f, dir: "/work"}
}

func names(units []unit) string {
	var out []string
	for _, u := range units {
		out = append(out, u.name)
	}
	return strings.Join(out, " ")
}

func TestUnits(t *testing.T) {
	a := desired{Stage: 0, Cluster: "trial:A77@10.0.0.1:4500,10.0.0.2:4500,10.0.0.3:4500"}
	b := desired{Stage: 1, Cluster: "trial:B77@10.0.0.1:4500,10.0.0.2:4500,10.0.0.3:4500"}
	c := desired{Stage: 2, Cluster: b.Cluster}

	// A log host runs its four servers for as long as the cluster lives.
	log := fdbHost(t, 0)
	key, units := log.units(a)
	if key != a.Cluster || names(units) != "fdb-transaction-4500 fdb-transaction-4501 fdb-stateless-8700 fdb-stateless-8080" {
		t.Fatal(key, names(units))
	}
	want := "./fdbserver -C /work/A77.cluster -p 10.0.0.1:4501 -c transaction -i 0000000000000001 -d /data/A77/10.0.0.1:4501 -L /data/log"
	if got := strings.Join(units[1].args, " "); got != want {
		t.Fatal(got)
	}
	serving := a
	serving.Serving = true
	if again, _ := log.units(serving); again != key {
		t.Fatal("serving restarts no server")
	}
	if next, _ := log.units(b); next == key {
		t.Fatal("a new cluster restarts the servers")
	}
	kept, _ := log.units(b)
	if reused, _ := log.units(c); reused != kept {
		t.Fatal("a reused cluster keeps its servers")
	}
	if key, units = log.units(desired{}); key != "" || units != nil {
		t.Fatal("no cluster, no servers")
	}

	// The third storage host joins only the larger stages.
	storage := fdbHost(t, 7)
	if key, units = storage.units(a); key != "" || units != nil {
		t.Fatal(names(units))
	}
	if _, units = storage.units(b); names(units) != "fdb-storage-4500 fdb-storage-4501 fdb-storage-8700 fdb-storage-8080" {
		t.Fatal(names(units))
	}

	// An App serves the stages that use it and restarts for each.
	app := fdbHost(t, 11)
	if key, _ = app.units(serving); key != "" {
		t.Fatal("stage A uses two Apps")
	}
	b.Serving, c.Serving = true, true
	key, units = app.units(b)
	if len(units) != 1 || strings.Join(units[0].args, " ") != "./fdbload app -cluster /work/B77.cluster -listen 10.0.0.12:8401" {
		t.Fatal(units)
	}
	if !slices.Contains(units[0].env, "OTEL_EXPORTER_OTLP_ENDPOINT=http://10.0.0.15:4317") || !slices.Contains(units[0].env, "OTEL_TRACES_SAMPLER_ARG=0.003") {
		t.Fatal(units[0].env)
	}
	if next, _ := app.units(c); next == key {
		t.Fatal("each stage starts its Apps")
	}
	b.Serving = false
	if key, _ = app.units(b); key != "" {
		t.Fatal("Apps stop between stages")
	}

	// The subscriber follows the cluster's own receipts database.
	sql := fdbHost(t, 14)
	_, units = sql.units(c)
	if len(units) != 1 || strings.Join(units[0].args, " ") != "./fdbload subscribe -cluster /work/B77.cluster -listen 10.0.0.15:8080" || !slices.Contains(units[0].env, "PGDATABASE=b77") {
		t.Fatal(units)
	}

	// The driver follows nothing: it conducts.
	if key, units = fdbHost(t, 13).units(c); key != "" || units != nil {
		t.Fatal(names(units))
	}
}

func TestDriveArgs(t *testing.T) {
	n := fdbHost(t, 13)
	got := strings.Join(n.driveArgs(0, 0), " ")
	want := "./fdbload drive -cluster /work/A77.cluster -stage A -apps 10.0.0.10:8401,10.0.0.11:8401 -rates 16000,32000,64000 -status status -lanes 4096 -window 30s -settle 5m0s -drain 3m0s -warm 16000 -seed 65536"
	if got != want {
		t.Fatal(got)
	}
	n.fdb.Stages[0].Claimants = 4
	if got := strings.Join(n.driveArgs(0, 0), " "); !strings.Contains(got, "-claimants 4") {
		t.Fatal(got)
	}
	n.fdb.Stages[0].Claimants = 0
	n.fdb.Stages[0].Carts = 1
	if got := strings.Join(n.driveArgs(0, 0), " "); !strings.Contains(got, " -carts 1 ") {
		t.Fatal(got)
	}
	// A reused cluster continues after the carts of the stage before.
	got = strings.Join(n.driveArgs(2, 1234), " ")
	if !strings.HasSuffix(got, "-lanes 4096 -window 30s -settle 5m0s -drain 3m0s -warm 32000 -base 1234") || !strings.Contains(got, "-cluster /work/B77.cluster -stage C -apps 10.0.0.10:8401,10.0.0.11:8401,10.0.0.12:8401,10.0.0.13:8401") {
		t.Fatal(got)
	}
	if !slices.Contains(n.driveEnv(2, "secret"), "PGDATABASE=b77") || !slices.Contains(n.driveEnv(2, "secret"), "PGHOST=10.0.0.15") {
		t.Fatal(n.driveEnv(2, "secret"))
	}
}

func TestNext(t *testing.T) {
	log := "WINDOW A {}\nNEXT A 500\nAUDIT A {}\nNEXT B 900\nAUDIT B \"unconfirmed\"\n"
	if n, err := next(log, "B"); err != nil || n != 900 {
		t.Fatal(n, err)
	}
	if _, err := next(log, "C"); err == nil {
		t.Fatal("missing stage")
	}
}
