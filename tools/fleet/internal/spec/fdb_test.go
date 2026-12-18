package spec

import (
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"
)

func load(t *testing.T) FDB {
	t.Helper()
	b, err := os.ReadFile("../../fdb.json")
	if err != nil {
		t.Fatal(err)
	}
	var f FDB
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&f); err != nil {
		t.Fatal(err)
	}
	return f
}

func count(f FDB, stage int, class string) (n int) {
	for rank := range f.Types() {
		for _, p := range f.Processes(rank, stage) {
			if p.Class == class {
				n++
			}
		}
	}
	return n
}

func TestFDBDefault(t *testing.T) {
	f := load(t)
	if err := f.Validate(); err != nil {
		t.Fatal(err)
	}
	types := f.Types()
	if len(types) != 15 || types[0] != "i7i.xlarge" || types[9] != "c7i.xlarge" || types[13] != "c7i.2xlarge" {
		t.Fatal(types)
	}
	for rank, want := range strings.Fields("log-0 log-1 log-2 log-3 log-4 storage-0 storage-1 storage-2 storage-3 app-0 app-1 app-2 app-3 driver-0 sql-0") {
		if f.Name(rank) != want {
			t.Fatal(rank, f.Name(rank))
		}
	}
	// The recommended minimum is ten log and nine stateless processes.
	for stage, storage := range []int{8, 16, 16} {
		if count(f, stage, "transaction") != 10 || count(f, stage, "stateless") != 10 || count(f, stage, "storage") != storage {
			t.Fatal(stage, count(f, stage, "storage"))
		}
	}
	if got := f.Processes(0, 0); !slices.Equal(got, []Process{{"transaction", 4500}, {"transaction", 4501}, {"stateless", 8700}, {"stateless", 8080}}) {
		t.Fatal(got)
	}
	if f.Processes(7, 0) != nil || len(f.Processes(7, 1)) != 4 || f.Processes(9, 1) != nil {
		t.Fatal("storage hosts outside a stage stay idle")
	}
	if f.Receiver() != 14 {
		t.Fatal(f.Receiver())
	}
	f.Telemetry = "driver"
	if f.Validate() != nil || f.Receiver() != 13 {
		t.Fatal(f.Receiver())
	}
	if got := f.Coordinators(); !slices.Equal(got, []int{0, 1, 2}) {
		t.Fatal(got)
	}
	if got := f.Configure(0); got != "configure new double ssd logs=8 commit_proxies=3 grv_proxies=1 resolvers=1" {
		t.Fatal(got)
	}
	if got := f.Configure(2); got != "configure logs=10 commit_proxies=5 grv_proxies=2 resolvers=1" {
		t.Fatal(got)
	}
	if got := f.Apps(0); !slices.Equal(got, []int{9, 10}) {
		t.Fatal(got)
	}
	if got := f.Apps(1); !slices.Equal(got, []int{9, 10, 11, 12}) {
		t.Fatal(got)
	}
	if f.Limit().Minutes() != 60 || f.SettleLimit().Minutes() != 6 || f.Work().Minutes() != 50 {
		t.Fatal(f.Limit(), f.SettleLimit())
	}
}

func TestFDBRejects(t *testing.T) {
	f := load(t)
	for name, bad := range map[string]func(*FDB){
		"arm type":            func(f *FDB) { f.Storage.Type = "i4g.xlarge" },
		"two coordinators":    func(f *FDB) { f.Log.Count = 2 },
		"one storage host":    func(f *FDB) { f.Stages[0].Storage = 1 },
		"too many storage":    func(f *FDB) { f.Stages[1].Storage = 5 },
		"too many apps":       func(f *FDB) { f.Stages[1].App = 5 },
		"more ports":          func(f *FDB) { f.Storage.Storage = 5 },
		"repeated port":       func(f *FDB) { f.Ports[1] = 4500 },
		"unrecruitable logs":  func(f *FDB) { f.Stages[0].Logs = 11 },
		"below default":       func(f *FDB) { f.Stages[0].CommitProxies = 2 },
		"stateless shortfall": func(f *FDB) { f.Stages[2].CommitProxies = 8 },
		"engine":              func(f *FDB) { f.Engine = "ssd-2" },
		"redundancy":          func(f *FDB) { f.Redundancy = "single" },
		"reuse first":         func(f *FDB) { f.Stages[0].Reuse = true },
		"reuse changes hosts": func(f *FDB) { f.Stages[2].Storage = 2 },
		"no lanes":            func(f *FDB) { f.Stages[0].Lanes = 0 },
		"descending rates":    func(f *FDB) { f.Stages[0].Rates = []int{32000, 16000} },
		"repeated stage":      func(f *FDB) { f.Stages[1].Name = "A" },
		"past deadline":       func(f *FDB) { f.Deadline = "90m" },
		"work past deadline":  func(f *FDB) { f.Settle = "20m" },
		"sample":              func(f *FDB) { f.Sample = 0 },
		"two SQL hosts":       func(f *FDB) { f.SQL.Count = 2 },
		"receiver on an App":  func(f *FDB) { f.Telemetry = "app" },
		"no receiver":         func(f *FDB) { f.Telemetry = "" },
		"mixed log host":      func(f *FDB) { f.Log.Storage = 1 },
	} {
		b := f
		b.Ports = slices.Clone(f.Ports)
		b.Stages = slices.Clone(f.Stages)
		for i := range b.Stages {
			b.Stages[i].Rates = slices.Clone(f.Stages[i].Rates)
		}
		bad(&b)
		if b.Validate() == nil {
			t.Fatal(name)
		}
	}
}
