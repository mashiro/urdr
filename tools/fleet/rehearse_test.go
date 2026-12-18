package main

import (
	"compress/gzip"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

// TestRehearsal checks the evidence rehearse.sh collected from the
// agents with the same verification a paid run gets.
func TestRehearsal(t *testing.T) {
	dir := os.Getenv("FLEET_REHEARSAL")
	if dir == "" {
		t.Skip("run tools/fleet/rehearse.sh")
	}
	r, err := workload("fdb", "rehearse.json")
	if err != nil {
		t.Fatal(err)
	}
	// The stub receiver counts what each service exported.
	var telemetry struct{ Spans, Metrics map[string]int }
	if err = json.Unmarshal([]byte(read(dir, "telemetry.json")), &telemetry); err != nil {
		t.Fatal(err)
	}
	for _, service := range []string{"urdr-fdb-app", "urdr-fdb-subscriber", "urdr-fdb-driver"} {
		if telemetry.Metrics[service] == 0 {
			t.Fatal("no metrics from", service, telemetry)
		}
	}
	if telemetry.Spans["urdr-fdb-app"] == 0 {
		t.Fatal("no spans from the Apps", telemetry)
	}
	for i := range r.layout.Types() {
		f, err := os.Open(filepath.Join(dir, strconv.Itoa(i)+".gz"))
		if err != nil {
			t.Fatal(err)
		}
		z, err := gzip.NewReader(f)
		if err != nil {
			t.Fatal(err)
		}
		var files map[string]string
		if err = json.NewDecoder(z).Decode(&files); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()
		if files["ready"] == "" || files["stats"] == "" {
			t.Fatal("missing evidence of", r.name(i))
		}
		if r.role(i) != "driver" {
			continue
		}
		result, err := verify(r.fdb, files["driver"])
		if err != nil {
			t.Fatal(err, files["driver"])
		}
		for _, s := range r.fdb.Stages {
			if files["pre-"+s.Name+".json"] == "" {
				t.Fatal("missing the roles recruited for stage", s.Name)
			}
		}
		b, _ := json.MarshalIndent(result, "", "  ")
		t.Logf("%s", b)
	}
}
