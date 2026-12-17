//go:build denseprofile

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

func serverAge(t *testing.T) time.Duration {
	t.Helper()
	read := func(path string) string {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(string(b))
	}
	pid := read("/tmp/server.pid")
	stat := read("/proc/" + pid + "/stat")
	ticks, err := strconv.ParseInt(strings.Fields(stat[strings.LastIndexByte(stat, ')')+1:])[19], 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	up, err := time.ParseDuration(strings.Fields(read("/proc/uptime"))[0] + "s")
	if err != nil {
		t.Fatal(err)
	}
	// The launcher records CLK_TCK and the report requires 100.
	return up - time.Duration(ticks)*10*time.Millisecond
}

func statusProbe(t *testing.T, stage string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	before := serverAge(t)
	b, err := exec.CommandContext(ctx, "fdbcli", "-C", "/tmp/fdb.cluster", "--timeout", "2", "--exec", "status json").CombinedOutput()
	end := serverAge(t)
	if err != nil {
		t.Fatal(stage, before, err, string(b))
	}
	i := bytes.IndexByte(b, '{')
	var compact bytes.Buffer
	if i < 0 || json.Compact(&compact, b[i:]) != nil {
		t.Fatal(stage, string(b))
	}
	fmt.Println("STATUS", stage, before.Milliseconds(), end.Milliseconds(), compact.String())
	var status distributionStatus
	if err = json.Unmarshal(b[i:], &status); err != nil || !status.ready() || end-before > 2*time.Second {
		t.Fatal("unqualified distribution status", stage, err)
	}
}

func TestHistoryReadiness(t *testing.T) {
	var s distributionStatus
	s.Client.Database.Available = true
	s.Cluster.Full = true
	if s.ready() {
		t.Fatal("availability without distribution state")
	}
	data := &s.Cluster.Data
	data.State.Name = "healthy"
	data.State.Healthy = true
	if s.ready() {
		t.Fatal("missing movement counts")
	}
	var n int64
	data.Moving.Flight = &n
	data.Moving.Queue = &n
	if !s.ready() {
		t.Fatal("idle distribution rejected")
	}
	n++
	if s.ready() {
		t.Fatal("movement in progress")
	}
}

// distributionStatus contains the fields needed to gate each restored trial.
type distributionStatus struct {
	Client struct {
		Database struct{ Available bool } `json:"database_status"`
	}
	Cluster struct {
		Full bool `json:"full_replication"`
		Data struct {
			State struct {
				Healthy bool
				Name    string
			}
			Moving struct {
				Queue  *int64 `json:"in_queue_bytes"`
				Flight *int64 `json:"in_flight_bytes"`
			} `json:"moving_data"`
		}
	}
}

func (s distributionStatus) ready() bool {
	d := s.Cluster.Data
	m := d.Moving
	return s.Client.Database.Available && s.Cluster.Full && d.State.Healthy && d.State.Name == "healthy" &&
		m.Queue != nil && *m.Queue == 0 && m.Flight != nil && *m.Flight == 0
}
