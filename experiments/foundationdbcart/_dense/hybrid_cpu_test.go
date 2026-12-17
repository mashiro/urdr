//go:build densesystem

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestHybridCPU(t *testing.T) {
	got, err := cpuCounters([]byte("nr_throttled 6\nusage_usec 100\nnr_periods 8\nthrottled_usec 72\nuser_usec 88\n"))
	if err != nil || got != [4]int64{100, 8, 6, 72} {
		t.Fatal(got, err)
	}
	for _, bad := range []string{"", "usage_usec x", "usage_usec 7\nnr_periods 1\nnr_throttled 1"} {
		if _, err := cpuCounters([]byte(bad)); err == nil {
			t.Fatal(bad)
		}
	}
}

func cpuCounters(data []byte) ([4]int64, error) {
	var result [4]int64
	fields := strings.Fields(string(data))
	for i, key := range []string{"usage_usec", "nr_periods", "nr_throttled", "throttled_usec"} {
		found := false
		for j := 0; j+1 < len(fields); j += 2 {
			if fields[j] != key {
				continue
			}
			value, err := strconv.ParseInt(fields[j+1], 10, 64)
			if err != nil {
				return result, err
			}
			result[i] = value
			found = true
			break
		}
		if !found {
			return result, fmt.Errorf("missing %s in cpu.stat", key)
		}
	}
	return result, nil
}

func hybridCPU(t *testing.T, children []*childGateway) [8]int64 {
	t.Helper()
	read := func(path string) []byte {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	usage, err := cpuCounters(read("/sys/fs/cgroup/cpu.stat"))
	if err != nil {
		t.Fatal(err)
	}
	var gw, txn int64
	for _, c := range children {
		if c.remote != nil {
			if _, err := fmt.Fprintln(c.in, "cpu"); err != nil {
				t.Fatal(err)
			}
			var counters [4]int64
			if err := c.stats.Decode(&counters); err != nil {
				t.Fatal(err)
			}
			gw += counters[0]
			fmt.Println("SERVICE_CPU", t.Name(), counters[0], counters[1], counters[2], counters[3])
		} else {
			gw += ticks(string(read(fmt.Sprintf("/proc/%d/stat", c.cmd.Process.Pid)))) * 10000
		}
	}
	if pid := os.Getenv("TXN_PID"); pid != "" {
		txn = ticks(string(read("/proc/"+pid+"/stat"))) * 10000
	}
	var storage int64
	if os.Getenv("HYBRID_CLUSTER") == "" {
		storage = ticks(string(read("/proc/"+os.Getenv("FDB_PID")+"/stat"))) * 10000
	}
	return [8]int64{ticks(string(read("/proc/self/stat"))) * 10000, storage, usage[0], usage[1], usage[2], usage[3], txn, gw}
}

func TestHybridPlacement(t *testing.T) {
	p := map[string][]string{"127.0.0.1:4500": {"storage", "log"}, "127.0.0.1:4501": {"commit_proxy"}}
	if separateRoles(p) {
		t.Fatal("log still on storage process")
	}
	p["127.0.0.1:4500"] = []string{"storage"}
	p["127.0.0.1:4501"] = []string{"commit_proxy", "log"}
	if !separateRoles(p) {
		t.Fatal("separate roles rejected")
	}
	delete(p, "127.0.0.1:4501")
	if separateRoles(p) {
		t.Fatal("missing transaction process")
	}
}

func separateRoles(p map[string][]string) bool {
	return rolesAt(p, "127.0.0.1")
}

func rolesAt(p map[string][]string, host string) bool {
	s, x := p[host+":4500"], p[host+":4501"]
	return len(p) == 2 && slices.Contains(s, "storage") && !slices.Contains(s, "log") && !slices.Contains(s, "commit_proxy") && !slices.Contains(x, "storage") && slices.Contains(x, "log") && slices.Contains(x, "commit_proxy")
}

func checkPlacement(t *testing.T, when string) {
	t.Helper()
	for attempt := 0; ; attempt++ {
		if checkCurrentPlacement(t, when) {
			return
		}
		if when != "before" || attempt >= 12 {
			t.Fatal("expected healthy double replication")
		}
		time.Sleep(5 * time.Second)
	}
}

func checkCurrentPlacement(t *testing.T, when string) bool {
	t.Helper()
	b, err := exec.CommandContext(t.Context(), "fdbcli", "-C", "/tmp/fdb.cluster", "--timeout", "8", "--exec", "status json").Output()
	i := bytes.IndexByte(b, '{')
	if err != nil || i < 0 {
		t.Fatal("status", err)
	}
	var status struct {
		Cluster struct {
			Connection    string `json:"connection_string"`
			Available     bool   `json:"database_available"`
			Replicated    bool   `json:"full_replication"`
			Configuration struct {
				Mode   string `json:"redundancy_mode"`
				Engine string `json:"storage_engine"`
				Count  int    `json:"coordinators_count"`
			}
			Data struct {
				State struct {
					Name     string
					Healthy  bool
					Replicas int `json:"min_replicas_remaining"`
				}
			}
			Processes map[string]struct {
				Address  string
				Class    string `json:"class_type"`
				Locality struct{ MachineID, ZoneID string }
				Roles    []struct{ Role string }
			}
		}
	}
	if err := json.Unmarshal(b[i:], &status); err != nil {
		t.Fatal(err)
	}
	p := map[string][]string{}
	for _, proc := range status.Cluster.Processes {
		for _, r := range proc.Roles {
			p[proc.Address] = append(p[proc.Address], r.Role)
		}
	}
	fmt.Println("PLACEMENT", when, p)
	if cluster := os.Getenv("HYBRID_CLUSTER"); cluster != "" {
		c := status.Cluster
		cfg, state := c.Configuration, c.Data.State
		if !state.Healthy {
			fmt.Println("DATA_STATE", state.Name)
		}
		hosts := strings.TrimPrefix(cluster, "trial:first@")
		for _, proc := range c.Processes {
			if !replicaLocality(hosts, proc.Address, proc.Locality.MachineID, proc.Locality.ZoneID, proc.Class) {
				t.Fatal("unexpected process", proc)
			}
		}
		fmt.Println("REPLICATION", when, c.Connection, c.Available, c.Replicated, cfg.Mode, cfg.Engine, cfg.Count, state.Healthy, state.Replicas)
		if c.Connection != cluster || cfg.Mode != "double" || cfg.Engine != "ssd-rocksdb-v1" || cfg.Count != 3 {
			t.Fatal("expected healthy double replication")
		}
		return c.Available && c.Replicated && state.Healthy && state.Replicas == 2 && replicaRoles(hosts, p)
	}
	host := os.Getenv("HYBRID_FDB_HOST")
	if host == "" {
		host = "127.0.0.1"
	}
	if !rolesAt(p, host) {
		t.Fatal("expected separate storage and transaction roles")
	}
	return true
}

func TestHybridRemotePlacement(t *testing.T) {
	p := map[string][]string{"172.20.0.3:4500": {"storage"}, "172.20.0.3:4501": {"log", "commit_proxy"}}
	if !rolesAt(p, "172.20.0.3") || rolesAt(p, "127.0.0.1") || rolesAt(p, "172.20.0.4") {
		t.Fatal("unexpected host accepted or expected host rejected")
	}
	p["172.20.0.3:4501"] = []string{"storage", "log", "commit_proxy"}
	if rolesAt(p, "172.20.0.3") {
		t.Fatal("mixed roles")
	}
}
