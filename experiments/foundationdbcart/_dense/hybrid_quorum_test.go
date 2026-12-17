//go:build densesystem

package main

import (
	"slices"
	"strconv"
	"strings"
	"testing"
)

func TestHybridReplicas(t *testing.T) {
	hosts := "10.1.1.1:4500,10.1.1.2:4500,10.1.1.3:4500"
	roles := map[string][]string{
		"10.1.1.1:4500": {"log", "coordinator", "commit_proxy"},
		"10.1.1.2:4500": {"log", "coordinator"},
		"10.1.1.3:4500": {"log", "coordinator"},
		"10.1.1.1:4501": {"storage"},
		"10.1.1.2:4501": {"storage"},
		"10.1.1.3:4501": {"storage"},
	}
	if !replicaRoles(hosts, roles) {
		t.Fatal("healthy")
	}
	for addr, r := range roles {
		delete(roles, addr)
		if replicaRoles(hosts, roles) {
			t.Fatal("missing", addr)
		}
		roles[addr] = r
	}
	roles["10.1.1.1:4500"] = []string{"log", "coordinator", "storage"}
	if replicaRoles(hosts, roles) {
		t.Fatal("wrong role")
	}
}

func replicaRoles(hosts string, roles map[string][]string) bool {
	seen := map[string]bool{}
	proxy := false
	for _, coord := range strings.Split(hosts, ",") {
		host, ok := strings.CutSuffix(coord, ":4500")
		storage := roles[host+":4501"]
		txn := roles[coord]
		if !ok || seen[host] || !slices.Contains(txn, "coordinator") || !slices.Contains(txn, "log") || slices.Contains(txn, "storage") || !slices.Contains(storage, "storage") || slices.Contains(storage, "log") {
			return false
		}
		seen[host] = true
		proxy = proxy || slices.Contains(txn, "commit_proxy")
	}
	return proxy && len(seen) == 3 && len(roles) == 6
}

func TestHybridReplicaLocality(t *testing.T) {
	for _, tc := range []struct {
		addr, machine, zone, class string
		want                       bool
	}{
		{"10.0.0.2:4500", "0000000000000002", "0000000000000002", "transaction", true},
		{"10.0.0.1:4501", "1", "1", "storage", true},
		{"10.0.0.1:4501", "2", "2", "storage", false},
		{"10.0.0.1:4501", "1", "2", "storage", false},
		{"10.0.0.1:4501", "1", "1", "transaction", false},
		{"10.0.0.4:4500", "3", "3", "transaction", false},
	} {
		if replicaLocality("10.0.0.1:4500,10.0.0.2:4500,10.0.0.3:4500", tc.addr, tc.machine, tc.zone, tc.class) != tc.want {
			t.Fatal(tc)
		}
	}
}

func replicaLocality(hosts, addr, machine, zone, class string) bool {
	rank, err := strconv.ParseInt(machine, 16, 32)
	coords := strings.Split(hosts, ",")
	if err != nil || machine != zone || rank < 1 || rank > int64(len(coords)) {
		return false
	}
	coord := coords[rank-1]
	return addr == coord && class == "transaction" || addr == strings.TrimSuffix(coord, ":4500")+":4501" && class == "storage"
}
