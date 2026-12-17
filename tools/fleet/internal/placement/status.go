// Package placement checks FDB membership before admission and during replay.
package placement

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
)

type counter struct{ Counter *int64 }
type role struct {
	Role, ID   string
	Stored     int64   `json:"stored_bytes"`
	QueryBytes counter `json:"bytes_queried"`
	Writes     counter `json:"mutations"`
	WriteBytes counter `json:"mutation_bytes"`
	Reads      counter `json:"total_queries"`
}
type Status struct {
	Connection    string  `json:"connection_string"`
	Timestamp     float64 `json:"cluster_controller_timestamp"`
	Generation    *int
	Available     bool `json:"database_available"`
	Replicated    bool `json:"full_replication"`
	Configuration struct {
		Engine       string `json:"storage_engine"`
		Mode         string `json:"redundancy_mode"`
		Coordinators int    `json:"coordinators_count"`
	}
	Data struct {
		State struct {
			Healthy  bool
			Replicas int `json:"min_replicas_remaining"`
		}
		Partitions int `json:"partitions_count"`
		Moving     struct {
			Flight  *int64 `json:"in_flight_bytes"`
			Queue   *int64 `json:"in_queue_bytes"`
			Written *int64 `json:"total_written_bytes"`
		} `json:"moving_data"`
	}
	Processes map[string]struct {
		Address  string
		Class    string `json:"class_type"`
		Locality struct{ ProcessID, MachineID, ZoneID string }
		Roles    []role
	}
	storage map[string]role
}

func Parse(raw string) (Status, error) {
	var result struct{ Cluster Status }
	i := strings.IndexByte(raw, '{')
	if i < 0 {
		return Status{}, fmt.Errorf("no cluster status")
	}
	err := json.Unmarshal([]byte(raw[i:]), &result)
	return result.Cluster, err
}
func (s *Status) Check(cluster string) error {
	c, d := s.Configuration, s.Data
	if s.Connection != cluster || s.Timestamp <= 0 || s.Generation == nil || !s.Available || !s.Replicated || c.Engine != "ssd-2" || c.Mode != "double" || c.Coordinators != 3 || !d.State.Healthy || d.State.Replicas != 2 || d.Partitions < 2 || d.Moving.Flight == nil || *d.Moving.Flight != 0 {
		return fmt.Errorf("unhealthy or unexpected cluster %q expected %q config %+v data %+v replicated %t", s.Connection, cluster, c, d, s.Replicated)
	}
	_, hosts, _ := strings.Cut(cluster, "@")
	expected := map[string]int{}
	for i, a := range strings.Split(hosts, ",") {
		expected[a] = i + 1
		expected[strings.TrimSuffix(a, ":4500")+":4501"] = i + 1
	}
	if len(expected) != 6 || len(s.Processes) != 6 {
		return fmt.Errorf("expected six FDB processes")
	}
	logs, coords := map[int]int{}, map[string]int{}
	s.storage = make(map[string]role)
	for pid, p := range s.Processes {
		rank := expected[p.Address]
		delete(expected, p.Address)
		storage := strings.HasSuffix(p.Address, ":4501")
		machine, _ := strconv.ParseInt(p.Locality.MachineID, 16, 32)
		zone, _ := strconv.ParseInt(p.Locality.ZoneID, 16, 32)
		if rank == 0 || int(machine) != rank || machine != zone || pid != p.Locality.ProcessID || storage && p.Class != "storage" || !storage && p.Class != "transaction" {
			return fmt.Errorf("unexpected process %s", pid)
		}
		for _, r := range p.Roles {
			switch r.Role {
			case "storage":
				if !storage || r.Stored < 3000000 || r.ID == "" || s.storage[p.Address].ID != "" {
					return fmt.Errorf("invalid storage %s", p.Address)
				}
				s.storage[p.Address] = r
			case "log":
				logs[rank]++
			case "coordinator":
				coords[p.Address]++
			}
		}
	}
	for i, addr := range strings.Split(hosts, ",") {
		if coords[addr] != 1 || logs[i+1] != 1 {
			return fmt.Errorf("wrong coordinator or log")
		}
	}
	if len(s.storage) != 3 || len(coords) != 3 {
		return fmt.Errorf("wrong storage placement")
	}
	return nil
}
func (s Status) same(other Status) bool {
	if s.Generation == nil || other.Generation == nil || *s.Generation != *other.Generation || len(s.Processes) != len(other.Processes) {
		return false
	}
	for id, p := range s.Processes {
		if other.Processes[id].Address != p.Address {
			return false
		}
	}
	for a, r := range s.storage {
		if other.storage[a].ID != r.ID {
			return false
		}
	}
	return true
}
func (s Status) Stable(prev Status, now float64) int {
	m := s.Data.Moving
	if math.Abs(now-s.Timestamp) > 8 || s.Timestamp <= prev.Timestamp || m.Queue == nil || *m.Queue != 0 || m.Written == nil {
		return 0
	}
	if s.same(prev) && prev.Data.Moving.Written != nil && *m.Written == *prev.Data.Moving.Written && s.Data.Partitions == prev.Data.Partitions {
		return 2
	}
	return 1
}
func (s Status) Owners(raw string) error {
	var keys map[string]map[string]int
	if json.Unmarshal([]byte(raw), &keys) != nil || len(keys) != 3 {
		return fmt.Errorf("invalid key families")
	}
	seen := map[string]bool{}
	for _, family := range []string{"head", "history", "outcome"} {
		if len(keys[family]) == 0 {
			return fmt.Errorf("missing %s", family)
		}
		for pair, n := range keys[family] {
			a, b, ok := strings.Cut(pair, ",")
			if !ok || a == b || n < 1 || s.storage[a].ID == "" || s.storage[b].ID == "" {
				return fmt.Errorf("unexpected owners %s", pair)
			}
			seen[a], seen[b] = true, true
		}
	}
	if len(seen) != 3 {
		return fmt.Errorf("incomplete ownership")
	}
	return nil
}
func (s Status) Window(samples []Status, start int64, stamp *float64) error {
	if len(samples) != 3 {
		return fmt.Errorf("missing placement sample")
	}
	for i, offset := range []float64{10, 30, 49} {
		snap := &samples[i]
		if err := snap.Check(s.Connection); err != nil {
			return err
		}
		if snap.Timestamp <= *stamp || math.Abs(snap.Timestamp-float64(start)/1000-offset) > 8 || !s.same(*snap) {
			return fmt.Errorf("stale status or changed generation")
		}
		*stamp = snap.Timestamp
	}
	for addr := range s.storage {
		var first, last [4]int64
		for i, snap := range samples {
			r := snap.storage[addr]
			for k, v := range []counter{r.QueryBytes, r.Writes, r.WriteBytes, r.Reads} {
				if v.Counter == nil || i > 0 && *v.Counter < last[k] || i == 2 && *v.Counter <= first[k] {
					return fmt.Errorf("missing traffic on %s", addr)
				}
				last[k] = *v.Counter
			}
			if i == 0 {
				first = last
			}
		}
	}
	return nil
}
