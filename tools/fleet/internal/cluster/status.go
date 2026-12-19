// Package cluster reads FoundationDB's status to check that a cluster
// recruited what a stage asked for and that every storage process
// serves load before a measurement.
package cluster

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

type rate struct{ Hz float64 }

// Role is one role a process holds. The rates are set on storage roles.
type Role struct {
	Role      string
	Queries   rate  `json:"finished_queries"`
	Mutations rate  `json:"mutations"`
	Stored    int64 `json:"stored_bytes"`
	QueueMax  int   `json:"query_queue_max"`
}

// Process is one fdbserver.
type Process struct {
	Address string
	Class   string  `json:"class_type"`
	Busy    float64 `json:"run_loop_busy"`
	Roles   []Role
}

// Status is the part of "status json" the checks read.
type Status struct {
	Connection    string `json:"connection_string"`
	Available     bool   `json:"database_available"`
	Replicated    bool   `json:"full_replication"`
	Configuration struct {
		Engine string `json:"storage_engine"`
		Mode   string `json:"redundancy_mode"`
	}
	Data struct {
		State      struct{ Healthy bool }
		Partitions int `json:"partitions_count"`
		Moving     struct {
			Flight int64 `json:"in_flight_bytes"`
			Queue  int64 `json:"in_queue_bytes"`
		} `json:"moving_data"`
	}
	Processes map[string]Process
}

// Parse reads the output of fdbcli's "status json".
func Parse(raw string) (Status, error) {
	var result struct{ Cluster Status }
	i := strings.IndexByte(raw, '{')
	if i < 0 {
		return Status{}, errors.New("no cluster status")
	}
	err := json.Unmarshal([]byte(raw[i:]), &result)
	return result.Cluster, err
}

// Expect is what a stage should have recruited.
type Expect struct {
	Cluster, Redundancy, Engine                string
	Classes                                    map[string]string // by process address
	Logs, CommitProxies, GRVProxies, Resolvers int
}

// reported is the name status gives a configured storage engine, where
// a release was seen to report another.
var reported = map[string]string{"ssd": "ssd-2"}

// home is the process class a role belongs on.
var home = map[string]string{"log": "transaction", "storage": "storage", "commit_proxy": "stateless", "grv_proxy": "stateless", "resolver": "stateless"}

// Check reports how the cluster differs from what the stage asked for:
// another cluster, missing or extra processes, roles on the wrong class
// of process, or fewer recruited roles than configured.
func (s Status) Check(e Expect) error {
	if s.Connection != e.Cluster || !s.Available || !s.Replicated || !s.Data.State.Healthy || s.Configuration.Mode != e.Redundancy {
		return fmt.Errorf("unhealthy or unexpected cluster %q: available %t replicated %t healthy %t mode %s", s.Connection, s.Available, s.Replicated, s.Data.State.Healthy, s.Configuration.Mode)
	}
	if name, known := reported[e.Engine]; known && s.Configuration.Engine != name {
		return fmt.Errorf("storage engine %s", s.Configuration.Engine)
	}
	seen := map[string]bool{}
	roles := map[string]int{}
	for _, p := range s.Processes {
		if e.Classes[p.Address] != p.Class || seen[p.Address] {
			return fmt.Errorf("unexpected process %s of class %s", p.Address, p.Class)
		}
		seen[p.Address] = true
		for _, r := range p.Roles {
			if class, placed := home[r.Role]; placed && class != p.Class {
				return fmt.Errorf("%s on the %s process %s", r.Role, p.Class, p.Address)
			}
			roles[r.Role]++
		}
	}
	if len(seen) != len(e.Classes) {
		return fmt.Errorf("%d of %d processes joined", len(seen), len(e.Classes))
	}
	storage := 0
	for _, class := range e.Classes {
		if class == "storage" {
			storage++
		}
	}
	for role, want := range map[string]int{"log": e.Logs, "commit_proxy": e.CommitProxies, "grv_proxy": e.GRVProxies, "resolver": e.Resolvers, "storage": storage} {
		if roles[role] != want {
			return fmt.Errorf("%d of %d %s roles recruited", roles[role], want, role)
		}
	}
	return nil
}

// Storage is the load on one storage process.
type Storage struct {
	Address            string
	Queries, Mutations float64 // per second
	Busy               float64
	Stored             int64
	QueueMax           int
}

// Load is how the data and the work are spread over the storage processes.
type Load struct {
	Partitions int
	Moving     int64
	Storage    []Storage
}

// Load returns the storage processes ordered by address.
func (s Status) Load() Load {
	l := Load{Partitions: s.Data.Partitions, Moving: s.Data.Moving.Flight + s.Data.Moving.Queue}
	for _, p := range s.Processes {
		for _, r := range p.Roles {
			if r.Role == "storage" {
				l.Storage = append(l.Storage, Storage{Address: p.Address, Queries: r.Queries.Hz, Mutations: r.Mutations.Hz, Busy: p.Busy, Stored: r.Stored, QueueMax: r.QueueMax})
			}
		}
	}
	slices.SortFunc(l.Storage, func(a, b Storage) int { return strings.Compare(a.Address, b.Address) })
	return l
}

// Share is the least loaded storage process's mutation rate as a
// fraction of the mean: 1 when writes are even, 0 when a process is idle.
func (l Load) Share() float64 {
	if len(l.Storage) == 0 {
		return 0
	}
	least, total := l.Storage[0].Mutations, 0.0
	for _, s := range l.Storage {
		least = min(least, s.Mutations)
		total += s.Mutations
	}
	if total == 0 {
		return 0
	}
	return least * float64(len(l.Storage)) / total
}

// Gate decides when a cluster under warm-up load is ready to measure.
// Being quiet is not enough: a small database sits on one team of
// storage processes with nothing moving, and adding storage would then
// change nothing. The gate opens once every storage process has taken
// at least a quarter of the mean write rate, with the partition count
// within a tenth of where that began, for three samples in a row.
type Gate struct {
	streak, partitions int
	last               Load
}

const (
	gateShare   = .25
	gateSamples = 3
)

// Observe takes the next sample and reports whether the gate is open.
func (g *Gate) Observe(l Load) bool {
	g.last = l
	drift := l.Partitions - g.partitions
	if l.Share() < gateShare {
		g.streak = 0
	} else if g.streak == 0 || drift*10 > g.partitions || -drift*10 > g.partitions {
		g.streak, g.partitions = 1, l.Partitions
	} else {
		g.streak++
	}
	return g.streak >= gateSamples
}

// String describes the last sample for the run's log.
func (g Gate) String() string {
	return fmt.Sprintf("%d partitions, %d bytes moving, least storage share %.2f over %d processes, %d even samples", g.last.Partitions, g.last.Moving, g.last.Share(), len(g.last.Storage), g.streak)
}
