package spec

import (
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/mashiro/urdr/tools/fleet/internal/drive"
)

// Hosts is a group of identical FoundationDB hosts and the fdbserver
// processes of each class that every host in the group runs.
type Hosts struct {
	Count                           int
	Type                            string
	Transaction, Stateless, Storage int `json:",omitempty"`
}

// Stage is one measured configuration. A stage starts a new cluster
// unless Reuse keeps the previous stage's cluster and only changes the
// recruited role counts.
type Stage struct {
	Name                                       string
	Reuse                                      bool `json:",omitempty"`
	Storage, App                               int
	Logs, CommitProxies, GRVProxies, Resolvers int
	Lanes                                      int
	Carts, Claimants                           int `json:",omitempty"`
	Rates                                      []int
}

// FDB describes the FoundationDB AddItem workload: the hosts, the
// processes on them, and the stages to measure. Telemetry names the
// role whose single host also runs the otelop receiver.
type FDB struct {
	Log, Storage       Hosts
	App, Driver, SQL   Role
	Ports              []int
	Redundancy, Engine string
	Telemetry          string
	Stages             []Stage
	Seed               int
	// DataDir is where FoundationDB hosts keep their data: the mount
	// point of the instance store.
	DataDir                         string
	Window, Settle, Drain, Deadline string
	Sample                          float64
}

// Process is one fdbserver on a host.
type Process struct {
	Class string
	Port  int
}

// The work besides the stages: launch and install before, capture and
// teardown after, and seeding and role changes within each stage.
const (
	fdbSetup    = 12 * time.Minute
	fdbTeardown = 8 * time.Minute
	fdbStage    = 2 * time.Minute
	fdbGap      = 10 * time.Second
)

var fdbMachine = regexp.MustCompile(`^[cmri][4-9](a|i|id|i-flex)?\.(large|[0-9]*xlarge)$`)

func (f FDB) roles() []Role {
	return []Role{{f.Log.Count, f.Log.Type}, {f.Storage.Count, f.Storage.Type}, f.App, f.Driver, f.SQL}
}

func (f FDB) base(group int) (rank int) {
	for _, r := range f.roles()[:group] {
		rank += r.Count
	}
	return rank
}

func (h Hosts) processes() int { return h.Transaction + h.Stateless + h.Storage }

// redundancy returns the hosts that must hold a copy.
func (f FDB) copies() int {
	switch f.Redundancy {
	case "double":
		return 2
	case "triple":
		return 3
	}
	return 0
}

func duration(s string) time.Duration {
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0
	}
	return d
}

// Limit is the time from the first request to forced termination.
func (f FDB) Limit() time.Duration { return duration(f.Deadline) }

// SettleLimit bounds the wait for data distribution before a stage's load.
func (f FDB) SettleLimit() time.Duration { return duration(f.Settle) }

// DrainLimit bounds the waits for the subscriber over one stage.
func (f FDB) DrainLimit() time.Duration { return duration(f.Drain) }

// Work estimates the whole run including launch and teardown.
func (f FDB) Work() time.Duration {
	total := fdbSetup + fdbTeardown
	for _, s := range f.Stages {
		total += fdbStage + f.SettleLimit() + f.DrainLimit() + time.Duration(len(s.Rates))*(duration(f.Window)+fdbGap)
	}
	return total
}

func (f FDB) Validate() error {
	for _, r := range f.roles() {
		if r.Count < 0 || r.Count > 1000 || !fdbMachine.MatchString(r.Type) {
			return fmt.Errorf("invalid count or x86 instance type %v", r)
		}
	}
	if f.Log.Count < 3 || f.Log.Storage != 0 || f.Log.Transaction < 1 || f.Log.Stateless < 1 {
		return errors.New("three or more log hosts must run transaction and stateless processes only")
	}
	if f.Storage.Transaction != 0 || f.Storage.Stateless != 0 || f.Storage.Storage < 1 {
		return errors.New("storage hosts must run storage processes only")
	}
	if f.App.Count < 1 || f.Driver.Count != 1 || f.SQL.Count != 1 {
		return errors.New("expected Apps, one driver and one SQL host")
	}
	if !slices.Contains([]string{"driver", "sql"}, f.Telemetry) {
		return errors.New("telemetry must name the driver or sql role")
	}
	ports := slices.Clone(f.Ports)
	slices.Sort(ports)
	if len(slices.Compact(ports)) != len(f.Ports) || len(ports) == 0 || ports[0] < 1024 || ports[len(ports)-1] > 65535 ||
		f.Log.processes() > len(ports) || f.Storage.processes() > len(ports) {
		return errors.New("each process on a host needs its own port")
	}
	if f.copies() == 0 || !slices.Contains([]string{"ssd", "ssd-redwood-v1", "ssd-rocksdb-v1", "memory"}, f.Engine) {
		return errors.New("invalid redundancy or storage engine")
	}
	if f.Seed < 1 || duration(f.Window) < time.Second || f.SettleLimit() <= 0 || f.DrainLimit() <= 0 || !filepath.IsAbs(f.DataDir) || f.Sample <= 0 || f.Sample > 1 {
		return errors.New("invalid seed, window, settle or drain limit, data directory or sample ratio")
	}
	if len(f.Stages) == 0 || f.Stages[0].Reuse {
		return errors.New("the first stage needs a new cluster")
	}
	seen := map[string]bool{}
	for i, s := range f.Stages {
		if !regexp.MustCompile("^[A-Z]$").MatchString(s.Name) || seen[s.Name] {
			return fmt.Errorf("stage %d needs a unique capital letter", i)
		}
		seen[s.Name] = true
		if s.Storage < f.copies() || s.Storage > f.Storage.Count || s.App < 1 || s.App > f.App.Count {
			return fmt.Errorf("stage %s uses unavailable hosts", s.Name)
		}
		if s.Reuse && s.Storage != f.Stages[i-1].Storage {
			return fmt.Errorf("stage %s reuses a cluster with different storage hosts", s.Name)
		}
		// Release defaults are three logs and commit proxies and one GRV
		// proxy and resolver. The cluster controller and master also need
		// a stateless process each.
		if s.Logs < 3 || s.CommitProxies < 3 || s.GRVProxies < 1 || s.Resolvers < 1 ||
			s.Logs > f.Log.Count*f.Log.Transaction ||
			s.CommitProxies+s.GRVProxies+s.Resolvers+2 > f.Log.Count*f.Log.Stateless {
			return fmt.Errorf("stage %s recruits roles below the defaults or beyond its processes", s.Name)
		}
		if s.Claimants < 0 || s.Claimants > drive.Space || s.Claimants > 0 && (s.Carts != 0 || s.Reuse || i+1 < len(f.Stages) && f.Stages[i+1].Reuse) {
			return fmt.Errorf("stage %s needs a separate cluster and distinct claimants", s.Name)
		}
		if s.Carts < 0 || s.Carts > drive.Space {
			return fmt.Errorf("invalid cart count in stage %s", s.Name)
		}
		if s.Lanes < 1 || len(s.Rates) == 0 || s.Rates[0] < 1 || !slices.IsSorted(s.Rates) || len(slices.Compact(slices.Clone(s.Rates))) != len(s.Rates) {
			return fmt.Errorf("stage %s needs lanes and ascending rates", s.Name)
		}
	}
	if f.Limit() <= 0 || f.Limit() > time.Hour || f.Work() > f.Limit() {
		return fmt.Errorf("the run needs %v within a deadline of at most one hour", f.Work())
	}
	return nil
}

// Types lists one instance type per rank.
func (f FDB) Types() []string {
	var result []string
	for _, r := range f.roles() {
		for range r.Count {
			result = append(result, r.Type)
		}
	}
	return result
}

// Name returns the role and index of a rank, such as storage-1.
func (f FDB) Name(rank int) string {
	for j, r := range f.roles() {
		if rank < r.Count {
			return fmt.Sprintf("%s-%d", []string{"log", "storage", "app", "driver", "sql"}[j], rank)
		}
		rank -= r.Count
	}
	panic("invalid rank")
}

// Processes lists the fdbserver processes a rank runs in a stage.
// Storage hosts beyond the stage's count and all other roles run none.
func (f FDB) Processes(rank, stage int) []Process {
	var h Hosts
	switch {
	case rank < f.Log.Count:
		h = f.Log
	case rank < f.Log.Count+f.Stages[stage].Storage:
		h = f.Storage
	default:
		return nil
	}
	var result []Process
	for class, n := range map[string]int{"transaction": h.Transaction, "stateless": h.Stateless, "storage": h.Storage} {
		for range n {
			result = append(result, Process{Class: class})
		}
	}
	order := []string{"transaction", "stateless", "storage"}
	slices.SortStableFunc(result, func(a, b Process) int { return slices.Index(order, a.Class) - slices.Index(order, b.Class) })
	for i := range result {
		result[i].Port = f.Ports[i]
	}
	return result
}

// Receiver returns the rank that runs the otelop receiver.
func (f FDB) Receiver() (int, bool) {
	return f.Rank(f.Telemetry), true
}

// Role returns the role of a rank without its index.
func (f FDB) Role(rank int) string {
	role, _, _ := strings.Cut(f.Name(rank), "-")
	return role
}

// Created returns the stage that created the cluster a stage runs on.
func (f FDB) Created(stage int) int {
	for f.Stages[stage].Reuse {
		stage--
	}
	return stage
}

// Cluster returns the connection string of a stage's cluster. The run
// identifies its clusters by its deadline.
func (f FDB) Cluster(stage int, stop int64, ips []string) string {
	var coordinators []string
	for _, rank := range f.Coordinators() {
		coordinators = append(coordinators, fmt.Sprintf("%s:%d", ips[rank], f.Ports[0]))
	}
	return fmt.Sprintf("trial:%s%d@%s", f.Stages[f.Created(stage)].Name, stop, strings.Join(coordinators, ","))
}

// Classes returns the process class at every address of a stage.
func (f FDB) Classes(stage int, ips []string) map[string]string {
	classes := map[string]string{}
	for rank := range f.Types() {
		for _, p := range f.Processes(rank, stage) {
			classes[fmt.Sprintf("%s:%d", ips[rank], p.Port)] = p.Class
		}
	}
	return classes
}

// Rank returns the first rank of a role, or -1.
func (f FDB) Rank(role string) int {
	i := slices.Index([]string{"log", "storage", "app", "driver", "sql"}, role)
	if i < 0 {
		return -1
	}
	return f.base(i)
}

// Coordinators returns the ranks whose first process coordinates.
func (f FDB) Coordinators() []int { return []int{0, 1, 2} }

// Configure returns the fdbcli command that sets a stage's role counts.
func (f FDB) Configure(stage int) string {
	s := f.Stages[stage]
	target := "configure"
	if !s.Reuse {
		target += " new " + f.Redundancy + " " + f.Engine
	}
	return fmt.Sprintf("%s logs=%d commit_proxies=%d grv_proxies=%d resolvers=%d", target, s.Logs, s.CommitProxies, s.GRVProxies, s.Resolvers)
}

// Apps returns the ranks that serve a stage.
func (f FDB) Apps(stage int) []int {
	var result []int
	for i := range f.Stages[stage].App {
		result = append(result, f.base(2)+i)
	}
	return result
}
