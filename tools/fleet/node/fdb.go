package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mashiro/urdr/tools/fleet/internal/cluster"
	"github.com/mashiro/urdr/tools/fleet/internal/drive"
)

// The driver host conducts the stages and every other host follows the
// state it publishes: which cluster exists and whether the stage's Apps
// and subscriber serve. A follower runs exactly the processes its role
// has in that state, so no host waits on a fixed position or timing.
const (
	conductPort   = 17654
	appPort       = 8401
	subscribePort = 8080
	sqlPort       = 55432
)

type desired struct {
	Stage   int
	Cluster string // connection string, or empty before and after the stages
	Serving bool
}

// unit is one process a follower runs.
type unit struct {
	name      string
	args, env []string
}

// clusterName is the description and ID of a connection string joined.
func clusterName(connection string) string {
	name, _, _ := strings.Cut(connection, "@")
	return strings.ReplaceAll(name, "trial:", "")
}

func (n host) clusterFile(connection string) string {
	return filepath.Join(n.dir, clusterName(connection)+".cluster")
}

func (n host) telemetry(service string) []string {
	env := []string{"OTEL_SDK_DISABLED=false", "OTEL_EXPORTER_OTLP_PROTOCOL=grpc", "OTEL_EXPORTER_OTLP_ENDPOINT=http://" + n.endpoint(), "OTEL_TRACES_SAMPLER=parentbased_traceidratio", "OTEL_METRIC_EXPORT_INTERVAL=5000", "OTEL_LOGS_EXPORTER=none", "OTEL_SERVICE_NAME=" + service, "OTEL_RESOURCE_ATTRIBUTES=service.instance.id=" + n.layout.Name(n.rank)}
	if n.fdb != nil {
		// Windows are short: export every second of the client's busyness.
		env = append(env, "OTEL_TRACES_SAMPLER_ARG="+strconv.FormatFloat(n.fdb.Sample, 'g', -1, 64), "OTEL_METRIC_EXPORT_INTERVAL=1000")
	}
	return env
}

// units returns the processes this host runs in the desired state and a
// key that changes when they have to be replaced.
func (n host) units(d desired) (string, []unit) {
	f := n.fdb
	if d.Cluster == "" {
		return "", nil
	}
	file := n.clusterFile(d.Cluster)
	workload := func(role string, port int) []string {
		args := []string{"./fdbload", role, "-cluster", file, "-listen", fmt.Sprintf("%s:%d", n.ip(), port)}
		return withClaims(args, f.Stages[d.Stage].Claimants)
	}
	switch f.Role(n.rank) {
	case "log", "storage":
		var list []unit
		for _, p := range f.Processes(n.rank, d.Stage) {
			addr := fmt.Sprintf("%s:%d", n.ip(), p.Port)
			// The address keeps hosts apart when they share a file system.
			data := filepath.Join(f.DataDir, clusterName(d.Cluster), addr)
			list = append(list, unit{name: fmt.Sprintf("fdb-%s-%d", p.Class, p.Port), args: []string{"./fdbserver", "-C", file, "-p", addr, "-c", p.Class, "-i", fmt.Sprintf("%016x", n.rank+1), "-d", data, "-L", filepath.Join(f.DataDir, "log")}})
		}
		if len(list) == 0 {
			return "", nil
		}
		return d.Cluster, list
	case "app":
		if !d.Serving || !slices.Contains(f.Apps(d.Stage), n.rank) {
			return "", nil
		}
		return fmt.Sprintf("%s/%d", d.Cluster, d.Stage), []unit{{name: "app", args: workload("app", appPort), env: n.telemetry("urdr-fdb-app")}}
	case "sql":
		if !d.Serving {
			return "", nil
		}
		env := append(n.telemetry("urdr-fdb-subscriber"), "PGPORT="+strconv.Itoa(sqlPort), "PGDATABASE="+strings.ToLower(clusterName(d.Cluster)))
		return fmt.Sprintf("%s/%d", d.Cluster, d.Stage), []unit{{name: "subscriber", args: workload("subscribe", subscribePort), env: env}}
	}
	return "", nil
}

// prepare does what a host's units need once per cluster: the cluster
// file, the data directories and the receipts database.
func (n host) prepare(ctx context.Context, d desired, list []unit) error {
	file := n.clusterFile(d.Cluster)
	if !exists(file) {
		if err := os.WriteFile(file, []byte(d.Cluster+"\n"), 0600); err != nil {
			return err
		}
	}
	switch n.fdb.Role(n.rank) {
	case "log", "storage":
		for _, u := range list {
			for i, arg := range u.args {
				if arg == "-d" || arg == "-L" {
					if err := os.MkdirAll(u.args[i+1], 0700); err != nil {
						return err
					}
				}
			}
		}
	case "sql":
		name := strings.ToLower(clusterName(d.Cluster))
		if exists("db-" + name) {
			return nil
		}
		port := strconv.Itoa(sqlPort)
		if out, err := exec.CommandContext(ctx, "createdb", "-p", port, name).CombinedOutput(); err != nil {
			return fmt.Errorf("createdb: %s %w", out, err)
		}
		schema := exec.CommandContext(ctx, "./fdbload", "schema")
		schema.Env = append(os.Environ(), "PGPORT="+port, "PGDATABASE="+name)
		if out, err := schema.CombinedOutput(); err != nil {
			return fmt.Errorf("schema: %s %w", out, err)
		}
		return marker("db-" + name)
	}
	return nil
}

// follow keeps this host's processes in step with the conductor until
// the run ends. A process that exits on its own fails the host.
func (n host) follow(ctx context.Context) (err error) {
	url := fmt.Sprintf("http://%s:%d/desired", n.ips[n.fdb.Rank("driver")], conductPort)
	client := http.Client{Timeout: 2 * time.Second}
	var running *group
	defer func() {
		if running != nil {
			err = errors.Join(err, running.stop())
		}
	}()
	key := ""
	for {
		if running != nil {
			if cause := context.Cause(running.ctx); cause != nil && ctx.Err() == nil {
				return cause
			}
		}
		var d desired
		resp, e := client.Get(url)
		if e == nil {
			e = json.NewDecoder(resp.Body).Decode(&d)
			_ = resp.Body.Close()
		}
		// Without word from the conductor, carry on as before.
		if e == nil {
			want, list := n.units(d)
			if want != key {
				if running != nil {
					if err = running.stop(); err != nil {
						return err
					}
					running = nil
				}
				key = want
				if len(list) > 0 {
					if err = n.prepare(ctx, d, list); err != nil {
						return err
					}
					running = newGroup(ctx)
					for _, u := range list {
						if err = running.start(u.name+"-"+clusterName(d.Cluster)+"-"+strconv.Itoa(d.Stage), u.args, u.env...); err != nil {
							return err
						}
					}
				}
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (n host) driveArgs(stage, base int) []string {
	f := n.fdb
	s := f.Stages[stage]
	var apps, rates []string
	for _, rank := range f.Apps(stage) {
		apps = append(apps, fmt.Sprintf("%s:%d", n.ips[rank], appPort))
	}
	for _, r := range s.Rates {
		rates = append(rates, strconv.Itoa(r))
	}
	args := []string{"./fdbload", "drive", "-cluster", n.clusterFile(f.Cluster(stage, n.stopUnix, n.ips)), "-stage", s.Name, "-apps", strings.Join(apps, ","), "-rates", strings.Join(rates, ","), "-status", "status",
		"-lanes", strconv.Itoa(s.Lanes), "-window", f.Window, "-settle", f.SettleLimit().String(), "-drain", f.DrainLimit().String(), "-warm", strconv.Itoa(s.Rates[0])}
	args = withClaims(args, s.Claimants)
	if s.Carts > 0 {
		args = append(args, "-carts", strconv.Itoa(s.Carts))
	}
	if s.Reuse {
		return append(args, "-base", strconv.Itoa(base))
	}
	return append(args, "-seed", strconv.Itoa(f.Seed))
}

func withClaims(args []string, n int) []string {
	if n > 0 {
		return append(args, "-claimants", strconv.Itoa(n))
	}
	return args
}
func (n host) driveEnv(stage int, password string) []string {
	name := strings.ToLower(clusterName(n.fdb.Cluster(stage, n.stopUnix, n.ips)))
	return append(n.telemetry("urdr-fdb-driver"), "PGHOST="+n.ips[n.fdb.Rank("sql")], "PGPORT="+strconv.Itoa(sqlPort), "PGUSER=postgres", "PGPASSWORD="+password, "PGDATABASE="+name)
}

// next reads how many carts a stage left on its cluster.
func next(log, stage string) (int, error) {
	for _, line := range strings.Split(log, "\n") {
		if rest, ok := strings.CutPrefix(line, "NEXT "+stage+" "); ok {
			return strconv.Atoi(rest)
		}
	}
	return 0, fmt.Errorf("stage %s reported no cart count", stage)
}

func (n host) fdbcli(ctx context.Context, stage int, query string) (string, error) {
	file := n.clusterFile(n.fdb.Cluster(stage, n.stopUnix, n.ips))
	b, err := exec.CommandContext(ctx, "fdbcli", "-C", file, "--timeout", "30", "--exec", query).CombinedOutput()
	return string(b), err
}

// recruited waits until the cluster has what the stage asked for and
// keeps the last status it saw. A stage that never gets its roles must
// not be measured.
func (n host) recruited(ctx context.Context, stage int) error {
	f := n.fdb
	s := f.Stages[stage]
	want := cluster.Expect{Cluster: f.Cluster(stage, n.stopUnix, n.ips), Redundancy: f.Redundancy, Engine: f.Engine, Classes: f.Classes(stage, n.ips), Logs: s.Logs, CommitProxies: s.CommitProxies, GRVProxies: s.GRVProxies, Resolvers: s.Resolvers}
	var last error
	deadline := time.Now().Add(150 * time.Second)
	for time.Now().Before(deadline) {
		raw, err := n.fdbcli(ctx, stage, "status json")
		if err == nil {
			if err = os.WriteFile("pre-"+s.Name+".json", []byte(raw), 0600); err != nil {
				return err
			}
			var status cluster.Status
			if status, err = cluster.Parse(raw); err == nil {
				err = status.Check(want)
			}
		}
		if last = err; last == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(3 * time.Second):
		}
	}
	return fmt.Errorf("stage %s: %w", s.Name, last)
}

// conduct runs the stages in order from the driver host.
func (n host) conduct(ctx context.Context) error {
	f := n.fdb
	password, err := os.ReadFile("password")
	if err != nil {
		return err
	}
	if err = os.MkdirAll("status", 0700); err != nil {
		return err
	}
	var mu sync.Mutex
	var state desired
	publish := func(d desired) { mu.Lock(); state = d; mu.Unlock() }
	mux := http.NewServeMux()
	mux.HandleFunc("GET /desired", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		_ = json.NewEncoder(w).Encode(state)
	})
	ln, err := net.Listen("tcp4", fmt.Sprintf("%s:%d", n.ip(), conductPort))
	if err != nil {
		return err
	}
	server := &http.Server{Handler: mux}
	go func() { _ = server.Serve(ln) }()
	defer func() { _ = server.Close() }()

	log, err := os.OpenFile("driver", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer func() { _ = log.Close() }()
	c := conductor{host: n, log: log, publish: publish, password: strings.TrimSpace(string(password))}
	broken := false
	for i, s := range f.Stages {
		// One stage's failure costs that stage and those that reuse its
		// cluster. A later new cluster is measured all the same.
		var failure error
		if s.Reuse && broken {
			failure = errors.New("skipped: an earlier stage on its cluster failed")
		} else {
			failure = c.stage(ctx, i)
			broken = failure != nil
		}
		if err = context.Cause(ctx); err != nil {
			return err
		}
		if failure != nil {
			drive.Emit(log, "FAILED", s.Name, failure.Error())
		}
		publish(desired{Stage: i, Cluster: f.Cluster(i, n.stopUnix, n.ips)})
		// Give the Apps and the subscriber time to leave the cluster.
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(3 * time.Second):
		}
	}
	publish(desired{Stage: len(f.Stages) - 1})
	return marker("complete")
}

// conductor runs stages for the driver host.
type conductor struct {
	host
	log      io.Writer
	publish  func(desired)
	password string
	// base is how many carts the cluster of the last stage holds.
	base int
}

func (c *conductor) note(stage, text string) {
	_, _ = fmt.Fprintln(c.log, "STEP", stage, time.Now().UnixMilli(), text)
}

// stage brings up one stage, runs its load and leaves its processes to
// the next state the caller publishes.
func (c *conductor) stage(ctx context.Context, i int) error {
	f, s := c.fdb, c.fdb.Stages[i]
	d := desired{Stage: i, Cluster: f.Cluster(i, c.stopUnix, c.ips)}
	if file := c.clusterFile(d.Cluster); !exists(file) {
		if err := os.WriteFile(file, []byte(d.Cluster+"\n"), 0600); err != nil {
			return err
		}
	}
	c.publish(d)
	c.note(s.Name, "servers")
	starting, started := context.WithTimeout(ctx, time.Minute)
	defer started()
	for addr := range f.Classes(i, c.ips) {
		if err := ready(starting, addr); err != nil {
			return fmt.Errorf("%s: %w", addr, err)
		}
	}
	reply, err := c.fdbcli(ctx, i, f.Configure(i))
	if err != nil || !strings.Contains(reply, "Database created") && !strings.Contains(reply, "Configuration changed") {
		return fmt.Errorf("configure: %q %v", reply, err)
	}
	c.note(s.Name, "configured")
	if err = c.recruited(ctx, i); err != nil {
		return err
	}
	d.Serving = true
	c.publish(d)
	c.note(s.Name, "recruited")
	serving, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for _, rank := range f.Apps(i) {
		if err = ready(serving, fmt.Sprintf("http://%s:%d/readyz", c.ips[rank], appPort)); err != nil {
			return fmt.Errorf("%s: %w", f.Name(rank), err)
		}
	}
	if err = ready(serving, fmt.Sprintf("http://%s:%d/readyz", c.ips[f.Rank("sql")], subscribePort)); err != nil {
		return fmt.Errorf("subscriber: %w", err)
	}
	c.note(s.Name, "serving")
	args := c.driveArgs(i, c.base)
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.Env = append(os.Environ(), c.driveEnv(i, c.password)...)
	var out strings.Builder
	cmd.Stdout, cmd.Stderr = io.MultiWriter(c.log, &out), c.log
	if err = cmd.Run(); err != nil {
		return fmt.Errorf("driver: %w", err)
	}
	if c.base, err = next(out.String(), s.Name); err != nil {
		return err
	}
	c.note(s.Name, "measured")
	return nil
}
