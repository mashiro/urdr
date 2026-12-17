// Command node supervises one load test host.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/mashiro/urdr/tools/fleet/internal/spec"

	"github.com/mashiro/urdr/tools/fleet/internal/placement"
)

type host struct {
	rank    int
	ips     []string
	stop    time.Time
	cluster string
	cart    *spec.Cart
}

func (n host) endpoint() string { return n.ips[len(n.ips)-1] + ":4317" }
func (n host) ip() string       { return n.ips[n.rank] }
func marker(name string) error  { return os.WriteFile(name, nil, 0600) }
func exists(name string) bool   { _, err := os.Stat(name); return err == nil }
func fdb(ctx context.Context, query string) (string, error) {
	b, e := exec.CommandContext(ctx, "fdbcli", "-C", "/tmp/fdb.cluster", "--timeout", "25", "--exec", query).Output()
	return string(b), e
}
func (n host) admit(ctx context.Context) error {
	var prev placement.Status
	streak := 0
	for range 10 {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(15 * time.Second):
		}
		raw, e := fdb(ctx, "status json")
		if e != nil {
			return e
		}
		if e = os.WriteFile("pre", []byte(raw), 0600); e != nil {
			return e
		}
		s, e := placement.Parse(raw)
		if e != nil || s.Check(n.cluster) != nil {
			streak = 0
			continue
		}
		switch s.Stable(prev, float64(time.Now().Unix())) {
		case 0:
			streak = 0
			continue
		case 1:
			streak = 1
		case 2:
			streak++
		}
		if streak >= 3 {
			return nil
		}
		prev = s
	}
	return errors.New("placement did not stabilize")
}
func (n host) database(g *group) error {
	for port, role := range []string{"transaction", "storage"} {
		addr := fmt.Sprintf("%s:%d", n.ip(), 4500+port)
		args := []string{"./fdbserver", "-C", "/tmp/fdb.cluster", "-p", addr, "-c", role, "-i", fmt.Sprintf("%016x", n.rank+1), "-d", filepath.Join(os.Getenv("HOME"), "data-"+role), "-L", "/tmp", "-m", "2GiB", "-M", "256MB", "--cache-memory", "512MiB", "--knob_min_shard_bytes=1000000", "--knob_max_shard_bytes=4000000", "--knob_shard_bytes_per_sqrt_bytes=30"}
		if err := g.start(role, args); err != nil {
			return err
		}
		if err := ready(g.ctx, addr); err != nil {
			return err
		}
	}
	return nil
}
func (n host) telemetry(role string) []string {
	return []string{"OTEL_SDK_DISABLED=false", "OTEL_EXPORTER_OTLP_PROTOCOL=grpc", "OTEL_EXPORTER_OTLP_ENDPOINT=http://" + n.endpoint(), "OTEL_TRACES_SAMPLER=parentbased_traceidratio", "OTEL_TRACES_SAMPLER_ARG=0.01", "OTEL_METRIC_EXPORT_INTERVAL=5000", "OTEL_LOGS_EXPORTER=none", "OTEL_SERVICE_NAME=urdr-fdb-" + role, fmt.Sprintf("OTEL_RESOURCE_ATTRIBUTES=service.instance.id=%s-%d,urdr.fdb.phase=earlythree", role, n.rank)}
}
func (n host) gateway(g *group) error {
	if err := until(g.ctx, func() bool {
		raw, e := fdb(g.ctx, "status json")
		s, err := placement.Parse(raw)
		return e == nil && err == nil && s.Available && s.Connection == n.cluster
	}); err != nil {
		return err
	}
	addr := n.ip() + ":8401"
	if err := g.start("gateway", n.gatewayArgs(), n.telemetry("gateway")...); err != nil {
		return err
	}
	return ready(g.ctx, "http://"+addr+"/readyz")
}
func (n host) gatewayArgs() []string {
	return []string{"./gateway", "-listen", n.ip() + ":8401", "-domain", "shop", "-source", "shop-1", "-write-slot", strconv.Itoa(n.rank - 3)}
}

func (n host) gatewayRoutes() string {
	return "http://" + n.ips[3] + ":8401,http://" + n.ips[4] + ":8401"
}

func (n host) app(g *group) error {
	ctx := g.ctx
	if err := exec.CommandContext(ctx, "initdb", "--locale=C", "-E", "UTF8", "-U", "postgres", "--auth-local=trust", "--auth-host=reject").Run(); err != nil {
		return err
	}
	if err := g.start("postgres", []string{"postgres", "-k", "/tmp", "-h", ""}); err != nil {
		return err
	}
	if err := until(ctx, func() bool {
		return exec.CommandContext(ctx, "pg_isready", "-q", "-h", "/tmp", "-U", "postgres").Run() == nil
	}); err != nil {
		return err
	}
	for _, ip := range n.ips[:3] {
		for _, port := range []string{":4500", ":4501"} {
			if err := ready(ctx, ip+port); err != nil {
				return err
			}
		}
	}
	reply, err := fdb(ctx, "configure new double ssd logs=3")
	if err != nil || strings.TrimSpace(reply) != "Database created" {
		return fmt.Errorf("configure: %q %v", reply, err)
	}
	if err = exec.CommandContext(ctx, "createdb", "--maintenance-db=postgres", "earlythree").Run(); err != nil {
		return err
	}
	seed, err := os.Create("seed")
	if err != nil {
		return err
	}
	defer func() { _ = seed.Close() }()
	for _, role := range []string{"schema", "seed"} {
		test := "TestSystemHosts"
		if role == "seed" {
			test = "TestCapacityRun"
		}
		cmd := exec.CommandContext(ctx, "./systemtest", "-test.run", "^"+test+"$", "-test.v")
		cmd.Env = append(os.Environ(), "ROLE="+role, "PGDATABASE=earlythree")
		cmd.Stdout, cmd.Stderr = seed, seed
		if err = cmd.Run(); err != nil {
			return err
		}
	}
	if err = n.admit(ctx); err != nil {
		return err
	}
	for _, ip := range n.ips[3:5] {
		if err = ready(ctx, "http://"+ip+":8401/readyz"); err != nil {
			return err
		}
	}
	for _, role := range []string{"writer", "subscriber"} {
		addr := "127.0.0.1:8600"
		if role == "writer" {
			addr = n.ip() + ":8080"
		}
		args := []string{"./systemtest", "-test.run", "^TestSystemRole$", "-test.v", "-test.timeout=24m"}
		env := append(n.telemetry(role), "PGDATABASE=earlythree", "ROLE="+role, "ADDR="+addr, "SYSTEM_URL="+n.gatewayRoutes())
		if err = g.start(role, args, env...); err != nil {
			return err
		}
		if role == "writer" {
			addr = "http://" + addr + "/readyz"
		}
		if err = ready(ctx, addr); err != nil {
			return err
		}
	}
	log, err := os.Create("driver")
	if err != nil {
		return err
	}
	defer func() { _ = log.Close() }()
	owners := strings.Join(n.ips[:3], ":4501,") + ":4501"
	cmd := exec.CommandContext(ctx, "./systemtest", "-test.run", "^TestCapacityRun$", "-test.v", "-test.timeout=22m")
	cmd.Stdout, cmd.Stderr = log, log
	cmd.Env = append(os.Environ(), n.telemetry("drive")...)
	cmd.Env = append(cmd.Env, "ROLE=capacity", "PGDATABASE=earlythree", "SYSTEM_TRIAL=earlythree", "SYSTEM_RATES=512,640,768,896,1024,1280", "SYSTEM_STORAGE="+owners, "AUDIT_ADDR="+n.ip()+":8700", "GENERATOR_IP="+n.ips[6])
	if err = cmd.Run(); err != nil {
		return err
	}
	return marker("complete")
}
func (n host) work(ctx context.Context) (err error) {
	g := newGroup(ctx)
	defer func() { err = errors.Join(err, g.stop()) }()
	if n.cart != nil {
		if err = n.standard(g); err != nil {
			return err
		}
	} else {
		if err = os.WriteFile("/tmp/fdb.cluster", []byte(n.cluster+"\n"), 0600); err != nil {
			return err
		}
		if err = os.WriteFile("ready", []byte(n.cluster), 0600); err != nil {
			return err
		}
		switch n.rank {
		case 0, 1, 2:
			err = n.database(g)
		case 3, 4:
			err = n.gateway(g)
		case 5:
			err = n.app(g)
		case 6:
			err = n.generate(g.ctx)
		}
		if err != nil {
			return err
		}
	}
	err = until(g.ctx, func() bool { return exists("finish") })
	if err == context.Canceled && exists("finish") {
		return nil
	}
	return err
}
func (n host) run(ctx context.Context) (err error) {
	if exists("ready") || exists("finish") || exists("otelop.duckdb") {
		return errors.New("stale run")
	}
	enabled := n.cart == nil || n.cart.Otelop.Count == 1
	receive := enabled && n.rank == len(n.ips)-1
	receiver := newGroup(ctx)
	defer func() { err = errors.Join(err, receiver.stop()) }()
	if receive {
		if err = receiver.start("otelop", []string{"otelop", "start", "--foreground", "--http", "127.0.0.1:4319", "--otlp-grpc", n.endpoint(), "--otlp-http", "127.0.0.1:4318", "--storage-path", "otelop.duckdb", "--storage-memory-limit", "2GB"}); err != nil {
			return err
		}
	}
	if enabled {
		if err = ready(receiver.ctx, n.endpoint()); err != nil {
			return err
		}
	}
	collector := newGroup(receiver.ctx)
	defer func() { err = errors.Join(err, collector.stop()) }()
	if enabled {
		name := fmt.Sprintf("fdb-%d", n.rank)
		role := "fdb"
		if n.cart != nil {
			name = n.cart.Name(n.rank)
			role, _, _ = strings.Cut(name, "-")
		}
		if err = collector.start("collector", []string{"./otelcol", "--config=collector.yaml"}, "HOST_OTLP="+n.endpoint(), "OTEL_RESOURCE_ATTRIBUTES=service.name=urdr-host,service.instance.id="+name+",host.name="+name+",urdr.load.role="+role); err != nil {
			return err
		}
	}
	work, cancel := context.WithCancel(collector.ctx)
	defer cancel()
	go sample(work)
	go func() {
		if until(work, func() bool { return exists("finish") }) == nil {
			cancel()
		}
	}()
	err = n.work(work)

	if err != nil {
		_ = marker("failed")
	}
	if e := collector.stop(); e != nil {
		return errors.Join(err, e)
	}
	if e := marker("drained"); e != nil {
		return errors.Join(err, e)
	}
	if receive {
		if e := until(receiver.ctx, func() bool { return exists("seal") }); e != nil {
			return errors.Join(err, e)
		}
		if e := receiver.stop(); e != nil {
			return errors.Join(err, e)
		}
		if e := marker("done"); e != nil {
			return errors.Join(err, e)
		}
	}
	return err
}
func launch() error {
	if len(os.Args) == 2 && os.Args[1] == "export" {
		return export()
	}
	var cart *spec.Cart
	size := 7
	if exists("cart.json") {
		b, e := os.ReadFile("cart.json")
		if e != nil || json.Unmarshal(b, &cart) != nil || cart == nil || cart.Validate() != nil {
			return errors.New("invalid cart")
		}
		size = len(cart.Types())
	}
	if len(os.Args) != 3+size {
		return errors.New("expected rank, stop and one address per host")
	}
	rank, e := strconv.Atoi(os.Args[1])
	if e != nil || rank < 0 || rank >= size {
		return errors.New("rank")
	}
	stop, e := strconv.ParseInt(os.Args[2], 10, 64)
	if e != nil || time.Now().Unix() >= stop-180 {
		return errors.New("expired")
	}
	ips := os.Args[3:]
	seen := map[string]bool{}
	for _, ip := range ips {
		addr, e := netip.ParseAddr(ip)
		if e != nil || !addr.Is4() || seen[ip] {
			return errors.New("invalid peers")
		}
		seen[ip] = true
	}
	n := host{rank, ips, time.Unix(stop, 0), "trial:earlythree" + os.Args[2] + "@" + strings.Join(ips[:3], ":4500,") + ":4500", cart}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer cancel()
	ctx, end := context.WithDeadline(ctx, n.stop)
	defer end()
	return n.run(ctx)
}
func main() {
	if err := launch(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
