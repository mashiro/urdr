// Command node supervises one load test host.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/mashiro/urdr/tools/fleet/internal/spec"
)

// host is one rank of a run. Exactly one of cart and fdb is set, and
// layout is the same value seen through what both workloads share.
type host struct {
	rank     int
	ips      []string
	stopUnix int64
	dir      string
	layout   spec.Layout
	cart     *spec.Cart
	fdb      *spec.FDB
}

// endpoint is where every host sends telemetry.
func (n host) endpoint() string {
	rank, _ := n.layout.Receiver()
	return n.ips[rank] + ":4317"
}
func (n host) ip() string      { return n.ips[n.rank] }
func marker(name string) error { return os.WriteFile(name, nil, 0600) }
func exists(name string) bool  { _, err := os.Stat(name); return err == nil }

// work runs this host's role until the controller asks it to finish.
func (n host) work(ctx context.Context) (err error) {
	g := newGroup(ctx)
	defer func() { err = errors.Join(err, g.stop()) }()
	if err = os.WriteFile("ready", []byte(strconv.FormatInt(n.stopUnix, 10)), 0600); err != nil {
		return err
	}
	switch {
	case n.cart != nil:
		err = n.standard(g)
	case n.fdb.Role(n.rank) == "driver":
		err = n.conduct(g.ctx)
	default:
		if n.fdb.Role(n.rank) == "sql" {
			if err = n.postgres(g, 100); err != nil {
				return err
			}
		}
		err = n.follow(g.ctx)
	}
	if err != nil {
		return err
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
	sink, enabled := n.layout.Receiver()
	receive := enabled && n.rank == sink
	receiver := newGroup(ctx)
	// Killing the receiver leaves a database nobody can accept. Closing
	// a large one takes a while, and the controller waits two minutes.
	receiver.grace = 100 * time.Second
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
		name, role := n.layout.Name(n.rank), spec.RoleOf(n.layout, n.rank)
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
	dir, err := os.Getwd()
	if err != nil {
		return err
	}
	n := host{dir: dir}
	for name, into := range map[string]any{"cart.json": &n.cart, "fdb.json": &n.fdb} {
		b, e := os.ReadFile(name)
		if os.IsNotExist(e) {
			continue
		}
		if e != nil || json.Unmarshal(b, into) != nil {
			return fmt.Errorf("invalid %s", name)
		}
	}
	switch {
	case n.cart != nil && n.fdb == nil:
		n.layout = *n.cart
	case n.fdb != nil && n.cart == nil:
		n.layout = *n.fdb
	default:
		return errors.New("expected one workload file")
	}
	if err = n.layout.Validate(); err != nil {
		return err
	}
	size := len(n.layout.Types())
	if len(os.Args) != 3+size {
		return errors.New("expected rank, stop and one address per host")
	}
	if n.rank, err = strconv.Atoi(os.Args[1]); err != nil || n.rank < 0 || n.rank >= size {
		return errors.New("rank")
	}
	if n.stopUnix, err = strconv.ParseInt(os.Args[2], 10, 64); err != nil || time.Now().Unix() >= n.stopUnix-180 {
		return errors.New("expired")
	}
	n.ips = os.Args[3:]
	seen := map[string]bool{}
	for _, ip := range n.ips {
		addr, e := netip.ParseAddr(ip)
		if e != nil || !addr.Is4() || seen[ip] {
			return errors.New("invalid peers")
		}
		seen[ip] = true
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer cancel()
	ctx, end := context.WithDeadline(ctx, time.Unix(n.stopUnix, 0))
	defer end()
	return n.run(ctx)
}
func main() {
	if err := launch(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
