//go:build fdb

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mashiro/urdr/internal/fdbcell"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	rpc "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1/loadv1connect"
	"github.com/mashiro/urdr/tools/fleet/internal/cluster"
	"github.com/mashiro/urdr/tools/fleet/internal/drive"
)

// progress is the store's own count of committed and acknowledged events.
type progress interface {
	Progress(string) (uint64, uint64, error)
	Audit(context.Context) error
}

// driver sends AddItem commands for new carts to the Apps. Each stage
// of a run is one invocation.
type driver struct {
	stage, apps, rates, status, fdbcli string
	lanes, seed, base, warm            int
	window, settle, drain, chunk       time.Duration

	clients []rpc.LoadServiceClient
	store   progress
	// sent holds every answered command of the cluster's run so far.
	sent map[string]string
	next int
	out  io.Writer
}

func (d *driver) flags(f *flag.FlagSet) {
	f.StringVar(&d.stage, "stage", "", "stage name for the output")
	f.StringVar(&d.apps, "apps", "", "comma-separated App addresses")
	f.StringVar(&d.rates, "rates", "", "comma-separated commands per second, one window each")
	f.StringVar(&d.status, "status", "", "directory for cluster status samples")
	f.StringVar(&d.fdbcli, "fdbcli", "fdbcli", "fdbcli executable")
	f.IntVar(&d.lanes, "lanes", 0, "commands in flight at most")
	f.IntVar(&d.seed, "seed", 0, "carts to create first on a new cluster")
	f.IntVar(&d.base, "base", 0, "carts earlier stages created on this cluster")
	f.IntVar(&d.warm, "warm", 0, "commands per second while storage spreads")
	f.DurationVar(&d.window, "window", 0, "length of each measured window")
	f.DurationVar(&d.settle, "settle", 0, "longest warm-up")
	f.DurationVar(&d.drain, "drain", 0, "longest wait for the subscriber after a window")
	f.DurationVar(&d.chunk, "chunk", 10*time.Second, "warm-up load between status samples")
}

// emit prints one result line: a tag, the stage and a JSON document.
func (d *driver) emit(tag string, value any) {
	b, _ := json.Marshal(value)
	_, _ = fmt.Fprintln(d.out, tag, d.stage, string(b))
}

func (d *driver) add(ctx context.Context, i int, id string) (string, error) {
	r, err := d.clients[i].AddItem(ctx, load.AddItemRequest_builder{CartId: id, CommandId: "once", Sku: "sku", Quantity: 2}.Build())
	if err != nil {
		return "", err
	}
	if r.GetVersion() != 1 || r.GetToken() == "" {
		return "", fmt.Errorf("unexpected result version %d", r.GetVersion())
	}
	return r.GetToken(), nil
}

// send schedules count new carts at the rate and sends each when it is
// due and a lane is free. Commands still unsent when the window ends
// are skipped. A zero window sends them all.
func (d *driver) send(ctx context.Context, rate, count int, window time.Duration) ([]drive.Slot, time.Time) {
	slots := make([]drive.Slot, count)
	for i := range slots {
		slots[i].ID = drive.ID(d.next + i)
		slots[i].Due = drive.Arrival(i, rate)
	}
	d.next += count
	var lanes sync.WaitGroup
	start := time.Now()
	for lane := range d.lanes {
		lanes.Go(func() {
			for i := lane; i < len(slots); i += d.lanes {
				s := &slots[i]
				time.Sleep(time.Until(start.Add(s.Due)))
				s.Sent = time.Since(start)
				if window > 0 && s.Sent >= window || ctx.Err() != nil {
					s.Skip = true
					continue
				}
				token, err := d.add(ctx, drive.Destination(i, len(d.clients)), s.ID)
				s.Done = time.Since(start)
				s.Token = token
				if err != nil {
					s.Err = err.Error()
				}
			}
		})
	}
	lanes.Wait()
	return slots, start
}

// keep remembers the answered commands for the audit and returns the
// first failure.
func (d *driver) keep(slots []drive.Slot) error {
	var failed error
	for _, s := range slots {
		if s.Token != "" {
			d.sent[s.ID] = s.Token
		} else if s.Err != "" && failed == nil {
			failed = errors.New(s.Err)
		}
	}
	return failed
}

// Drained is how far the subscriber got after a window.
type Drained struct {
	Seconds          float64
	Committed, Acked uint64
	Complete         bool
}

// wait gives the subscriber up to the limit to acknowledge every
// committed event.
func (d *driver) wait(ctx context.Context, limit time.Duration) (Drained, error) {
	start := time.Now()
	for {
		n, a, err := d.store.Progress(projection)
		out := Drained{Seconds: time.Since(start).Seconds(), Committed: n, Acked: a, Complete: n == a}
		if err != nil || n != uint64(len(d.sent)) {
			return out, fmt.Errorf("store counts %d events for %d answered commands: %v", n, len(d.sent), err)
		}
		if out.Complete || time.Since(start) > limit || ctx.Err() != nil {
			return out, ctx.Err()
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// sample saves the cluster's status and returns how storage is loaded.
func (d *driver) sample(ctx context.Context, file string) (cluster.Load, error) {
	raw, err := exec.CommandContext(ctx, d.fdbcli, "-C", file, "--timeout", "10", "--exec", "status json").Output()
	if err != nil {
		return cluster.Load{}, err
	}
	if d.status != "" {
		name := filepath.Join(d.status, fmt.Sprintf("%s-%d.json", d.stage, time.Now().UnixMilli()))
		if err = os.WriteFile(name, raw, 0600); err != nil {
			return cluster.Load{}, err
		}
	}
	s, err := cluster.Parse(string(raw))
	return s.Load(), err
}

// Gate is how the warm-up ended.
type Gate struct {
	Settled  bool
	Seconds  float64
	Commands int
	Last     string
}

// warmup loads the cluster until every storage process takes writes.
// A small database sits on one storage team, and measuring it would
// show no effect of adding storage.
func (d *driver) warmup(ctx context.Context, file string) (Gate, error) {
	var gate cluster.Gate
	out := Gate{}
	start := time.Now()
	for time.Since(start) < d.settle {
		slots, _ := d.send(ctx, d.warm, int(float64(d.warm)*d.chunk.Seconds()), d.chunk)
		out.Commands += len(slots)
		if err := d.keep(slots); err != nil {
			return out, err
		}
		l, err := d.sample(ctx, file)
		if err != nil {
			return out, err
		}
		out.Settled = gate.Observe(l)
		out.Seconds, out.Last = time.Since(start).Seconds(), gate.String()
		if out.Settled {
			break
		}
	}
	return out, ctx.Err()
}

// Audit compares the answered commands with the receipts.
type Audit struct{ Receipts, Confirmed, Lost, Invalid int }

func (d *driver) audit(ctx context.Context, db *pgxpool.Pool) (Audit, error) {
	var out Audit
	if err := d.store.Audit(ctx); err != nil {
		return out, err
	}
	rows, err := db.Query(ctx, "SELECT cart,position,units FROM receipts")
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, token string
		var units int
		if err = rows.Scan(&id, &token, &units); err != nil {
			return out, err
		}
		out.Receipts++
		switch want, ok := d.sent[id]; {
		case !ok || units != 2:
			out.Invalid++
		case want != token:
			out.Invalid++
		default:
			out.Confirmed++
		}
	}
	out.Lost = len(d.sent) - out.Confirmed
	if err = rows.Err(); err != nil {
		return out, err
	}
	if out.Invalid+out.Lost != 0 {
		return out, fmt.Errorf("audit mismatch %+v", out)
	}
	return out, nil
}

// known reads the receipts of the earlier stages on a reused cluster.
func (d *driver) known(ctx context.Context, db *pgxpool.Pool) error {
	rows, err := db.Query(ctx, "SELECT cart,position FROM receipts")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, token string
		if err = rows.Scan(&id, &token); err != nil {
			return err
		}
		d.sent[id] = token
	}
	return rows.Err()
}

func (d *driver) run(ctx context.Context, file string, db *pgxpool.Pool) error {
	var rates []int
	for _, s := range strings.Split(d.rates, ",") {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 {
			return errors.New("invalid rates")
		}
		rates = append(rates, n)
	}
	if d.apps == "" || d.lanes < 1 || d.window <= 0 || d.drain <= 0 || d.settle > 0 && d.warm < 1 || (d.seed > 0) == (d.base > 0) {
		return errors.New("expected Apps, lanes, a window, a drain limit and either a seed or a base")
	}
	for _, addr := range strings.Split(d.apps, ",") {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.MaxIdleConnsPerHost = d.lanes
		d.clients = append(d.clients, rpc.NewLoadServiceClient(connect.NewClient(connecthttp.NewTransport(&http.Client{Transport: tr, Timeout: 10 * time.Second}, "http://"+addr))))
	}
	store, err := fdbcell.Open(file, domain, source, shards, "cart")
	if err != nil {
		return err
	}
	d.store, d.sent, d.next = store, map[string]string{}, d.base
	if d.out == nil {
		d.out = os.Stdout
	}
	if d.base > 0 {
		if err = d.known(ctx, db); err != nil {
			return err
		}
		if len(d.sent) != d.base {
			return fmt.Errorf("%d receipts for %d earlier carts", len(d.sent), d.base)
		}
	} else {
		slots, _ := d.send(ctx, 1<<30, d.seed, 0)
		if err = d.keep(slots); err != nil {
			return fmt.Errorf("seed: %w", err)
		}
		drained, e := d.wait(ctx, d.drain)
		d.emit("SEED", drained)
		if e != nil || !drained.Complete {
			return fmt.Errorf("seed not delivered: %v", e)
		}
	}
	if d.settle > 0 {
		gate, e := d.warmup(ctx, file)
		d.emit("GATE", gate)
		if e != nil {
			return fmt.Errorf("warm-up: %w", e)
		}
		drained, e := d.wait(ctx, d.drain)
		d.emit("DRAIN", struct {
			Target int
			Drained
		}{0, drained})
		if e != nil {
			return e
		}
	}
	complete := true
	for _, rate := range rates {
		// Status rates are averages over the last seconds. Sample
		// while the window runs, not only once it is over.
		watch, stop := context.WithCancel(ctx)
		var watching sync.WaitGroup
		watching.Go(func() {
			tick := time.NewTicker(5 * time.Second)
			defer tick.Stop()
			for {
				select {
				case <-watch.Done():
					return
				case <-tick.C:
					_, _ = d.sample(watch, file)
				}
			}
		})
		slots, start := d.send(ctx, rate, int(float64(rate)*d.window.Seconds()), d.window)
		stop()
		watching.Wait()
		w := drive.Summarize(slots, rate, d.window)
		d.emit("WINDOW", struct {
			Start int64
			drive.Window
		}{start.UnixMicro(), w})
		if err = d.keep(slots); err != nil {
			return fmt.Errorf("window %d: %w", rate, err)
		}
		drained, e := d.wait(ctx, d.drain)
		d.emit("DRAIN", struct {
			Target int
			Drained
		}{rate, drained})
		if e != nil {
			return e
		}
		complete = drained.Complete
		if _, e = d.sample(ctx, file); e != nil {
			return e
		}
	}
	// A repeated command returns its first outcome.
	first := drive.ID(d.base)
	if token, e := d.add(ctx, len(d.clients)-1, first); e != nil || token != d.sent[first] {
		return fmt.Errorf("replay returned another outcome: %v", e)
	}
	d.emit("NEXT", d.next)
	if !complete {
		// The subscriber is not what the stage measures. Leave the
		// receipts unconfirmed and let a later stage fail on them.
		d.emit("AUDIT", "unconfirmed")
		return nil
	}
	audit, err := d.audit(ctx, db)
	d.emit("AUDIT", audit)
	return err
}
