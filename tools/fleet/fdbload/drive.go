package main

import (
	"context"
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
	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/commandtoken"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	rpc "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1/loadv1connect"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/foundationdb"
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
	timeIDs, placement                 bool
	stage, apps, rates, status, fdbcli string
	lanes, seed, base, warm            int
	window, settle, drain, chunk       time.Duration

	clients []rpc.LoadServiceClient
	store   progress
	// sent holds every answered command of the cluster's run so far,
	// and open the commands whose answer never arrived. Those may have
	// committed all the same.
	sent map[string]string
	open map[string]bool
	next int
	// left is what remains of the stage's wait for the subscriber.
	left time.Duration
	out  io.Writer
}

func (d *driver) flags(f *flag.FlagSet) {
	f.BoolVar(&d.timeIDs, "time-ids", false, "use time-ordered UUIDv7 cart IDs")
	f.BoolVar(&d.placement, "placement", false, "report the storage teams of the last 512 carts and the active shards")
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
	f.DurationVar(&d.drain, "drain", 0, "longest wait for the subscriber over the whole stage")
	f.DurationVar(&d.chunk, "chunk", 10*time.Second, "warm-up load between status samples")
}

func (d *driver) emit(tag string, value any) { drive.Emit(d.out, tag, d.stage, value) }

// add returns the position of the cart's event, which names its receipt too.
func (d *driver) add(ctx context.Context, i int, id string) (string, error) {
	r, err := d.clients[i].AddItem(ctx, load.AddItemRequest_builder{CartId: id, CommandId: "once", Sku: "sku", Quantity: 2}.Build())
	if err != nil {
		return "", err
	}
	token, err := commandtoken.Parse(r.GetToken())
	if err != nil || r.GetVersion() != 1 || len(token.Ranges) != 1 {
		return "", fmt.Errorf("unexpected result version %d, token %q", r.GetVersion(), r.GetToken())
	}
	return token.Ranges[0].Position, nil
}

func (d *driver) cartID(i int) string {
	if d.timeIDs {
		return urdr.NewID()
	}
	return drive.ID(i)
}

// send schedules count new carts at the rate and sends each when it is
// due and a lane is free. Commands still unsent when the window ends
// are skipped. A zero window sends them all.
func (d *driver) send(ctx context.Context, rate, count int, window time.Duration) ([]drive.Slot, time.Time) {
	slots := make([]drive.Slot, count)
	for i := range slots {
		if !d.timeIDs {
			slots[i].ID = d.cartID(d.next + i)
		}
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
				// Generate time-ordered IDs at issue time, even in a long window.
				if d.timeIDs {
					s.ID = d.cartID(0)
				}
				position, err := d.add(ctx, drive.Destination(i, len(d.clients)), s.ID)
				s.Done = time.Since(start)
				s.Position = position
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
// first failure. A failed command stays open: its answer was lost, not
// necessarily its event.
func (d *driver) keep(slots []drive.Slot) error {
	var failed error
	for _, s := range slots {
		if s.Position != "" {
			d.sent[s.ID] = s.Position
		} else if s.Err != "" {
			d.open[s.ID] = true
			if failed == nil {
				failed = errors.New(s.Err)
			}
		}
	}
	return failed
}

// wait gives the subscriber what is left of the stage's limit to
// acknowledge every committed event. The subscriber is not what a stage
// measures, so a slow one costs the stage a bounded time and its audit,
// never the windows after it.
func (d *driver) wait(ctx context.Context) (drive.Drained, error) {
	start := time.Now()
	defer func() { d.left -= time.Since(start) }()
	for {
		n, a, err := d.store.Progress(projection)
		out := drive.Drained{Seconds: time.Since(start).Seconds(), Committed: n, Acked: a, Complete: n == a}
		if err != nil || n < uint64(len(d.sent)) {
			return out, fmt.Errorf("store counts %d events for %d answered commands: %v", n, len(d.sent), err)
		}
		if out.Complete || time.Since(start) >= d.left || ctx.Err() != nil {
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

// warmup loads the cluster until every storage process takes writes.
// A small database sits on one storage team, and measuring it would
// show no effect of adding storage.
func (d *driver) warmup(ctx context.Context, file string) (drive.Gate, error) {
	var gate cluster.Gate
	out := drive.Gate{}
	start := time.Now()
	for time.Since(start) < d.settle {
		slots, _ := d.send(ctx, d.warm, int(float64(d.warm)*d.chunk.Seconds()), d.chunk)
		for _, s := range slots {
			if s.Skip {
				out.Unsent++
			} else {
				out.Commands++
			}
		}
		if err := d.keep(slots); err != nil {
			out.Failed++
		}
		out.Seconds = time.Since(start).Seconds()
		// A status the cluster could not give is a sample that did not
		// show the spread.
		l, err := d.sample(ctx, file)
		if err != nil {
			out.Last = err.Error()
			continue
		}
		out.Settled = gate.Observe(l)
		out.Last = gate.String()
		if out.Settled {
			break
		}
	}
	return out, ctx.Err()
}

func (d *driver) audit(ctx context.Context, db *pgxpool.Pool) (drive.Audit, error) {
	var out drive.Audit
	if err := d.store.Audit(ctx); err != nil {
		return out, err
	}
	rows, err := db.Query(ctx, "SELECT cart,position,units FROM receipts")
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, position string
		var units int
		if err = rows.Scan(&id, &position, &units); err != nil {
			return out, err
		}
		out.Receipts++
		switch want, ok := d.sent[id]; {
		case !ok && d.open[id] && units == 2:
			out.Unanswered++
		case !ok || units != 2 || want != position:
			out.Invalid++
		default:
			out.Confirmed++
		}
	}
	out.Lost = len(d.sent) - out.Confirmed
	return out, rows.Err()
}

// known reads the receipts of the earlier stages on a reused cluster.
func (d *driver) known(ctx context.Context, db *pgxpool.Pool) error {
	rows, err := db.Query(ctx, "SELECT cart,position FROM receipts")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, position string
		if err = rows.Scan(&id, &position); err != nil {
			return err
		}
		d.sent[id] = position
	}
	return rows.Err()
}

func (d *driver) run(ctx context.Context, file string, db *pgxpool.Pool) (runErr error) {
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
	d.left = d.drain
	for _, addr := range strings.Split(d.apps, ",") {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		// Every lane keeps its connection. The default pool of 100 would
		// close the rest after each command and redial until the host
		// runs out of ports.
		tr.MaxIdleConns, tr.MaxIdleConnsPerHost = 0, d.lanes
		d.clients = append(d.clients, rpc.NewLoadServiceClient(connect.NewClient(connecthttp.NewTransport(&http.Client{Transport: tr, Timeout: 10 * time.Second}, "http://"+addr))))
	}
	cell, err := foundationdb.OpenDomain(file, domain, source, shards)
	if err != nil {
		return err
	}
	defer func() {
		if err := cell.Close(); err != nil {
			runErr = errors.Join(runErr, err)
		}
	}()
	inspector, ok := cell.(foundationdb.Inspector)
	if !ok {
		return fmt.Errorf("FoundationDB cell %T lacks Fleet diagnostics", cell)
	}
	d.store, d.sent, d.open, d.next = inspector, map[string]string{}, map[string]bool{}, d.base
	if d.out == nil {
		d.out = os.Stdout
	}
	if d.base > 0 {
		// The earlier stages' answers are gone with their driver. Take
		// the receipts for them, once the subscriber has had its time.
		drained, e := d.wait(ctx)
		if e == nil {
			e = d.known(ctx, db)
		}
		d.emit("SEED", drained)
		if e != nil {
			return e
		}
	} else {
		slots, _ := d.send(ctx, 1<<30, d.seed, 0)
		if err = d.keep(slots); err != nil {
			return fmt.Errorf("seed: %w", err)
		}
		drained, e := d.wait(ctx)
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
		drained, e := d.wait(ctx)
		d.emit("DRAIN", struct {
			Target int
			drive.Drained
		}{0, drained})
		if e != nil {
			return e
		}
	}
	var samples []foundationdb.PlacementSample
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
		d.emit("WINDOW", drive.Measured{Start: start.UnixMicro(), Window: w})
		// The window counts its failures. The first one is for the log.
		if err = d.keep(slots); err != nil {
			_, _ = fmt.Fprintln(os.Stderr, "window", rate, err)
		}
		drained, e := d.wait(ctx)
		d.emit("DRAIN", struct {
			Target int
			drive.Drained
		}{rate, drained})
		if e != nil {
			return e
		}
		complete = drained.Complete
		_, _ = d.sample(ctx, file)
		if d.placement && complete {
			samples = samples[:0]
			for i := len(slots) - 1; i >= 0 && len(samples) < 512; i-- {
				s := slots[i]
				if s.Position != "" {
					samples = append(samples, foundationdb.PlacementSample{Ref: store.StreamRef{Type: "cart", ID: s.ID}, CommandID: "app/once", Position: s.Position})
				}
			}
		}
	}
	// NEXT is the first cart a later stage on this cluster may create.
	d.emit("NEXT", d.next)
	if !complete {
		d.emit("AUDIT", "unconfirmed")
		return nil
	}
	if d.placement {
		boundaries, owners, err := inspector.Placement(ctx, projection, samples)
		if err != nil {
			return err
		}
		d.emit("PLACEMENT", struct {
			Boundaries int
			Owners     map[string]map[string]int
		}{boundaries, owners})
	}
	audit, err := d.audit(ctx, db)
	// A repeated command returns its first outcome.
	for id, position := range d.sent {
		if again, e := d.add(ctx, 0, id); e == nil && again != position {
			return fmt.Errorf("replay of %s returned another outcome", id)
		}
		break
	}
	d.emit("AUDIT", audit)
	return err
}
