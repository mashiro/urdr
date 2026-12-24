package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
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

type operation struct{ cart, command string }
type event struct {
	cart, position string
	version        uint64
}

// driver sends AddItem commands to the Apps. Each stage
// of a run is one invocation.
type driver struct {
	claimants                          int
	claims                             *urdr.Unique
	conflicts                          map[operation]bool
	competing                          bool
	timeIDs, placement                 bool
	stage, apps, rates, status, fdbcli string
	lanes, seed, base, warm, carts     int
	source, epoch                      string
	window, settle, drain, chunk       time.Duration

	clients    []rpc.LoadServiceClient
	store      foundationdb.Inspector
	unanswered int
	db         *pgxpool.Pool
	// sent holds every answered command of the cluster's run so far,
	// and open the commands whose answer never arrived. Those may have
	// committed all the same.
	sent map[operation]event
	open map[operation]bool
	next int
	// left is what remains of the stage's wait for the subscriber.
	left time.Duration
	out  io.Writer
}

func (d *driver) flags(f *flag.FlagSet) {
	f.IntVar(&d.carts, "carts", 0, "repeat updates across this many carts (zero creates a new cart per operation)")
	f.BoolVar(&d.timeIDs, "time-ids", false, "use time-ordered UUIDv7 cart IDs")
	f.BoolVar(&d.placement, "placement", false, "report the storage teams of the last 512 carts and the active shards")
	f.StringVar(&d.stage, "stage", "", "stage name for the output")
	f.StringVar(&d.apps, "apps", "", "comma-separated App addresses")
	f.StringVar(&d.rates, "rates", "", "comma-separated commands per second, one window each")
	f.StringVar(&d.status, "status", "", "directory for cluster status samples")
	f.StringVar(&d.fdbcli, "fdbcli", "fdbcli", "fdbcli executable")
	f.IntVar(&d.lanes, "lanes", 0, "commands in flight at most")
	f.IntVar(&d.seed, "seed", 0, "operations to seed a new cluster")
	f.IntVar(&d.base, "base", 0, "operation slots offered in earlier stages on this cluster")
	f.IntVar(&d.warm, "warm", 0, "commands per second while storage spreads")
	f.DurationVar(&d.window, "window", 0, "length of each measured window")
	f.DurationVar(&d.settle, "settle", 0, "longest warm-up")
	f.DurationVar(&d.drain, "drain", 0, "longest wait for the subscriber over the whole stage")
	f.DurationVar(&d.chunk, "chunk", 10*time.Second, "warm-up load between status samples")
}

func (d *driver) emit(tag string, value any) { drive.Emit(d.out, tag, d.stage, value) }

// add resolves a single event from the command range. The token itself
// is never a receipt ID.
func (d *driver) add(ctx context.Context, i int, op operation) (event, error) {
	r, err := d.clients[i].AddItem(ctx, load.AddItemRequest_builder{CartId: op.cart, CommandId: op.command, Sku: "sku", Quantity: 2}.Build())
	if err != nil {
		return event{}, err
	}
	token, err := commandtoken.Parse(r.GetToken())
	if err == nil && len(token.Ranges) == 1 && token.Epoch == d.epoch && token.Source == d.source {
		rg := token.Ranges[0]
		if rg.Stream.Type == "cart" && rg.Stream.ID == op.cart && rg.First == rg.Last && rg.Last == r.GetVersion() && rg.Last > 0 {
			return event{op.cart, rg.Position, rg.Last}, nil
		}
	}
	return event{}, fmt.Errorf("unexpected result version %d, token %q", r.GetVersion(), r.GetToken())
}

func (d *driver) cartID(i int) string {
	if d.timeIDs {
		return urdr.NewID()
	}
	if d.carts > 0 {
		i %= d.carts
	}
	return drive.ID(i)
}

// send schedules count commands at the rate and sends each when it is
// due and a lane is free. Commands still unsent when the window ends
// are skipped. A zero window sends them all.
func (d *driver) send(ctx context.Context, rate, count int, window time.Duration) ([]drive.Slot, time.Time) {
	slots := make([]drive.Slot, count)
	for i := range slots {
		slots[i].CommandID = "op-" + strconv.Itoa(d.next+i)
		if !d.timeIDs {
			slots[i].ID = d.cartID(d.next + i)
			if d.competing {
				slots[i].ID = "bid-" + slots[i].ID
			}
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
				result, err := d.add(ctx, drive.Destination(i, len(d.clients)), operation{s.ID, s.CommandID})
				s.Done = time.Since(start)
				s.Position, s.Version = result.position, result.version
				if err != nil {
					s.Err = err.Error()
					s.Response = response(err)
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
func (d *driver) keep(ctx context.Context, slots []drive.Slot) error {
	if d.db != nil {
		if err := d.saveAttempts(ctx, slots); err != nil {
			return err
		}
	}
	var failed error
	for _, s := range slots {
		if s.Position != "" {
			op := operation{s.ID, s.CommandID}
			delete(d.open, op)
			d.sent[op] = event{s.ID, s.Position, s.Version}
		} else if s.Response == "conflict" && strings.HasPrefix(s.ID, "bid-") {
			if d.conflicts == nil {
				d.conflicts = map[operation]bool{}
			}
			d.conflicts[operation{s.ID, s.CommandID}] = true
		} else if s.Err != "" {
			op := operation{s.ID, s.CommandID}
			if _, ok := d.sent[op]; !ok {
				d.open[op] = true
			}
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
	const poll = 50 * time.Millisecond
	var previous float64
	var ends []uint64
	for {
		if err := d.checkDecisions(ctx, slices.Collect(maps.Keys(d.open)), true); err != nil {
			return drive.Drained{}, err
		}
		lanes, err := d.store.Progress(ctx, projection)
		if err != nil {
			return drive.Drained{}, err
		}
		now := time.Now()
		out := drive.Drained{ObservedMicros: now.UnixMicro(), Seconds: now.Sub(start).Seconds(), PollSeconds: poll.Seconds(), LastIncomplete: previous, Unconfirmed: len(d.open)}
		var oldest int64
		for _, l := range lanes {
			out.Committed += l.Committed
			out.Acked += l.Acked
			out.Ends = append(out.Ends, l.Committed)
			if l.Blocked {
				out.Blocked++
			}
			if l.Oldest != "" && (out.Oldest == "" || l.RecordedMicros < oldest) {
				out.Oldest, oldest = l.Oldest, l.RecordedMicros
			}
		}
		if out.Unconfirmed == 0 {
			if len(lanes) == 0 || out.Committed != uint64(len(d.sent)) {
				return out, fmt.Errorf("store counts %d events for %d decisions", out.Committed, len(d.sent))
			}
			if ends != nil && !slices.Equal(ends, out.Ends) {
				return out, errors.New("log changed after closing the submission window")
			}
			ends = out.Ends
			out.Complete = out.Committed == out.Acked && out.Blocked == 0
		}
		if out.Complete || time.Since(start) >= d.left || ctx.Err() != nil {
			return out, ctx.Err()
		}
		previous = out.Seconds
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		case <-time.After(poll):
		}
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
		if err := d.keep(ctx, slots); err != nil {
			if errors.Is(err, errLedger) {
				return out, err
			}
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

func (d *driver) run(ctx context.Context, file string, db *pgxpool.Pool) (runErr error) {
	var rates []int
	for _, s := range strings.Split(d.rates, ",") {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 {
			return errors.New("invalid rates")
		}
		rates = append(rates, n)
	}
	if d.carts < 0 || d.carts > drive.Space || d.timeIDs && d.carts != 0 {
		return errors.New("repeated carts require deterministic IDs and a valid cart count")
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
	if d.claimants < 0 || d.claimants > drive.Space || d.claimants > 0 && (d.carts != 0 || d.timeIDs || d.base > 0) {
		return errors.New("claims require distinct deterministic carts on a fresh cluster")
	}
	cell, err := open(file, d.claimants)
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
	if d.claimants > 0 {
		d.claims = urdr.NewUnique(urdr.New(cell), claimNamespace)
	}
	info := cell.PositionInfo()
	d.source, d.epoch, d.db = info.GetSource(), cell.Epoch(), db
	if d.source == "" || d.epoch == "" || len(info.GetPastEpochs()) > 0 {
		return errors.New("trial requires the original source epoch")
	}
	d.store, d.sent, d.open, d.next = inspector, map[operation]event{}, map[operation]bool{}, d.base
	if d.out == nil {
		d.out = os.Stdout
	}
	if d.base > 0 {
		// Reuse the independent attempt ledger of earlier stages.
		if err := d.known(ctx, db); err != nil {
			return err
		}
		drained, e := d.wait(ctx)
		d.emit("SEED", drained)
		if e != nil {
			return e
		}
	} else {
		lanes, e := d.store.Progress(ctx, projection)
		if e != nil {
			return e
		}
		for _, l := range lanes {
			if l.Committed != 0 {
				return errors.New("seed requires a fresh log")
			}
		}
		slots, _ := d.send(ctx, 1<<30, d.seed, 0)
		if err = d.keep(ctx, slots); err != nil {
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
	d.competing = d.claimants > 0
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
		if err = d.keep(ctx, slots); err != nil {
			if errors.Is(err, errLedger) {
				return err
			}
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
					samples = append(samples, foundationdb.PlacementSample{Ref: store.StreamRef{Type: "cart", ID: s.ID}, CommandID: "app/" + s.CommandID, Position: s.Position})
				}
			}
		}
	}
	// NEXT is the first unused operation number on this cluster.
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
	if err != nil {
		return err
	}
	// Replay one operation outside the window. Record its own response.
	for id, position := range d.sent {
		start := time.Now()
		again, e := d.add(ctx, 0, id)
		slot := drive.Slot{ID: id.cart, CommandID: id.command, Position: again.position, Version: again.version, Done: time.Since(start), Response: response(e)}
		if e != nil {
			slot.Err = e.Error()
		}
		if err := d.saveAttempts(ctx, []drive.Slot{slot}); err != nil {
			return err
		}
		if e != nil || again != position {
			return fmt.Errorf("replay of %v returned another outcome", id)
		}
		break
	}
	d.emit("AUDIT", audit)
	return nil
}
