//go:build densesystem

package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/experiments/foundationdbcart/_probe/optin"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"google.golang.org/protobuf/proto"
)

const projectionName = "system"

func TestSystemRole(t *testing.T) {
	url := os.Getenv("SYSTEM_URL")
	if url == "" {
		t.Skip()
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	var run func(context.Context)
	if os.Getenv("ROLE") == "subscriber" {
		workers := 1
		if raw := os.Getenv("FDB_SUBSCRIBER_WORKERS"); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 {
				t.Fatalf("invalid FDB_SUBSCRIBER_WORKERS %q", raw)
			}
			workers = n
		}
		db := systemDB(t)
		apply := project
		if os.Getenv("FDB_SQL_SET") == "1" {
			apply = projectSet
		}
		if os.Getenv("FDB_STATEMENT") == "1" {
			apply = projectStatement
		}
		var calls, events, nanos atomic.Int64
		sample := os.Getenv("FDB_SAMPLE") == "1"
		app, _ := observer(url, projectionName, func(ctx context.Context, b batch) error {
			start := time.Now()
			dup, err := apply(ctx, db, projectionName, b)
			elapsed := time.Since(start)
			if sample {
				deliverySample.sql.record(elapsed)
			}
			nanos.Add(elapsed.Nanoseconds())
			calls.Add(1)
			events.Add(int64(len(b)))
			if dup > 0 || err != nil {
				fmt.Println("SQL duplicates/error", dup, err)
			}
			return err
		}, urdr.WithWorkers(workers))
		run = func(ctx context.Context) {
			if sample {
				go deliverySample.report(ctx)
			}
			app.Run(ctx)
			fmt.Println("PROJECTION", calls.Load(), events.Load(), nanos.Load())
		}
	} else {
		bindCartWriter(mux, cartWriter(url), os.Getenv("FDB_FIRST_WRITE") == "1")
	}
	if err := serveCapacity(os.Getenv("ADDR"), mux, run); err != nil {
		t.Fatal(err)
	}
}

func bindCartWriter(mux *http.ServeMux, writer func(string) *urdr.Command[cart, *load.AddItemRequest], firstWrite bool) {
	mode := os.Getenv("FDB_WRITE_SAMPLE")
	mux.HandleFunc("POST /add/{id}", func(w http.ResponseWriter, r *http.Request) {
		var clock *writeClock
		var start time.Time
		if (mode == "1" || mode == "2") && r.Header.Get("X-Trial-Timing") == "1" {
			start = time.Now()
			clock = new(writeClock)
			if mode == "2" {
				clock.probe = func(tx fdb.Transaction) { tx.GetReadVersion().MustGet() }
			}
		}
		id := r.PathValue("id")
		cmd := writer(id)
		ctx := r.Context()
		if clock != nil {
			ctx = context.WithValue(ctx, writeClockKey{}, clock)
		}
		if firstWrite {
			ctx = context.WithValue(ctx, optin.Add{}, cmd)
		}
		out, err := cmd.Execute(ctx, item(id, "once", "sku"))
		if err != nil {
			http.Error(w, err.Error(), 503)
			return
		}
		if out.State != 2 || out.Version != 1 || out.Token == "" {
			http.Error(w, "invalid response", 500)
			return
		}
		if clock != nil && !clock.committed.IsZero() {
			w.Header().Set("X-Trial-Timing", fmt.Sprint(
				time.Since(start).Microseconds(), clock.read.Sub(clock.start).Microseconds(),
				clock.staged.Sub(clock.read).Microseconds(), clock.committed.Sub(clock.staged).Microseconds(),
				clock.attempts, clock.version.Microseconds(),
			))
		}
		fmt.Fprint(w, out.Token)
	})
}

func sysStart(t *testing.T, role, addr string, cmd *exec.Cmd) *exec.Cmd {
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	fmt.Println("PROCESS", role, cmd.Process.Pid, addr)
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	if addr != "" {
		client := http.Client{Timeout: time.Second}
		for range 100 {
			res, e := client.Get("http://" + addr + "/readyz")
			if e == nil {
				res.Body.Close()
				if res.StatusCode == 200 {
					return cmd
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatal(role, "unavailable")
	}
	return cmd
}

func sysFDB(t *testing.T) *exec.Cmd {
	return sysStart(t, "fdb", "", exec.Command("fdbserver", "-C", "/tmp/fdb.cluster", "-p", "127.0.0.1:4500", "-i", "0000000000000001", "-d", "/data", "-L", "/tmp", "-m", "960MiB", "-M", "128MB", "--cache-memory", "128MiB"))
}

func sysCLI(t *testing.T, op string) {
	b, e := exec.Command("fdbcli", "-C", "/tmp/fdb.cluster", "--timeout", "15", "--exec", op).CombinedOutput()
	fmt.Println(op, string(b))
	if e != nil {
		t.Fatal(e)
	}
}

func sysSend(client *http.Client, url string, start time.Time, s *sysSlot) {
	s.sent = time.Since(start)
	defer func() { s.done = time.Since(start) }()
	res, e := client.Post(url+"/add/"+s.id, "text/plain", nil)
	if e != nil {
		s.err = e.Error()
		return
	}
	defer res.Body.Close()
	data, e := io.ReadAll(res.Body)
	if e != nil || res.StatusCode != 200 || len(data) == 0 {
		s.err = fmt.Sprint(res.StatusCode, string(data), e)
		return
	}
	s.token = string(data)
}

// sysProgress samples persisted counters and checkpoints at the same read version.
func sysProgress(g *gateway, start time.Time) (ackSample, error) {
	totals, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		var committed, acked uint64
		// Start both scans at the same read version. A missing counter or
		// lane still means zero. Read one extra row to detect truncation.
		opts := fdb.RangeOptions{Limit: g.shards + 1, Mode: fdb.StreamingModeExact}
		counts := tx.GetRange(fdb.KeyRange{Begin: g.key("counter", 0), End: g.key("counter", g.shards)}, opts)
		lanes := tx.GetRange(fdb.KeyRange{Begin: g.key("lane", projectionName, 0), End: g.key("lane", projectionName, g.shards)}, opts)
		values := make(map[string][]byte, 2*g.shards)
		for _, result := range []fdb.RangeResult{counts, lanes} {
			for _, row := range result.GetSliceOrPanic() {
				values[string(row.Key)] = row.Value
			}
		}
		for j := range g.shards {
			counter := string(g.key("counter", j))
			key := string(g.key("lane", projectionName, j))
			n, e := g.total(values[counter])
			if e != nil {
				return nil, e
			}
			l, e := readLane(values[key])
			if e != nil {
				return nil, e
			}
			if l.Checkpoint > n {
				return nil, fmt.Errorf("checkpoint ahead of shard %d", j)
			}
			committed += n
			acked += l.Checkpoint
			delete(values, counter)
			delete(values, key)
		}
		if len(values) != 0 {
			return nil, gap()
		}
		return []uint64{committed, acked, committed - acked}, nil
	})
	at := time.Since(start)
	fmt.Println("PROGRESS ms committed/acked/backlog", at.Milliseconds(), totals, err)
	if err != nil {
		return ackSample{}, err
	}
	values := totals.([]uint64)
	return ackSample{at, values[0], values[1]}, nil
}

func sysAudit(t *testing.T, g *gateway, url string, slots []sysSlot, end time.Time) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, reactor := observer(url, projectionName, auditOnly)
	tokens := map[string]string{}
	for _, s := range slots {
		if s.skip != "" {
			continue
		}
		token := s.token
		if token == "" {
			req := item(s.id, "", "sku")
			data, e := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
			if e != nil {
				t.Fatal(e)
			}
			digest := sha256.Sum256(data)
			found, e := wire(url).LookupDecision(ctx, v.LookupDecisionRequest_builder{StreamId: s.id, CommandId: "app/once", Command: string(req.ProtoReflect().Descriptor().FullName()), Payload: digest[:]}.Build())
			if e != nil {
				t.Fatal(e)
			}
			token = found.GetOutcome().GetToken()
			fmt.Println("UNCERTAIN", s.id, token)
			if token == "" {
				continue
			}
		}
		tokens[s.id] = token
		if err := reactor.Await(ctx, token); err != nil {
			t.Fatal(s.id, err)
		}
	}
	if len(tokens) == 0 {
		t.Fatal("no durable writes")
	}
	fmt.Println("DRAIN observed since window end", time.Since(end))
	reconcile(t, g, systemDB(t), tokens, map[string]bool{projectionName: true})
	if os.Getenv("ROLE") == "driver" {
		return
	}
	if _, ok := tokens[slots[0].id]; ok {
		sysOwner(t, g, slots[0].id)
	} else if os.Getenv("SYSTEM_ARM") == "kill-fdb" {
		t.Fatal("lost placement sample")
	}
}

// sysOwner requires a nonempty head on the only server in the local fixture.
func sysOwner(t *testing.T, g *gateway, id string) {
	t.Helper()
	key := g.key("head", id)
	owners, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		if err := tx.Options().SetIncludePortInAddress(); err != nil {
			return nil, err
		}
		if tx.Get(key).MustGet() == nil {
			return nil, fmt.Errorf("missing sample %s", id)
		}
		return tx.LocalityGetAddressesForKey(key).Get()
	})
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println("OWNER", id, owners)
	list := owners.([]string)
	if len(list) != 1 || list[0] != "127.0.0.1:4500" {
		t.Fatal("unexpected local owner", list)
	}
}

func auditOnly(context.Context, batch) error { return fmt.Errorf("audit cannot project") }

func systemSchema(t *testing.T) {
	db := systemDB(t)
	var durable bool
	if e := db.QueryRow(t.Context(), "SELECT current_setting('fsync')='on' AND current_setting('synchronous_commit')='on'").Scan(&durable); e != nil || !durable {
		t.Fatal("SQL durability", e)
	}
	_, e := db.Exec(t.Context(), `CREATE TABLE receipts(projection text,position text,cart text,version bigint,payload bytea NOT NULL,PRIMARY KEY(projection,position),UNIQUE(projection,cart,version));
 CREATE TABLE totals(projection text PRIMARY KEY,units bigint NOT NULL)`)
	if e != nil {
		t.Fatal(e)
	}
}

func TestDenseSystem(t *testing.T) {
	name := os.Getenv("SYSTEM_ARM")
	if name == "" {
		t.Skip()
	}
	p, ok := sysPlan(name)
	if !ok {
		t.Fatal(name)
	}
	if e := os.WriteFile("/tmp/fdb.cluster", []byte("system:trial@127.0.0.1:4500\n"), 0600); e != nil {
		t.Fatal(e)
	}
	server := sysFDB(t)
	time.Sleep(2 * time.Second)
	sysCLI(t, "configure new single ssd")
	g, e := open("shop", "cart", "shop-1", 64)
	if e != nil {
		t.Fatal(e)
	}
	systemSchema(t)
	var peers, apps []string
	var first *exec.Cmd
	for i := range p.gateways {
		addr := fmt.Sprintf("127.0.0.1:%d", 8401+i)
		proc := sysStart(t, "gateway", addr, exec.Command("/out/gateway", "-domain", "shop", "-source", "shop-1", "-listen", addr))
		if i == 0 {
			first = proc
		}
		peers = append(peers, "http://"+addr)
	}
	endpoint := httptest.NewServer(sysProxy(peers))
	t.Cleanup(endpoint.Close)
	for i := 0; i <= p.apps; i++ {
		addr := fmt.Sprintf("127.0.0.1:%d", 8500+i)
		role := "subscriber"
		if i > 0 {
			role = "writer"
			apps = append(apps, "http://"+addr)
		}
		c := exec.Command(os.Args[0], "-test.run=^TestSystemRole$", "-test.v")
		c.Env = append(os.Environ(), "ROLE="+role, "SYSTEM_URL="+endpoint.URL, "ADDR="+addr)
		sysStart(t, role, addr, c)
	}
	systemDrive(t, name, p, g, endpoint.URL, apps, first, server)
}

func systemDrive(t *testing.T, name string, p sysLayout, g *gateway, url string, apps []string, first, server *exec.Cmd) {
	sysCLI(t, "status json")
	fmt.Println("START", time.Now().UTC(), "driver", os.Getpid())
	slots := make([]sysSlot, len(p.due))
	client := &http.Client{Timeout: 3 * time.Second}
	sem := make(chan struct{}, 8)
	var requests, monitor sync.WaitGroup
	var loss, restore time.Duration
	start := time.Now()
	stop := make(chan struct{})
	monitor.Go(func() {
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				sysProgress(g, start)
			}
		}
	})
	for i, due := range p.due {
		time.Sleep(time.Until(start.Add(due)))
		if p.kill == "fdb" && due == 4*time.Second {
			sysOwner(t, g, slots[0].id)
		}
		if p.kill != "" && due == 6*time.Second {
			target := first
			if p.kill == "fdb" {
				target = server
			}
			if e := target.Process.Kill(); e != nil {
				t.Fatal(e)
			}
			_ = target.Wait()
			if target.ProcessState == nil || target.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatal("kill unconfirmed")
			}
			loss = time.Since(start)
			restore = p.end
			fmt.Println("KILLED", p.kill, loss)
		}
		if p.kill == "fdb" && due == 10*time.Second {
			restore = time.Since(start)
			sysFDB(t)
			fmt.Println("RESTART", restore)
		}
		s := &slots[i]
		s.id = fmt.Sprintf("cart%06d", i)
		s.due = due
		if time.Since(start)-due > 50*time.Millisecond {
			s.skip = "late"
			continue
		}
		select {
		case sem <- struct{}{}:
			requests.Go(func() { defer func() { <-sem }(); sysSend(client, apps[i%len(apps)], start, s) })
		default:
			s.skip = "busy"
		}
	}
	time.Sleep(time.Until(start.Add(p.end)))
	requests.Wait()
	close(stop)
	monitor.Wait()
	for _, s := range slots {
		fmt.Printf("SLOT %s %d %d %d %q %q %q\n", s.id, s.due, s.sent, s.done, s.token, s.skip, strings.TrimSpace(s.err))
	}
	report := func(slots []sysSlot, end time.Duration) sysSummary {
		stats := sysStats(slots, end, loss, restore)
		b, _ := json.Marshal(stats)
		fmt.Println("WINDOW", name, slots[0].due, end, string(b))
		if os.Getenv("ROLE") == "driver" && stats.InWindow != len(slots) {
			t.Error("incomplete independent smoke", stats)
		}
		return stats
	}
	if p.kill == "" {
		report(slots[:16], 8*time.Second)
		report(slots[16:], 16*time.Second)
	}
	stats := report(slots, p.end)
	sysProgress(g, start)
	sysAudit(t, g, url, slots, start.Add(p.end))
	fmt.Println("AUDIT complete since window end", time.Since(start)-p.end)
	sysCLI(t, "status json")
	if p.kill != "" && (stats.Before == 0 || stats.RecoveryMS < 0) {
		t.Error("missing pre-fault or recovered success")
	}
}
