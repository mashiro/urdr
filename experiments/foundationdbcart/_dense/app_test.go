package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"google.golang.org/protobuf/proto"
)

type cart int32

func (c cart) Apply(e *load.CartEvent) cart { return c + cart(e.GetItemAdded().GetQuantity()) }

func (c cart) add(_ context.Context, r *load.AddItemRequest) ([]*load.CartEvent, error) {
	switch r.GetSku() {
	case "empty":
		return nil, nil
	case "reject":
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Sprint(c))
	}
	return urdr.Events(load.ItemAdded_builder{Sku: r.GetSku(), Quantity: r.GetQuantity()}.CartEvent()), nil
}

func command(url string) *urdr.Command[cart, *load.AddItemRequest] {
	app := urdr.Connect(capacityClient(url))
	stream := urdr.NewStream[cart, *load.CartEvent](app, "cart")
	return load.NewLoadServiceAddItemCommand(stream, cart.add)
}

func item(id, key, sku string) *load.AddItemRequest {
	return load.AddItemRequest_builder{CartId: id, CommandId: key, Sku: sku, Quantity: 2}.Build()
}

// lostReply delegates the commit to a real Gateway before discarding its reply.
type lostReply struct {
	urdrv1connect.ClusterServiceClient
	committed atomic.Int32
}

func (l *lostReply) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	out, err := l.ClusterServiceClient.CommitDecision(ctx, r)
	if err == nil && l.committed.Add(1) == 1 {
		return nil, connect.NewError(connect.CodeUnavailable, "reply lost")
	}
	return out, err
}

func start(t *testing.T, addr string) string {
	t.Helper()
	cmd := exec.Command("/out/gateway", "-domain", "shop", "-source", "shop-1", "-listen", addr)
	if os.Getenv("PROFILE") == "adaptive" {
		cmd.Args = append(cmd.Args, "-pull-adaptive")
		t.Log("adaptive gateway", addr)
	}
	if os.Getenv("PROFILE") == "pull" {
		cmd.Args = append(cmd.Args, "-pull-window")
		t.Log("windowed gateway", addr)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	url := "http://" + addr
	client := http.Client{Timeout: time.Second}
	for range 100 {
		res, err := client.Get(url + "/readyz")
		if err == nil {
			res.Body.Close()
			if res.StatusCode == 200 {
				return url
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("gateway unavailable")
	return ""
}

func reports(t *testing.T) *pgxpool.Pool {
	db, err := pgxpool.New(t.Context(), "host=/var/run/postgresql user=postgres dbname=postgres")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return db
}

type batch = []urdr.Delivery[*load.CartEvent]

func observer(url, name string, apply func(context.Context, batch) error, opts ...urdr.ReactorOption) (*urdr.App, *urdr.Reactor) {
	app := urdr.Connect(capacityClient(url))
	carts := urdr.NewStream[cart, *load.CartEvent](app, "cart")
	reactor := urdr.NewReactor(app, name, opts...)
	urdr.ObserveBatch(reactor, carts, apply)
	return app, reactor
}

func TestApp(t *testing.T) {
	if url := os.Getenv("CRASH_AFTER_SQL"); url != "" {
		db := reports(t)
		app, _ := observer(url, "slow", func(ctx context.Context, b batch) error {
			if _, err := project(ctx, db, "slow", b); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(2)
			}
			os.Exit(42)
			return nil
		})
		app.Run(t.Context())
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	a, b := start(t, "127.0.0.1:8401"), start(t, "127.0.0.1:8402")
	lost := &lostReply{ClusterServiceClient: wire(a)}
	proxy := httptest.NewServer(handler(lost))
	defer proxy.Close()
	first, err := command(proxy.URL).Execute(ctx, item("A", "first", "sku"))
	if err != nil || lost.committed.Load() != 1 || first.State != 2 || first.Version != 1 {
		t.Fatal(first, err)
	}
	db := reports(t)
	_, err = db.Exec(ctx, `CREATE TABLE receipts(
 projection text, position text, cart text, version bigint, payload bytea NOT NULL,
 PRIMARY KEY(projection,position), UNIQUE(projection,cart,version));
 CREATE TABLE totals(projection text PRIMARY KEY, units bigint NOT NULL)`)
	if err != nil {
		t.Fatal(err)
	}
	child := exec.CommandContext(ctx, "/out/test", "-test.run=^TestApp$")
	child.Env = append(os.Environ(), "CRASH_AFTER_SQL="+a)
	result, err := child.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 42 {
		t.Fatalf("consumer did not stop after SQL: %v %s", err, result)
	}
	checkPassed := func(want bool) {
		t.Helper()
		p, e := wire(b).Passed(ctx, v.PassedRequest_builder{Subscriber: "slow", Token: first.Token}.Build())
		if e != nil || p.GetPassed() != want {
			t.Fatal(p, e)
		}
	}
	checkPassed(false)
	writer := command(b)
	empty, err := writer.Execute(ctx, item("B", "empty", "empty"))
	if err != nil || empty.Version != 0 || empty.Token != "" {
		t.Fatal(empty, err)
	}
	if _, err = writer.Execute(ctx, item("B", "reject", "reject")); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal(err)
	}
	tokens := map[string]string{}
	for _, id := range []string{"A", "B", "C"} {
		out, e := writer.Execute(ctx, item(id, "next", "sku"))
		if e != nil {
			t.Fatal(e)
		}
		tokens[id] = out.Token
	}
	replay, e := writer.Execute(ctx, item("A", "first", "sku"))
	if e != nil || replay.State != first.State || replay.Token != first.Token || replay.Version != 1 {
		t.Fatal(replay, e)
	}
	zero, e := command(a).Execute(ctx, item("B", "empty", "empty"))
	if e != nil || zero.State != 0 || zero.Version != 0 || zero.Token != "" {
		t.Fatal(zero, e)
	}
	if _, e = command(a).Execute(ctx, item("B", "reject", "reject")); connect.CodeOf(e) != connect.CodeFailedPrecondition || e.Error() != "failed_precondition: 0" {
		t.Fatal(e)
	}
	if _, e = command(a).Execute(ctx, item("A", "first", "changed")); connect.CodeOf(e) != connect.CodeInvalidArgument {
		t.Fatal(e)
	}

	for _, name := range []string{"fast", "slow"} {
		var duplicates atomic.Int64
		apply := func(ctx context.Context, batch batch) error {
			n, e := project(ctx, db, name, batch)
			if e != nil {
				t.Error(e)
			} else {
				duplicates.Add(int64(n))
			}
			return e
		}
		app, r := observer(b, name, apply)
		func() {
			var wg sync.WaitGroup
			run, stop := context.WithCancel(ctx)
			defer wg.Wait()
			defer stop()
			wg.Go(func() { app.Run(run) })
			if os.Getenv("PROFILE") == "subscriber-race" {
				second, _ := observer(b, name, apply)
				wg.Go(func() { second.Run(run) })
			}
			for _, token := range tokens {
				if err := r.Await(ctx, token); err != nil {
					t.Fatal(err)
				}
			}
		}()
		checkPassed(name == "slow")
		if name == "slow" && duplicates.Load() != 1 || name == "fast" && duplicates.Load() != 0 {
			t.Fatal(name, duplicates.Load())
		}
		audit(t, db, a, name, tokens)
	}
	auditStorage(t, tokens, first.Token)
}

func audit(t *testing.T, db *pgxpool.Pool, url, name string, tokens map[string]string) {
	t.Helper()
	ctx := t.Context()
	client := wire(url)
	var count, units int
	if err := db.QueryRow(ctx, `SELECT (SELECT count(*) FROM receipts WHERE projection=$1),units FROM totals WHERE projection=$1`, name).Scan(&count, &units); err != nil || count != 4 || units != 8 {
		t.Fatal(name, count, units, err)
	}
	n := 0
	for id, token := range tokens {
		h, e := client.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: id}.Build())
		if e != nil || len(h.GetRecords()) == 0 || h.GetRecords()[len(h.GetRecords())-1].GetPosition() != token {
			t.Fatal(h, e)
		}
		for _, rec := range h.GetRecords() {
			n++
			var payload []byte
			err := db.QueryRow(ctx, `SELECT payload FROM receipts WHERE projection=$1 AND position=$2 AND cart=$3 AND version=$4`, name, rec.GetPosition(), id, rec.GetVersion()).Scan(&payload)
			if err != nil || !bytes.Equal(payload, rec.GetEvent().GetData()) {
				t.Fatal(rec, err)
			}
			passed, err := client.Passed(ctx, v.PassedRequest_builder{Subscriber: name, Token: rec.GetPosition()}.Build())
			if err != nil || !passed.GetPassed() {
				t.Fatal(rec, err)
			}
		}
	}
	if n != count {
		t.Fatal(n, count)
	}
	extra, e := client.Pull(ctx, v.PullRequest_builder{Subscriber: name}.Build())
	if e != nil || extra.GetGrantId() != "" {
		t.Fatal(extra, e)
	}
	t.Logf("%s: %d receipts, %d units, all history positions passed", name, n, units)
}

// auditStorage checks raw rows after stopping both projection workers.
func auditStorage(t *testing.T, tokens map[string]string, first string) {
	t.Helper()
	g, err := open("shop", "cart", "shop-1", 64)
	if err != nil {
		t.Fatal(err)
	}
	_, err = g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		rows := tx.GetRange(tuple.Tuple{"dense", g.domain, g.source}, fdb.RangeOptions{}).GetSliceOrPanic()
		counts := map[string]int{}
		for _, row := range rows {
			k, e := auditKey(row.Key)
			if e != nil {
				return nil, e
			}
			counts[k[0].(string)]++
		}
		for kind, want := range map[string]int{"head": 3, "history": 4, "log": 4, "counter": 3, "outcome": 6, "lane": 6} {
			if n := counts[kind]; n != want {
				return nil, fmt.Errorf("%s got %d rows, want %d", kind, n, want)
			}
		}
		check := func(id, key, token string, version uint64, rejected bool) error {
			raw := tx.Get(g.key("outcome", id, "app/"+key)).MustGet()
			sku := "sku"
			if key == "reject" || key == "empty" {
				sku = key
			}
			req := item(id, "", sku)
			data, e := proto.MarshalOptions{Deterministic: true}.Marshal(req)
			if e != nil {
				return e
			}
			payload := sha256.Sum256(data)
			out, e := saved(raw, string(req.ProtoReflect().Descriptor().FullName()), payload[:])
			if e != nil || out == nil || out.GetVersion() != version || out.GetToken() != token || (len(out.GetRejection()) != 0) != rejected {
				return fmt.Errorf("unexpected outcome %s/%s: %v", id, key, out)
			}
			return nil
		}
		for id, token := range tokens {
			j := g.shard(id)
			want := uint64(1)
			if id == "A" {
				want++
			}
			head, e := number(tx.Get(g.key("head", id)).MustGet())
			if e != nil || head != want {
				return nil, gap()
			}
			tail, e := number(tx.Get(g.key("counter", j)).MustGet())
			if e != nil || tail != want || token != g.position(j, tail) {
				return nil, gap()
			}
			if _, e = g.prefix(tx, j, 0, tail); e != nil {
				return nil, e
			}
			for _, name := range []string{"fast", "slow"} {
				l, e := readLane(tx.Get(g.key("lane", name, j)).MustGet())
				if e != nil || l.Active != nil || l.Checkpoint != tail {
					return nil, fmt.Errorf("lane %s/%d at %+v, want %d", name, j, l, tail)
				}
			}
			if e = check(id, "next", token, want, false); e != nil {
				return nil, e
			}
		}
		if e := check("A", "first", first, 1, false); e != nil {
			return nil, e
		}
		if e := check("B", "empty", "", 0, false); e != nil {
			return nil, e
		}
		return nil, check("B", "reject", "", 0, true)
	})
	if err != nil {
		t.Fatal(err)
	}
}
