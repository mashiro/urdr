package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"google.golang.org/protobuf/proto"
)

func localRequest(id string, k int) *v.CommitDecisionRequest {
	const sku = "sku-0001-a"
	cmd := fmt.Sprintf("command-%022d", k)
	payload, err := proto.Marshal(load.AddItemRequest_builder{CartId: id, CommandId: cmd, Sku: sku, Quantity: 1}.Build())
	if err != nil {
		panic(err)
	}
	data, err := proto.Marshal(load.ItemAdded_builder{Sku: sku, Quantity: 1}.CartEvent())
	if err != nil {
		panic(err)
	}
	return v.CommitDecisionRequest_builder{
		StreamId: id, Command: "urdrtest.load.v1.LoadService/AddItem", CommandId: cmd,
		ExpectedVersion: uint64(k % 10), Payload: payload,
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "item_added", Data: data}.Build()},
	}.Build()
}

func TestLocalRequest(t *testing.T) {
	r := localRequest("12345678901234567890123456789012", 9)
	if len(r.GetPayload()) != 80 || len(r.GetEvents()[0].GetData()) != 16 {
		t.Fatal(r)
	}
}

var startProbe func() func(*testing.T)

func TestLocalSweep(t *testing.T) {
	if os.Getenv("LOCAL_SWEEP") == "" {
		t.Skip("requires an isolated cluster")
	}
	s := openService()
	srv := httptest.NewServer(gatewayMux(s))
	defer srv.Close()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 512
	transport.MaxIdleConnsPerHost = 512
	client := urdrv1connect.NewClusterServiceClient(connect.NewClient(connecthttp.NewTransport(&http.Client{Transport: transport}, srv.URL)))
	levels := []int{32, 8, 32, 64, 128, 256, 512, 512, 256, 128, 64, 32, 8}
	run := os.Getenv("FUTURE_RUN")
	if run != "" {
		levels = []int{32, 128, 256}
		if run == "3" || run == "4" {
			levels = []int{32, 256, 128}
		}
	}
	for i, n := range levels {
		for j := range 2 {
			rpc := (i+j)%2 == 0
			commit := s.CommitDecision
			if rpc {
				commit = client.CommitDecision
			}
			seconds := 8
			if run != "" {
				seconds = 12
			}
			if i == 0 {
				seconds = 3
			}
			w := new(window)
			s.windows.Store(w)
			var elapsed histogram
			var group sync.WaitGroup
			var failures atomic.Int64
			var lock sync.Mutex
			var replays []*v.CommitDecisionRequest
			before := s.events.Load()
			var finish func(*testing.T)
			if startProbe != nil {
				finish = startProbe()
			}
			start := time.Now()
			for worker := range n {
				group.Go(func() {
					for k := 0; time.Since(start) < time.Duration(seconds)*time.Second; k++ {
						id := fmt.Sprintf("%02d%d%04d%025d", i, j, worker, k/10)
						if run != "" {
							id = run + id[1:]
						}
						req := localRequest(id, k)
						begin := time.Now()
						out, err := commit(t.Context(), req)
						elapsed.add(uint64(time.Since(begin).Microseconds()))
						if err != nil || out.GetVersion() != uint64(k%10+1) || out.GetToken() == "" {
							failures.Add(1)
							t.Errorf("commit: %v %v", err, out)
							return
						}
						if out.GetReplayed() {
							lock.Lock()
							replays = append(replays, req)
							lock.Unlock()
						}
					}
				})
			}
			group.Wait()
			duration := time.Since(start).Seconds()
			if run != "" {
				t.Logf("interval %s %d %d", run, start.UnixMilli(), time.Now().UnixMilli())
			}
			if finish != nil {
				finish(t)
			}
			count := s.events.Load() - before
			summary := w.commit.summary()
			summary["client"] = elapsed.summary()
			data, _ := json.Marshal(summary)
			success := int64(summary["client"].N) - failures.Load()
			t.Logf("sweep %d %t %d %.3f %.1f %d %d %d %d %d %s", i, rpc, n, duration, float64(success)/duration, failures.Load(), s.conflicts.Load(), s.retries.Load(), count, len(replays), data)
			for _, req := range replays {
				n := req.GetExpectedVersion()
				page, err := s.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamId: req.GetStreamId(), AfterVersion: n, ThroughVersion: n + 1}.Build())
				if err != nil || len(page.GetRecords()) != 1 || page.GetRecords()[0].GetVersion() != n+1 {
					t.Fatal("missing replayed event", err)
				}
			}
			if count+int64(len(replays)) != success || t.Failed() {
				t.FailNow()
			}
			if os.Getenv("LOCAL_SWEEP") == "burst" {
				t.Logf("burst %d %d %d", success, count, len(replays))
				return
			}
		}
	}
}

// repeatCommit models the binding retrying after a successful durable write.
// Both attempts run on real FDB. No transport or disk fault is implied.
type repeatCommit struct {
	fdb.Transactor
	injected atomic.Bool
}

func (d *repeatCommit) Transact(fn func(fdb.Transaction) (any, error)) (any, error) {
	result, err := d.Transactor.Transact(fn)
	if err == nil && !d.injected.Swap(true) {
		return d.Transactor.Transact(fn)
	}
	return result, err
}

type blockedAck struct {
	command atomic.Pointer[v.CommitDecisionRequest]
	*service
	blocked atomic.Int64
	release atomic.Bool
}

func (g *blockedAck) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	g.command.Store(r)
	return g.service.CommitDecision(ctx, r)
}

func (g *blockedAck) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	if !g.release.Load() {
		g.blocked.Add(1)
		return nil, connect.NewError(connect.CodeUnavailable, "injected before Ack")
	}
	return g.service.Ack(ctx, r)
}

func TestLocalFault(t *testing.T) {
	if os.Getenv("LOCAL_FAULT") == "" {
		t.Skip("standalone fault gateway")
	}
	s := openService()
	s.windows.Store(new(window))
	s.db = &repeatCommit{Transactor: s.db}
	g := &blockedAck{service: s}
	mux := gatewayMux(g)
	// Read the original command, event and progress from one snapshot.
	mux.HandleFunc("GET /durable", func(w http.ResponseWriter, r *http.Request) {
		state, err := s.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
			req := g.command.Load()
			id := req.GetStreamId()
			out := tx.Get(outcome(id, req.GetCommandId())).MustGet()
			item := tx.Get(history(id, 1)).MustGet()
			rows := tx.GetRange(fdb.KeyRange{Begin: fdb.Key("L"), End: fdb.Key("M")}, fdb.RangeOptions{Limit: 2}).GetSliceOrPanic()
			if len(out) < 42 || len(item) < 10 || len(rows) != 1 {
				return nil, fmt.Errorf("expected one complete decision")
			}
			return map[string]any{
				"head":    version(tx.Get(head(id)).MustGet()),
				"outcome": position(id, 1, out[:10]),
				"history": position(id, 1, item[:10]),
				"feed":    position(id, 1, rows[0].Key[1:]),
				"stamp":   hex.EncodeToString(out[:10]),
				"cursor":  hex.EncodeToString(tx.Get(progress).MustGet()),
			}, nil
		})
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		_ = json.NewEncoder(w).Encode(state)
	})
	mux.HandleFunc("POST /release", func(w http.ResponseWriter, r *http.Request) { g.release.Store(true) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"events": s.events.Load(), "blocked": g.blocked.Load(),
			"acks": s.acks.Load(), "retries": s.retries.Load(),
			"phase": s.windows.Load().commit.summary(),
		})
	})
	t.Fatal(http.ListenAndServe(":8080", mux))
}
