package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"sync"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"google.golang.org/protobuf/proto"
)

const (
	lookupRPC  = urdrv1connect.ClusterServiceLookupDecisionProcedure
	historyRPC = urdrv1connect.ClusterServiceReadHistoryProcedure
	commitRPC  = urdrv1connect.ClusterServiceCommitDecisionProcedure
	bothRPC    = "/dense.private.v1.ReadService/ReadBoth"
)

type clientLog struct {
	mu     sync.Mutex
	calls  []route
	cancel context.CancelFunc
}

func (c *clientLog) RoundTrip(r *http.Request) (*http.Response, error) {
	out := r.Clone(r.Context())
	out.Header.Set("Authorization", nativeToken)
	resp, err := http.DefaultTransport.RoundTrip(out)
	status := 0
	if resp != nil {
		status = resp.StatusCode
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, route{r.URL.Host, r.URL.Path, status, err})
	if status == 502 && c.cancel != nil {
		c.cancel()
	}
	return resp, err
}

func TestMemoryEndpoint(t *testing.T) {
	for _, scenario := range []string{"recover", "down", "cancel"} {
		t.Run(scenario, func(t *testing.T) {
			modes(t, func(t *testing.T, mode string, m *memory) {
				runMemoryCase(t, mode, scenario, m)
			})
		})
	}
}

func runMemoryCase(t *testing.T, mode, scenario string, m *memory) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	a := httptest.NewUnstartedServer(nil)
	// Abort only after exitGateway verifies the new decision and its token.
	g := exitGateway{m, "1", func(int) {
		if err := a.Listener.Close(); err != nil {
			t.Error(err)
		}
		panic(http.ErrAbortHandler)
	}}
	a.Config.Handler = newWire(g, m.readBoth).mux
	a.Start()
	defer a.Close()
	var peer urdrv1connect.ClusterServiceHandler = m
	var probe *speculativeRead
	if mode == "parallel" && scenario == "recover" {
		probe = &speculativeRead{m, make(chan struct{}), make(chan error, 1)}
		peer = probe
	}
	b := httptest.NewServer(newWire(peer, m.readBoth).mux)
	defer b.Close()
	p := newEndpoint(a.URL, b.URL)
	front := httptest.NewServer(p)
	defer front.Close()
	if scenario == "down" {
		b.Close()
	}
	trace := new(clientLog)
	if scenario == "cancel" {
		trace.cancel = cancel
	}
	client := &http.Client{Transport: trace}
	app := urdr.Connect(front.URL, client)
	urdr.DenseReads(app, nil, mode, combinedClient(client, front.URL))
	cmd := load.NewLoadServiceAddItemCommand(urdr.NewStream[cart, *load.CartEvent](app, "cart"), cart.add)
	t.Log("url", front.URL, "A", a.URL, "B", b.URL)
	res, err := cmd.Execute(ctx, item("A", "1", "sku"))
	if probe != nil {
		select {
		case stopped := <-probe.stopped:
			t.Log("B speculative history", stopped)
			if !errors.Is(stopped, context.Canceled) {
				t.Error("wrong history cancellation")
			}
		case <-ctx.Done():
			t.Error("missing speculative cancellation")
		}
	}
	front.Close()
	a.Close()
	b.Close()
	t.Logf("result=%+v err=%v", res, err)
	auditMemoryRoutes(t, front.URL, mode, scenario, trace.calls, p.routes)
	saved := m.outcomes["app/1"].out
	t.Log("commits", m.commits, "events", len(m.rows), "outcomes", len(m.outcomes), "saved", saved, "through", m.through)
	if m.commits != 1 || len(m.rows) != 1 || len(m.outcomes) != 1 || saved.GetVersion() != 1 || saved.GetToken() != "1" || saved.GetReplayed() {
		t.Fatal("wrong saved decision")
	}
	event := new(load.CartEvent)
	if m.rows[0].GetVersion() != 1 || proto.Unmarshal(m.rows[0].GetEvent().GetData(), event) != nil || !proto.Equal(event, load.ItemAdded_builder{Sku: "sku", Quantity: 2}.CartEvent()) {
		t.Fatal("wrong event")
	}
	switch scenario {
	case "recover":
		if err != nil || res.State != 2 || res.Token != saved.GetToken() || res.Version != saved.GetVersion() || m.through[len(m.through)-1] != 1 {
			t.Error("wrong replay")
		}
	case "down":
		if connect.CodeOf(err) != connect.CodeUnavailable {
			t.Error("expected unavailable")
		}
	case "cancel":
		if !errors.Is(err, context.Canceled) && connect.CodeOf(err) != connect.CodeCanceled {
			t.Error("expected cancellation")
		}
	}
}

func auditMemoryRoutes(t *testing.T, url, mode, scenario string, calls, routes []route) {
	t.Helper()
	lookup := lookupRPC
	if mode == "combined" {
		lookup = bothRPC
	}
	want := map[string]int{"recover": 1, "down": 4, "cancel": 0}[scenario]
	for _, side := range []struct {
		name string
		rows []route
	}{{"client", calls}, {"proxy", routes}} {
		reads, commits, history, initial := 0, 0, 0, 0
		for _, r := range side.rows {
			t.Log(side.name, r.peer, path.Base(r.rpc), r.status, r.err)
			before := commits == 0
			if side.name == "client" && "http://"+r.peer != url {
				t.Error("URL changed")
			}
			if !before && scenario == "cancel" {
				t.Error("request after cancellation")
			}
			if side.name == "proxy" && ((before && r.peer != "A") || (!before && r.peer != "B")) {
				t.Error("wrong peer")
			}
			if r.rpc == commitRPC {
				commits++
				if r.status != 502 || side.name == "proxy" && !errors.Is(r.err, io.EOF) {
					t.Error("missing lost response")
				}
				continue
			}
			switch r.rpc {
			case lookup:
				reads++
			case historyRPC:
				if before {
					initial++
				} else if r.status == 200 {
					history++
				}
			default:
				t.Error("unexpected RPC")
			}
			if !before && mode == "parallel" && r.rpc == historyRPC && errors.Is(r.err, context.Canceled) {
				continue
			}
			status := 200
			if !before && scenario == "down" {
				status = 502
				if side.name == "proxy" && !errors.Is(r.err, syscall.ECONNREFUSED) {
					t.Error("expected refused connection")
				}
			}
			if r.status != status {
				t.Error("wrong HTTP status", r)
			}
		}
		t.Log(side.name, "retries", reads-1, "commits", commits)
		if initial != map[string]int{"serial": 1, "parallel": 1, "combined": 0}[mode] {
			t.Error("unexpected initial history count")
		}
		if commits != 1 || reads != 1+want || scenario == "recover" && history != 1 {
			t.Error("wrong counts")
		}
	}
}

// speculativeRead lets B finish its lookup only once the speculative
// history is in flight. A pinned replay always uses the original double.
type speculativeRead struct {
	*memory
	started chan struct{}
	stopped chan error
}

func (b *speculativeRead) ReadHistory(ctx context.Context, r *v.ReadHistoryRequest) (*v.ReadHistoryResponse, error) {
	if r.GetThroughVersion() != 0 {
		return b.memory.ReadHistory(ctx, r)
	}
	close(b.started)
	<-ctx.Done()
	b.stopped <- ctx.Err()
	return nil, ctx.Err()
}

func (b *speculativeRead) LookupDecision(ctx context.Context, r *v.LookupDecisionRequest) (*v.LookupDecisionResponse, error) {
	select {
	case <-b.started:
		return b.memory.LookupDecision(ctx, r)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
