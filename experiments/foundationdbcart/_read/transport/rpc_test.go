package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
)

func TestPrivateRPC(t *testing.T) {
	m := new(memory)
	w := newWire(m, m.readBoth)
	client := w.client()
	req := v.LookupDecisionRequest_builder{StreamId: "A", CommandId: "id", Command: "add"}.Build()
	read, err := combinedClient(client, endpoint)(context.Background(), req)
	if err != nil || read.Page == nil || m.combined != 1 {
		t.Fatal(read, err)
	}
	req.SetPayload(make([]byte, maxValue+1))
	if _, err := combinedClient(client, endpoint)(t.Context(), req); connect.CodeOf(err) != connect.CodeInvalidArgument || m.combined != 1 {
		t.Fatal(err)
	}
}

const endpoint = "http://dense.invalid"
const token = nativeToken

type observation struct {
	path              string
	request, response int
	status            int
	span              trace.SpanID
}

type wire struct {
	mux         http.Handler
	auth        string
	mu          sync.Mutex
	calls       []observation
	seen        map[string]int
	deadlines   int
	historyDone chan struct{}
	dropPath    string
}

func newWire(g urdrv1connect.ClusterServiceHandler, read reader, options ...connecthttp.Option) *wire {
	w := &wire{auth: token, seen: map[string]int{}}
	srv := connect.NewServer(func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			w.mu.Lock()
			w.seen[spec.Procedure]++
			if _, ok := ctx.Deadline(); ok {
				w.deadlines++
			}
			w.mu.Unlock()
			return next(ctx, spec, stream)
		}
	})
	w.mux = privateHandler(srv, g, read, options...)
	return w
}

func (w *wire) client() *http.Client { return &http.Client{Transport: w} }

func (w *wire) RoundTrip(req *http.Request) (*http.Response, error) {
	data, err := io.ReadAll(req.Body)
	req.Body.Close()
	if err != nil {
		return nil, err
	}
	// Propagate cancellation, but require Connect to reconstruct the deadline.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop := context.AfterFunc(req.Context(), cancel)
	defer stop()
	r := httptest.NewRequestWithContext(ctx, req.Method, req.URL.String(), bytes.NewReader(data))
	r.Header = req.Header.Clone()
	r.Header.Set("Authorization", w.auth)
	rec := httptest.NewRecorder()
	w.mux.ServeHTTP(rec, r)
	w.mu.Lock()
	w.calls = append(w.calls, observation{r.URL.Path, len(data), rec.Body.Len(), rec.Code, trace.SpanContextFromContext(req.Context()).SpanID()})
	w.mu.Unlock()
	// Count both full bodies even when the lookup hit could cancel History.
	if w.historyDone != nil {
		switch r.URL.Path {
		case urdrv1connect.ClusterServiceLookupDecisionProcedure:
			<-w.historyDone
		case urdrv1connect.ClusterServiceReadHistoryProcedure:
			w.historyDone <- struct{}{}
		}
	}
	if rec.Code == 200 && w.drop(r.URL.Path) {
		return nil, io.ErrUnexpectedEOF
	}
	return rec.Result(), nil
}

func (w *wire) drop(path string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if path != w.dropPath {
		return false
	}
	w.dropPath = ""
	return true
}

func rpcApp(m *memory, g urdrv1connect.ClusterServiceClient, mode string) *urdr.App {
	w := newWire(g, m.readBoth)
	return w.app(mode)
}

func (w *wire) app(mode string, opts ...urdr.Option) *urdr.App {
	client := w.client()
	app := urdr.Connect(endpoint, client, opts...)
	urdr.DenseReads(app, nil, mode, combinedClient(client, endpoint))
	return app
}

func (w *wire) reset() {
	w.calls = nil
	clear(w.seen)
}

func (w *wire) report(t *testing.T, c counts) {
	t.Helper()
	observed := map[string]int{}
	var req, res, commitReq, commitRes int
	for _, call := range w.calls {
		observed[call.path]++
		if call.path == urdrv1connect.ClusterServiceCommitDecisionProcedure {
			commitReq += call.request
			commitRes += call.response
		} else {
			req += call.request
			res += call.response
		}
	}
	if !maps.Equal(observed, w.seen) || observed[urdrv1connect.ClusterServiceReadHistoryProcedure] != c.history ||
		observed[urdrv1connect.ClusterServiceLookupDecisionProcedure] != c.lookup ||
		observed[urdrv1connect.ClusterServiceCommitDecisionProcedure] != c.commits ||
		observed["/dense.private.v1.ReadService/ReadBoth"] != c.combined ||
		len(w.calls) != c.history+c.lookup+c.combined+c.commits {
		t.Fatal(observed, w.seen, c)
	}
	t.Logf("reads=%d request=%d response=%d commits=%d request=%d response=%d", len(w.calls)-c.commits, req, res, c.commits, commitReq, commitRes)
}

func TestAuthorization(t *testing.T) {
	modes(t, func(t *testing.T, mode string, m *memory) {
		w := newWire(m, m.readBoth)
		w.auth = "Bearer wrong"
		cmd := load.NewLoadServiceAddItemCommand(urdr.NewStream[cart, *load.CartEvent](w.app(mode), "cart"), cart.add)
		_, err := cmd.Execute(t.Context(), item("A", "key", "sku"))
		if connect.CodeOf(err) != connect.CodeUnauthenticated || len(w.seen) != 0 || len(w.calls) == 0 || m.counts != (counts{}) {
			t.Fatal(err, w.calls, w.seen, m.counts)
		}
		for _, call := range w.calls {
			if call.status != 401 {
				t.Fatal(call)
			}
		}
	})
}

func TestPartialError(t *testing.T) {
	m := new(memory)
	w := newWire(m, m.readBoth)
	req := v.LookupDecisionRequest_builder{StreamId: "A", CommandId: "id", Command: "add"}.Build()
	d, err := connectproto.NewErrorDetail(req)
	if err != nil {
		t.Fatal(err)
	}
	m.failLatest = connect.NewError(connect.CodeDataLoss, "page").WithDetail(d)
	read, err := combinedClient(w.client(), endpoint)(t.Context(), req)
	if err != nil || read.Page != nil || read.Outcome != nil || w.calls[0].status != 200 {
		t.Fatal(read, err)
	}
	e, ok := errors.AsType[*connect.Error](read.PageErr)
	if !ok || e.Code() != connect.CodeDataLoss || e.Message() != "page" || len(e.Details()) != 1 {
		t.Fatal(read.PageErr)
	}
	got, err := connectproto.UnmarshalErrorDetail(e.Details()[0])
	if err != nil || !proto.Equal(got, req) {
		t.Fatal(got, err)
	}
}

func TestLimits(t *testing.T) {
	m := new(memory)
	w := newWire(m, m.readBoth)
	read := combinedClient(w.client(), endpoint)
	id := strings.Repeat("a", 512)
	req := v.LookupDecisionRequest_builder{StreamId: id, CommandId: id, Command: id, Payload: make([]byte, maxValue)}.Build()
	if _, err := read(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	for _, set := range []func(*v.LookupDecisionRequest, string){(*v.LookupDecisionRequest).SetStreamId, (*v.LookupDecisionRequest).SetCommandId, (*v.LookupDecisionRequest).SetCommand} {
		for _, bad := range []string{"", id + "a"} {
			set(req, bad)
			if _, err := read(t.Context(), req); connect.CodeOf(err) != connect.CodeInvalidArgument || m.combined != 1 {
				t.Fatal(err, m.counts)
			}
			set(req, id)
		}
	}
}

func TestTransportLoss(t *testing.T) {
	modes(t, func(t *testing.T, mode string, m *memory) {
		w := newWire(m, m.readBoth)
		w.dropPath = urdrv1connect.ClusterServiceCommitDecisionProcedure
		cmd := load.NewLoadServiceAddItemCommand(urdr.NewStream[cart, *load.CartEvent](w.app(mode), "cart"), cart.add)
		result, err := cmd.Execute(t.Context(), item("A", "key", "sku"))
		if err != nil || result.State != 2 || result.Token != "1" || m.commits != 1 || len(m.rows) != 1 || m.lookup+m.combined != 2 || w.dropPath != "" {
			t.Fatal(result, err, m.counts)
		}
	})
}

func TestTransportJoin(t *testing.T) {
	b := &blocked{started: make(chan struct{}), stopped: make(chan struct{})}
	w := newWire(b, nil)
	cmd := load.NewLoadServiceAddItemCommand(urdr.NewStream[cart, *load.CartEvent](w.app("parallel"), "cart"), cart.add)
	_, err := cmd.Execute(t.Context(), item("A", "key", "sku"))
	if connect.CodeOf(err) != connect.CodeInvalidArgument || len(w.calls) != 2 {
		t.Fatal(err, w.calls)
	}
	select {
	case <-b.stopped:
	default:
		t.Fatal("history still running")
	}
}

func TestCombinedCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stopped := make(chan struct{})
	w := newWire(new(memory), func(server context.Context, _ *v.LookupDecisionRequest) (*urdr.DenseRead, error) {
		defer close(stopped)
		cancel()
		<-server.Done()
		return nil, server.Err()
	})
	cmd := load.NewLoadServiceAddItemCommand(urdr.NewStream[cart, *load.CartEvent](w.app("combined"), "cart"), cart.add)
	_, err := cmd.Execute(ctx, item("A", "key", "sku"))
	if connect.CodeOf(err) != connect.CodeCanceled || len(w.calls) != 1 {
		t.Fatal(err, w.calls)
	}
	select {
	case <-stopped:
	default:
		t.Fatal("combined still running")
	}
}

func TestSharedReadLimit(t *testing.T) {
	modes(t, func(t *testing.T, mode string, m *memory) {
		w := newWire(m, m.readBoth, connecthttp.WithReadMaxBytes(16))
		cmd := load.NewLoadServiceAddItemCommand(urdr.NewStream[cart, *load.CartEvent](w.app(mode), "cart"), cart.add)
		_, err := cmd.Execute(t.Context(), item("A", "key", "sku"))
		if connect.CodeOf(err) != connect.CodeResourceExhausted || m.lookup+m.combined+m.commits != 0 {
			t.Fatal(err, m.counts)
		}
	})
}

func TestCommandTelemetry(t *testing.T) {
	modes(t, func(t *testing.T, mode string, m *memory) {
		spans := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
		defer tp.Shutdown(t.Context())
		w := newWire(m, m.readBoth)
		app := w.app(mode, urdr.WithExtensions(func(x *urdr.Extender) { x.TracerProvider(tp) }))
		stream := urdr.NewStream[cart, *load.CartEvent](app, "cart")
		deny := true
		cmd := load.NewLoadServiceAddItemCommand(stream, cart.add, urdr.WithAuthorization(func(context.Context, *load.AddItemRequest) *connect.Error {
			if deny {
				return connect.NewError(connect.CodePermissionDenied, "denied")
			}
			return nil
		}))
		_, err := cmd.Execute(t.Context(), item("A", "key", "sku"))
		if connect.CodeOf(err) != connect.CodePermissionDenied || len(w.calls) != 0 {
			t.Fatal(err, w.calls)
		}
		deny = false
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, err := cmd.Execute(ctx, item("A", "key", "sku")); err != nil {
			t.Fatal(err)
		}
		ended := spans.Ended()
		if len(ended) != 2 || len(w.calls) == 0 || w.deadlines != len(w.calls) {
			t.Fatal(len(ended), w.calls, w.deadlines)
		}
		for i, want := range []string{"denied", "accepted"} {
			outcome := ""
			for _, a := range ended[i].Attributes() {
				if a.Key == "urdr.outcome" {
					outcome = a.Value.AsString()
				}
			}
			if !strings.HasPrefix(ended[i].Name(), "urdr.command ") || outcome != want {
				t.Fatal(ended[i].Name(), outcome)
			}
		}
		for _, call := range w.calls {
			if call.span != ended[1].SpanContext().SpanID() {
				t.Fatal("missing command span", call)
			}
		}
	})
}

func TestLostRead(t *testing.T) {
	modes(t, func(t *testing.T, mode string, m *memory) {
		w := newWire(m, m.readBoth)
		w.dropPath = urdrv1connect.ClusterServiceLookupDecisionProcedure
		if mode == "combined" {
			w.dropPath = "/dense.private.v1.ReadService/ReadBoth"
		}
		cmd := load.NewLoadServiceAddItemCommand(urdr.NewStream[cart, *load.CartEvent](w.app(mode), "cart"), cart.add)
		result, err := cmd.Execute(t.Context(), item("A", "key", "sku"))
		if err != nil || result.State != 2 || m.commits != 1 || m.lookup+m.combined != 2 || w.dropPath != "" {
			t.Fatal(result, err, m.counts)
		}
	})
}

func TestCombinedDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	stopped := make(chan struct{})
	w := newWire(new(memory), func(server context.Context, _ *v.LookupDecisionRequest) (*urdr.DenseRead, error) {
		defer close(stopped)
		<-server.Done()
		return nil, server.Err()
	})
	cmd := load.NewLoadServiceAddItemCommand(urdr.NewStream[cart, *load.CartEvent](w.app("combined"), "cart"), cart.add)
	_, err := cmd.Execute(ctx, item("A", "key", "sku"))
	if connect.CodeOf(err) != connect.CodeDeadlineExceeded || w.deadlines != 1 {
		t.Fatal(err, w.calls)
	}
	select {
	case <-stopped:
	default:
		t.Fatal("combined still running")
	}
}
