package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	bothPath    = "/dense.private.v1.ReadService/ReadBoth"
	lookupPath  = urdrv1connect.ClusterServiceLookupDecisionProcedure
	historyPath = urdrv1connect.ClusterServiceReadHistoryProcedure
	commitPath  = urdrv1connect.ClusterServiceCommitDecisionProcedure
)

type nativeHTTP struct {
	base    http.RoundTripper
	before  func(*http.Request)
	discard func(string) bool
}

func (h nativeHTTP) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	r.Header.Set("Authorization", nativeToken)
	if h.before != nil {
		h.before(r)
	}
	resp, err := h.base.RoundTrip(r)
	if err == nil && resp.StatusCode == 200 && h.discard != nil && h.discard(r.URL.Path) {
		resp.Body.Close()
		return nil, io.ErrUnexpectedEOF
	}
	return resp, err
}

func nativeCommand(url, mode string, h nativeHTTP) *urdr.Command[cart, *load.AddItemRequest] {
	client := &http.Client{Transport: h}
	app := urdr.Connect(url, client)
	urdr.DenseReads(app, nil, mode, combinedClient(client, url))
	return load.NewLoadServiceAddItemCommand(urdr.NewStream[cart, *load.CartEvent](app, "cart"), cart.add)
}

func TestNativeReads(t *testing.T) {
	for _, mode := range []string{"serial", "parallel", "combined"} {
		t.Run(mode, func(t *testing.T) {
			g, err := open("native-"+mode, "cart", "source-"+mode, 1)
			if err != nil {
				t.Fatal(err)
			}
			mux := handler(g)
			checkMount(t, mux, 1<<20)
			server := httptest.NewServer(mux)
			defer server.Close()
			ctx := t.Context()
			base := server.Client().Transport
			cmd := func(h nativeHTTP) *urdr.Command[cart, *load.AddItemRequest] {
				h.base = base
				return nativeCommand(server.URL, mode, h)
			}
			check := func(key, sku string, n uint64, h nativeHTTP) {
				t.Helper()
				res, e := cmd(h).Execute(ctx, item("A", key, sku))
				token := ""
				if n > 0 {
					token = g.position(0, n)
				}
				if e != nil || res.Version != n || res.Token != token || res.State != cart(n*2) {
					t.Fatalf("%s: %+v %v", key, res, e)
				}
			}
			fail := func(key, sku string, code connect.Code) {
				t.Helper()
				_, e := cmd(nativeHTTP{}).Execute(ctx, item("A", key, sku))
				if connect.CodeOf(e) != code || code == connect.CodeFailedPrecondition && e.Error() != "failed_precondition: 0" {
					t.Fatal(key, e)
				}
			}
			var mu sync.Mutex
			paths := map[string]int{}
			// Hold the parallel lookup until both reads have entered HTTP.
			historyStarted := make(chan struct{})
			check("empty", "empty", 0, nativeHTTP{before: func(r *http.Request) {
				mu.Lock()
				paths[r.URL.Path]++
				if r.URL.Path == historyPath && paths[historyPath] == 1 {
					close(historyStarted)
				}
				mu.Unlock()
				if mode == "parallel" && r.URL.Path == lookupPath {
					select {
					case <-historyStarted:
					case <-ctx.Done():
					}
				}
			}})
			if mode == "combined" {
				if paths[bothPath] != 1 || paths[lookupPath]+paths[historyPath] != 0 {
					t.Fatal(paths)
				}
			} else if paths[lookupPath] != 1 || paths[historyPath] != 1 || paths[bothPath] != 0 {
				t.Fatal(paths)
			}
			fail("reject", "reject", connect.CodeFailedPrecondition)

			read := lookupPath
			if mode == "combined" {
				read = bothPath
			}
			for i, path := range []string{read, commitPath} {
				var lost atomic.Bool
				var commits atomic.Int32
				check(fmt.Sprint(i+1), "sku", uint64(i+1), nativeHTTP{
					before: func(r *http.Request) {
						if r.URL.Path == commitPath {
							commits.Add(1)
						}
					},
					discard: func(p string) bool { return p == path && lost.CompareAndSwap(false, true) },
				})
				if !lost.Load() || commits.Load() != 1 {
					t.Fatal(path, lost.Load(), commits.Load())
				}
			}

			// Both Apps must reach commit with the same ID before either can write.
			ready := make(chan struct{})
			var attempts atomic.Int32
			race := nativeHTTP{before: func(r *http.Request) {
				if r.URL.Path == commitPath {
					if attempts.Add(1) == 2 {
						close(ready)
					}
					select {
					case <-ready:
					case <-ctx.Done():
					}
				}
			}}
			var wg sync.WaitGroup
			for range 2 {
				wg.Go(func() {
					res, e := cmd(race).Execute(ctx, item("A", "3", "sku"))
					if e != nil || res.Version != 3 || res.State != 6 || res.Token != g.position(0, 3) {
						t.Error(res, e)
					}
				})
			}
			wg.Wait()
			if attempts.Load() != 2 {
				t.Fatal(attempts.Load())
			}
			for n := uint64(4); n <= 35; n++ {
				check(fmt.Sprint(n), "sku", n, nativeHTTP{})
			}

			// Force a cold replay at 34 after 35 exists. Inspect both pinned RPCs.
			var pins []uint64
			check("34", "sku", 34, nativeHTTP{before: func(r *http.Request) {
				if r.URL.Path != historyPath {
					return
				}
				data, e := io.ReadAll(r.Body)
				r.Body.Close()
				r.Body = io.NopCloser(bytes.NewReader(data))
				req := new(v.ReadHistoryRequest)
				if e != nil || proto.Unmarshal(data, req) != nil {
					t.Error("invalid history request")
					return
				}
				if req.GetThroughVersion() == 34 {
					mu.Lock()
					pins = append(pins, req.GetAfterVersion())
					mu.Unlock()
				}
			}})
			if len(pins) != 2 || pins[0] != 0 || pins[1] != 32 {
				t.Fatal(pins)
			}
			check("2", "sku", 2, nativeHTTP{})

			// Cancel after the Gateway has completed a real read but before the
			// client can consume it. No decision may reach commit.
			child, cancel := context.WithCancel(ctx)
			defer cancel()
			var canceled, committed atomic.Bool
			_, err = cmd(nativeHTTP{before: func(r *http.Request) {
				if r.URL.Path == commitPath {
					committed.Store(true)
				}
			},
				discard: func(p string) bool {
					if p == read {
						canceled.Store(true)
						cancel()
						return true
					}
					return false
				},
			}).Execute(child, item("A", "cancel", "sku"))
			if !canceled.Load() || committed.Load() || (!errors.Is(err, context.Canceled) && connect.CodeOf(err) != connect.CodeCanceled) {
				t.Fatal("cancel", err)
			}

			for _, n := range []uint64{1, 33} {
				restore := damageHistory(t, g, n)
				fail("miss", "sku", connect.CodeDataLoss)
				fail("34", "sku", connect.CodeDataLoss)
				fail("2", "different", connect.CodeInvalidArgument)
				fail("reject", "reject", connect.CodeFailedPrecondition)
				check("empty", "empty", 0, nativeHTTP{})
				if n == 33 {
					check("2", "sku", 2, nativeHTTP{})
				}
				restore()
			}
			auditNative(t, g, 35)
		})
	}
}

func damageHistory(t *testing.T, g *gateway, n uint64) func() {
	t.Helper()
	key := g.key("history", "A", n)
	set := func(data []byte) []byte {
		raw, e := g.db.Transact(func(tx fdb.Transaction) (any, error) {
			old := tx.Get(key).MustGet()
			tx.Set(key, data)
			return old, nil
		})
		if e != nil {
			t.Fatal(e)
		}
		return raw.([]byte)
	}
	old := set([]byte{0xff})
	return func() { set(old) }
}

func auditNative(t *testing.T, g *gateway, end uint64) {
	t.Helper()
	_, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		for kind, want := range map[string]uint64{"head": 1, "counter": 1, "history": end, "log": end, "outcome": end + 2} {
			rows := tx.GetRange(tuple.Tuple{"dense", g.domain, g.source, kind}, fdb.RangeOptions{}).GetSliceOrPanic()
			if uint64(len(rows)) != want {
				return nil, fmt.Errorf("%s: %d rows", kind, len(rows))
			}
		}
		for _, key := range []fdb.Key{g.key("head", "A"), g.key("counter", 0)} {
			if n, e := number(tx.Get(key).MustGet()); e != nil || n != end {
				return nil, gap()
			}
		}
		for after := uint64(0); after < end; after += pageSize {
			records, e := g.prefix(tx, 0, after, min(after+pageSize, end))
			if e != nil {
				return nil, e
			}
			for i, rec := range records {
				event := new(load.CartEvent)
				if rec.GetStreamId() != "A" || rec.GetVersion() != after+uint64(i)+1 || proto.Unmarshal(rec.GetEvent().GetData(), event) != nil || !proto.Equal(event, load.ItemAdded_builder{Sku: "sku", Quantity: 2}.CartEvent()) {
					return nil, gap()
				}
			}
		}
		for i := uint64(1); i <= end+2; i++ {
			key, sku, n, token := fmt.Sprint(i), "sku", i, g.position(0, i)
			if i > end {
				sku = []string{"empty", "reject"}[i-end-1]
				key, n, token = sku, 0, ""
			}
			req := item("A", "", sku)
			data, e := proto.MarshalOptions{Deterministic: true}.Marshal(req)
			if e != nil {
				return nil, e
			}
			hash := sha256.Sum256(data)
			out, e := saved(tx.Get(g.key("outcome", "A", "app/"+key)).MustGet(), string(req.ProtoReflect().Descriptor().FullName()), hash[:])
			if e != nil || out == nil || out.GetVersion() != n || out.GetToken() != token {
				return nil, fmt.Errorf("outcome %s: %v %v", key, out, e)
			}
			status := new(statuspb.Status)
			if sku == "reject" {
				if proto.Unmarshal(out.GetRejection(), status) != nil || status.GetCode() != int32(connect.CodeFailedPrecondition) || status.GetMessage() != "0" {
					return nil, gap()
				}
			} else if len(out.GetRejection()) != 0 {
				return nil, gap()
			}
		}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
