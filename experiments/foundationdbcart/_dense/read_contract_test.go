//go:build readcontract

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"google.golang.org/protobuf/proto"
)

func TestIssueOrder(t *testing.T) {
	for _, hit := range []bool{false, true} {
		trace := ""
		result, err := firstPage(t.Context(), func() func() (*v.CommitDecisionResponse, error) {
			trace += "O"
			return func() (*v.CommitDecisionResponse, error) {
				trace += "o"
				if hit {
					return new(v.CommitDecisionResponse), nil
				}
				return nil, nil
			}
		}, func() func() (uint64, error) {
			trace += "H"
			return func() (uint64, error) { trace += "h"; return 1, nil }
		}, func(n uint64) (*v.ReadHistoryResponse, error) {
			trace += "R"
			return new(v.ReadHistoryResponse), nil
		})
		want := "OHohR"
		if hit {
			want = "OHo"
		}
		if err != nil || trace != want || (result.Outcome != nil) != hit || (result.Page != nil) == hit {
			t.Fatal(trace, result, err)
		}
	}
}

type blocked struct {
	wait, deadline bool
	cancel         context.CancelFunc
	urdrv1connect.ClusterServiceClient
	started, stopped chan struct{}
}

func (b *blocked) ReadHistory(ctx context.Context, _ *v.ReadHistoryRequest) (*v.ReadHistoryResponse, error) {
	close(b.started)
	defer close(b.stopped)
	<-ctx.Done()
	return nil, ctx.Err()
}
func (b *blocked) LookupDecision(ctx context.Context, _ *v.LookupDecisionRequest) (*v.LookupDecisionResponse, error) {
	select {
	case <-b.started:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if b.wait {
		if !b.deadline {
			b.cancel()
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return nil, connect.NewError(connect.CodeInvalidArgument, "lookup")
}

func TestJoin(t *testing.T) {
	b := &blocked{started: make(chan struct{}), stopped: make(chan struct{})}
	app := urdr.Connect("http://unused", nil)
	urdr.DenseReads(app, b, "parallel", nil)
	cmd := load.NewLoadServiceAddItemCommand(urdr.NewStream[cart, *load.CartEvent](app, "cart"), cart.add)
	_, err := cmd.Execute(t.Context(), item("A", "key", "sku"))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	select {
	case <-b.stopped:
	default:
		t.Fatal("history still running")
	}
}

type counts struct{ lookup, history, combined, gets, ranges, commits int }
type memoryDecision struct {
	name    string
	payload []byte
	out     *v.CommitDecisionResponse
}

// memory serializes transaction snapshots, including one whole combined
// callback. Writes between pages and before commit are scheduled explicitly.
type memory struct {
	onLookup func()
	urdrv1connect.ClusterServiceClient
	mu sync.Mutex
	counts
	rows           []*v.ClusterRecord
	outcomes       map[string]memoryDecision
	beforeCommit   func()
	afterFirst     func()
	pinnedFailures int
	failLatest     error
	after          []uint64
	through        []uint64
}

func (m *memory) appendEvent(e *v.DecidedEvent) {
	m.rows = append(m.rows, v.ClusterRecord_builder{StreamId: "A", Version: uint64(len(m.rows) + 1), Event: e}.Build())
}

func (m *memory) seed(n int) {
	data, err := proto.Marshal(load.ItemAdded_builder{Sku: "seed", Quantity: 1}.CartEvent())
	if err != nil {
		panic(err)
	}
	for range n {
		m.appendEvent(v.DecidedEvent_builder{Data: data}.Build())
	}
}

func (m *memory) saved(id, name string, payload []byte) (*v.CommitDecisionResponse, error) {
	d, ok := m.outcomes[id]
	if !ok {
		return nil, nil
	}
	if d.name != name || !bytes.Equal(d.payload, payload) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "command ID reused")
	}
	out := proto.CloneOf(d.out)
	out.SetReplayed(true)
	return out, nil
}

func (m *memory) LookupDecision(_ context.Context, r *v.LookupDecisionRequest) (*v.LookupDecisionResponse, error) {
	if m.onLookup != nil {
		m.onLookup()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lookup++
	m.gets++
	out, err := m.saved(r.GetCommandId(), r.GetCommand(), r.GetPayload())
	return v.LookupDecisionResponse_builder{Outcome: out}.Build(), err
}

func (m *memory) ReadHistory(_ context.Context, r *v.ReadHistoryRequest) (*v.ReadHistoryResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.history++
	m.gets++
	return m.page(r.GetAfterVersion(), r.GetThroughVersion())
}

func (m *memory) page(after, through uint64) (*v.ReadHistoryResponse, error) {
	m.after = append(m.after, after)
	m.through = append(m.through, through)
	if through == 0 {
		if m.failLatest != nil && after == 0 {
			return nil, m.failLatest
		}
		through = uint64(len(m.rows))
	} else if m.pinnedFailures > 0 {
		m.pinnedFailures--
		return nil, connect.NewError(connect.CodeUnavailable, "pinned")
	}
	if after > through || through > uint64(len(m.rows)) {
		return nil, connect.NewError(connect.CodeOutOfRange, "bad pin")
	}
	return m.rangePage(after, through)
}
func (m *memory) rangePage(after, through uint64) (*v.ReadHistoryResponse, error) {
	m.ranges++
	page := v.ReadHistoryResponse_builder{ThroughVersion: through, Records: m.rows[after:min(after+32, through)]}.Build()
	if m.afterFirst != nil {
		m.afterFirst()
		m.afterFirst = nil
	}
	return page, nil
}

func (m *memory) readBoth(ctx context.Context, r *v.LookupDecisionRequest) (*urdr.DenseRead, error) {
	if m.onLookup != nil {
		defer m.onLookup()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.combined++
	return firstPage(ctx, func() func() (*v.CommitDecisionResponse, error) {
		m.gets++
		return func() (*v.CommitDecisionResponse, error) {
			return m.saved(r.GetCommandId(), r.GetCommand(), r.GetPayload())
		}
	}, func() func() (uint64, error) {
		m.gets++
		return func() (uint64, error) {
			m.after = append(m.after, 0)
			m.through = append(m.through, 0)
			return uint64(len(m.rows)), m.failLatest
		}
	}, func(n uint64) (*v.ReadHistoryResponse, error) { return m.rangePage(0, n) })
}

func (m *memory) CommitDecision(_ context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.commits++
	if m.beforeCommit != nil {
		m.beforeCommit()
		m.beforeCommit = nil
	}
	if out, err := m.saved(r.GetCommandId(), r.GetCommand(), r.GetPayload()); out != nil || err != nil {
		return out, err
	}
	if r.GetExpectedVersion() != uint64(len(m.rows)) {
		return nil, connect.NewError(connect.CodeAborted, "stale")
	}
	for _, e := range r.GetEvents() {
		m.appendEvent(e)
	}
	out := v.CommitDecisionResponse_builder{Version: uint64(len(m.rows)), Rejection: r.GetRejection()}.Build()
	if len(r.GetEvents()) > 0 {
		out.SetToken(fmt.Sprint(len(m.rows)))
	}
	if m.outcomes == nil {
		m.outcomes = make(map[string]memoryDecision)
	}
	m.outcomes[r.GetCommandId()] = memoryDecision{r.GetCommand(), r.GetPayload(), out}
	return out, nil
}

func (m *memory) stream(mode string, client urdrv1connect.ClusterServiceClient) *urdr.Stream[cart, *load.CartEvent] {
	app := urdr.Connect("http://unused", nil)
	urdr.DenseReads(app, client, mode, m.readBoth)
	return urdr.NewStream[cart, *load.CartEvent](app, "cart")
}

func modes(t *testing.T, fn func(*testing.T, string, *memory)) {
	for _, mode := range []string{"serial", "parallel", "combined"} {
		t.Run(mode, func(t *testing.T) { fn(t, mode, new(memory)) })
	}
}

func TestReads(t *testing.T) {
	for _, tc := range []struct {
		name, sku string
		hit       bool
		code      connect.Code
		want      [3]counts
	}{
		{"fresh", "sku", false, 0, [3]counts{{1, 1, 0, 2, 1, 1}, {1, 1, 0, 2, 1, 1}, {0, 0, 1, 2, 0, 1}}},
		{"zero", "empty", true, 0, [3]counts{{1, 0, 0, 1, 0, 0}, {1, 1, 0, 2, 1, 0}, {0, 0, 1, 2, 0, 0}}},
		{"rejection", "reject", true, connect.CodeFailedPrecondition, [3]counts{{1, 0, 0, 1, 0, 0}, {1, 1, 0, 2, 1, 0}, {0, 0, 1, 2, 0, 0}}},
		{"mismatch", "changed", true, connect.CodeInvalidArgument, [3]counts{{1, 0, 0, 1, 0, 0}, {1, 1, 0, 2, 1, 0}, {0, 0, 1, 2, 0, 0}}},
		{"replay", "sku", true, 0, [3]counts{{1, 1, 0, 2, 1, 0}, {1, 2, 0, 3, 2, 0}, {0, 1, 1, 3, 1, 0}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			modes(t, func(t *testing.T, mode string, m *memory) {
				decisions := 0
				cmd := load.NewLoadServiceAddItemCommand(m.stream(mode, m), func(c cart, ctx context.Context, r *load.AddItemRequest) ([]*load.CartEvent, error) {
					decisions++
					return c.add(ctx, r)
				})
				if tc.hit {
					sku := tc.sku
					if sku == "changed" {
						sku = "sku"
					}
					_, err := cmd.Execute(t.Context(), item("A", "key", sku))
					if err != nil && sku != "reject" {
						t.Fatal(err)
					}
					m.seed(2)
					m.counts = counts{}
					decisions = 0
				}
				res, err := cmd.Execute(t.Context(), item("A", "key", tc.sku))
				t.Log(m.counts)
				if m.counts != tc.want[map[string]int{"serial": 0, "parallel": 1, "combined": 2}[mode]] || decisions != m.commits {
					t.Fatal(m.counts, decisions)
				}
				if tc.code != 0 {
					if connect.CodeOf(err) != tc.code || tc.sku == "reject" && err.Error() != "failed_precondition: 0" {
						t.Fatal(err)
					}
				} else if err != nil || tc.sku == "empty" && (res.Version != 0 || res.State != 0 || res.Token != "") || tc.sku == "sku" && (res.Version != 1 || res.State != 2 || res.Token != "1") {
					t.Fatal(res, err)
				}
			})
		})
	}
}

func TestLostAndPinnedRetry(t *testing.T) {
	modes(t, func(t *testing.T, mode string, m *memory) {
		lost := &lostReply{ClusterServiceClient: m}
		m.pinnedFailures = 1
		cmd := load.NewLoadServiceAddItemCommand(m.stream(mode, lost), cart.add)
		res, err := cmd.Execute(t.Context(), item("A", "key", "sku"))
		t.Log(m.counts, m.through)
		if err != nil || res.State != 2 || res.Token != "1" || m.commits != 1 || len(m.rows) != 1 || m.lookup+m.combined != 2 || !slices.Equal(m.through[len(m.through)-2:], []uint64{1, 1}) {
			t.Fatal(res, err)
		}
	})
}

func TestPagedRace(t *testing.T) {
	modes(t, func(t *testing.T, mode string, m *memory) {
		m.seed(65)
		m.afterFirst = func() { m.seed(1) }
		var states []cart
		cmd := load.NewLoadServiceAddItemCommand(m.stream(mode, m), func(c cart, ctx context.Context, r *load.AddItemRequest) ([]*load.CartEvent, error) {
			states = append(states, c)
			return c.add(ctx, r)
		})
		res, err := cmd.Execute(t.Context(), item("A", "key", "sku"))
		t.Log(m.counts, m.after, m.through)
		want := []uint64{0, 32, 64, 65}
		if mode != "serial" {
			want = []uint64{0, 32, 64, 0, 65}
		}
		if err != nil || res.State != 68 || res.Version != 67 || !slices.Equal(states, []cart{65, 66}) || !slices.Equal(m.after, want) || !slices.Equal(m.through[0:3], []uint64{0, 65, 65}) {
			t.Fatal(res, err, states)
		}
	})
}

func TestLoaderAndCommitRace(t *testing.T) {
	modes(t, func(t *testing.T, mode string, m *memory) {
		loads := 0
		m.beforeCommit = func() { m.seed(1) }
		cmd := load.NewLoadServiceAddItemCommandWith(m.stream(mode, m), func(context.Context, *load.AddItemRequest) (int, error) {
			loads++
			if m.lookup != 1 || m.history != 0 || m.combined != 0 {
				t.Fatal(m.counts)
			}
			return loads, nil
		}, func(c cart, ctx context.Context, r *load.AddItemRequest, input int) ([]*load.CartEvent, error) {
			if input != 1 {
				t.Fatal(input)
			}
			return c.add(ctx, r)
		})
		for range 2 {
			res, err := cmd.Execute(t.Context(), item("A", "key", "sku"))
			if err != nil || res.State != 3 || res.Version != 2 {
				t.Fatal(res, err)
			}
		}
		t.Log(m.counts)
		if loads != 1 || m.counts != (counts{3, 3, 0, 6, 3, 2}) {
			t.Fatal(loads, m.counts)
		}
	})
}

func TestLookupPrecedence(t *testing.T) {
	modes(t, func(t *testing.T, mode string, m *memory) {
		cmd := load.NewLoadServiceAddItemCommand(m.stream(mode, m), cart.add)
		if _, err := cmd.Execute(t.Context(), item("A", "key", "sku")); err != nil {
			t.Fatal(err)
		}
		m.failLatest = connect.NewError(connect.CodeDataLoss, "history")
		for _, tc := range []struct {
			id, sku string
			code    connect.Code
		}{
			{"key", "changed", connect.CodeInvalidArgument}, {"key", "sku", 0}, {"new", "sku", connect.CodeDataLoss},
		} {
			m.counts = counts{}
			res, err := cmd.Execute(t.Context(), item("A", tc.id, tc.sku))
			t.Log(tc.id, tc.sku, m.counts)
			if tc.code == 0 && (err != nil || res.State != 2) || tc.code != 0 && connect.CodeOf(err) != tc.code || m.commits != 0 {
				t.Fatal(res, err)
			}
		}
	})
}

func TestCancel(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		b := &blocked{started: make(chan struct{}), stopped: make(chan struct{})}
		ctx, cancel := context.WithCancel(t.Context())
		want := context.Canceled
		if deadline {
			cancel()
			ctx, cancel = context.WithTimeout(t.Context(), 100*time.Millisecond)
			want = context.DeadlineExceeded
		}
		b.wait = true
		b.cancel = cancel
		b.deadline = deadline
		app := urdr.Connect("http://unused", nil)
		urdr.DenseReads(app, b, "parallel", nil)
		cmd := load.NewLoadServiceAddItemCommand(urdr.NewStream[cart, *load.CartEvent](app, "cart"), cart.add)
		_, err := cmd.Execute(ctx, item("A", "key", "sku"))
		cancel()
		if !errors.Is(err, want) {
			t.Fatal(err)
		}
		select {
		case <-b.stopped:
		default:
			t.Fatal("history still running")
		}
	}
}

func TestPrefixChange(t *testing.T) {
	modes(t, func(t *testing.T, mode string, m *memory) {
		stream := m.stream(mode, m)
		cmd := load.NewLoadServiceAddItemCommand(stream, cart.add)
		m.seed(1)
		// Populate the App's immutable prefix during lookup
		// but before executeRemote starts folding it.
		hook := func() {
			_, err := cmd.Execute(t.Context(), item("A", "", "empty"))
			if err != nil {
				t.Fatal(err)
			}
		}
		m.onLookup = hook
		res, err := cmd.Execute(t.Context(), item("A", "key", "sku"))
		t.Log(m.counts, m.after)
		if err != nil || res.State != 3 || res.Version != 2 || m.after[len(m.after)-1] != 1 {
			t.Fatal(res, err)
		}
	})
}

func TestChangedPrefixDropsPageError(t *testing.T) {
	modes(t, func(t *testing.T, mode string, m *memory) {
		cmd := load.NewLoadServiceAddItemCommand(m.stream(mode, m), cart.add)
		m.seed(1)
		if _, err := cmd.Execute(t.Context(), item("A", "", "empty")); err != nil {
			t.Fatal(err)
		}
		m.failLatest = connect.NewError(connect.CodeDataLoss, "discarded page")
		res, err := cmd.Execute(t.Context(), item("A", "key", "sku"))
		if err != nil || res.State != 3 {
			t.Fatal(res, err)
		}
	})
}

// holdCommit lets a second App commit after the first App has decided.
type holdCommit struct {
	urdrv1connect.ClusterServiceClient
	ready, release chan struct{}
}

func (h *holdCommit) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	close(h.ready)
	select {
	case <-h.release:
		return h.ClusterServiceClient.CommitDecision(ctx, r)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestCompetingReplay(t *testing.T) {
	modes(t, func(t *testing.T, mode string, m *memory) {
		hold := &holdCommit{m, make(chan struct{}), make(chan struct{})}
		first := load.NewLoadServiceAddItemCommand(m.stream(mode, hold), cart.add)
		second := load.NewLoadServiceAddItemCommand(m.stream(mode, m), cart.add)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var result urdr.Result[cart]
		var err error
		var wg sync.WaitGroup
		wg.Go(func() { result, err = first.Execute(ctx, item("A", "same", "sku")) })
		<-hold.ready
		for _, key := range []string{"same", "later"} {
			if _, e := second.Execute(ctx, item("A", key, "sku")); e != nil {
				cancel()
				wg.Wait()
				t.Fatal(e)
			}
		}
		close(hold.release)
		wg.Wait()
		t.Log(m.counts)
		if err != nil || result.State != 2 || result.Version != 1 || result.Token != "1" || len(m.rows) != 2 || m.commits != 3 || m.through[len(m.through)-1] != 1 {
			t.Fatal(result, err)
		}
	})
}

func TestNoOverlap(t *testing.T) {
	modes(t, func(t *testing.T, mode string, m *memory) {
		cmd := load.NewLoadServiceAddItemCommand(m.stream(mode, m), cart.add, urdr.WithExpectedVersion(func(*load.AddItemRequest) uint64 { return 1 }))
		if _, err := cmd.Execute(t.Context(), item("A", "key", "sku")); connect.CodeOf(err) != connect.CodeAborted || m.counts != (counts{1, 1, 0, 2, 1, 0}) {
			t.Fatal(err, m.counts)
		}
		m.seed(1)
		m.counts = counts{}
		if _, err := cmd.Execute(t.Context(), item("A", "", "sku")); err != nil || m.counts != (counts{0, 1, 0, 1, 1, 1}) {
			t.Fatal(err, m.counts)
		}
	})
}

func TestCancelBetweenGetsAndRange(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := firstPage(ctx, func() func() (*v.CommitDecisionResponse, error) {
		return func() (*v.CommitDecisionResponse, error) { cancel(); return nil, nil }
	}, func() func() (uint64, error) {
		return func() (uint64, error) { t.Fatal("waited on unused head"); return 0, nil }
	}, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestAlreadyCanceled(t *testing.T) {
	for _, mode := range []string{"parallel", "combined"} {
		m := new(memory)
		cmd := load.NewLoadServiceAddItemCommand(m.stream(mode, m), cart.add)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := cmd.Execute(ctx, item("A", "key", "sku"))
		if !errors.Is(err, context.Canceled) || m.counts != (counts{}) {
			t.Fatal(mode, err, m.counts)
		}
	}
}

func TestParallelEarlierHistory(t *testing.T) {
	m := new(memory)
	read := make(chan struct{})
	m.afterFirst = func() { close(read) }
	m.onLookup = func() {
		<-read
		m.mu.Lock()
		defer m.mu.Unlock()
		m.seed(1)
		m.onLookup = nil
	}
	cmd := load.NewLoadServiceAddItemCommand(m.stream("parallel", m), cart.add)
	res, err := cmd.Execute(t.Context(), item("A", "key", "sku"))
	t.Log(m.counts)
	if err != nil || res.State != 3 || res.Version != 2 || m.counts != (counts{2, 2, 0, 4, 2, 2}) {
		t.Fatal(res, err)
	}
}
