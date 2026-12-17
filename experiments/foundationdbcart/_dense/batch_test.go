package main

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func (g *gateway) commitGroup(j int, reqs []*v.CommitDecisionRequest) groupResults {
	jobs := make([]*job, len(reqs))
	for i, r := range reqs {
		jobs[i] = &job{ctx: context.Background(), r: r}
	}
	return g.commitBatch(j, jobs)
}

func TestBatchMixed(t *testing.T) {
	g, b := pair(t, 1)
	bad := decision("bad", "id", 0, 2)
	bad.GetEvents()[1].SetData(make([]byte, maxValue))
	reject := decision("r", "id", 0, 0)
	reject.SetRejection([]byte("no"))
	huge := decision("huge", "id", 0, 0)
	huge.SetRejection(make([]byte, maxValue))
	reqs := []*v.CommitDecisionRequest{decision("a", "id", 0, 2), bad, decision("s", "id", 1, 1), reject, decision("e", "id", 0, 0), huge, decision("b", "id", 0, 3)}
	probe := &ambiguous{Transactor: g.db}
	g.db = probe
	got := g.commitGroup(0, reqs)
	if probe.attempts != 2 {
		t.Fatal(probe.attempts)
	}
	for i, r := range reqs {
		x := got[i]
		switch i {
		case 1, 5:
			if connect.CodeOf(x.err) != connect.CodeInvalidArgument {
				t.Fatal(i, x)
			}
		case 2:
			if connect.CodeOf(x.err) != connect.CodeAborted {
				t.Fatal(i, x)
			}
		default:
			if x.err != nil || !x.out.GetReplayed() || string(x.out.GetRejection()) != string(r.GetRejection()) || x.out.GetVersion() != uint64(len(r.GetEvents())) {
				t.Fatal(i, x)
			}
			want := ""
			if i == 0 {
				want = g.position(0, 2)
			}
			if i == 6 {
				want = g.position(0, 5)
			}
			if x.out.GetToken() != want {
				t.Fatal(i, x.out)
			}
		}
	}
	for _, id := range []string{"bad", "huge", "s"} {
		h, e := b.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamId: id}.Build())
		if e != nil || len(h.GetRecords()) != 0 {
			t.Fatal(h, e)
		}
	}
	p, e := b.Pull(t.Context(), v.PullRequest_builder{Subscriber: "test"}.Build())
	if e != nil || len(p.GetRecords()) != 5 {
		t.Fatal(p, e)
	}
	for i, r := range p.GetRecords() {
		if r.GetPosition() != g.position(0, uint64(i+1)) {
			t.Fatal(r)
		}
	}
	reqs[0].SetPayload(nil)
	again := g.commitGroup(0, []*v.CommitDecisionRequest{reqs[0], reqs[6], decision("bad", "id", 0, 1)})
	if connect.CodeOf(again[0].err) != connect.CodeInvalidArgument || !again[1].out.GetReplayed() || again[2].out.GetToken() != g.position(0, 6) {
		t.Fatal(again)
	}
}

func TestBatchRetry(t *testing.T) {
	g, b := pair(t, 1)
	probe := &interleave{Transactor: g.db, beforeCommit: func() {
		if _, e := b.CommitDecision(t.Context(), decision("a", "race", 0, 2)); e != nil {
			t.Fatal(e)
		}
	}}
	g.db = probe
	got := g.commitGroup(0, []*v.CommitDecisionRequest{decision("a", "id", 0, 1), decision("b", "id", 0, 2)})
	if probe.attempts != 2 || connect.CodeOf(got[0].err) != connect.CodeAborted || got[1].out.GetToken() != g.position(0, 4) {
		t.Fatal(got)
	}
}

func TestBatchQueue(t *testing.T) {
	g, _ := pair(t, 1)
	entered, release := make(chan struct{}), make(chan struct{})
	g.db = &interleave{Transactor: g.db, beforeCommit: func() { close(entered); <-release }}
	q := newBatcher(g, maxBatchWidth)
	g.writes = q
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { _, e := g.CommitDecision(ctx, decision("a", "id", 0, 1)); done <- e }()
	<-entered
	cancel()
	if <-done != context.Canceled {
		t.Fatal("in flight cancel")
	}
	queued, drop := context.WithCancel(t.Context())
	skipped, _ := q.enqueue(queued, decision("skip", "id", 0, 2))
	drop()
	var pending []chan answer
	for i := 1; i < 64; i++ {
		ch, e := q.enqueue(t.Context(), decision("a", "id", 0, 1))
		if e != nil {
			t.Fatal(e)
		}
		pending = append(pending, ch)
	}
	if _, e := g.CommitDecision(t.Context(), decision("full", "id", 0, 1)); connect.CodeOf(e) != connect.CodeResourceExhausted {
		t.Fatal(e)
	}
	close(release)
	q.close()
	if (<-skipped).err != context.Canceled {
		t.Fatal("queued cancel")
	}
	for _, ch := range pending {
		x := <-ch
		if !x.out.GetReplayed() || x.out.GetToken() != g.position(0, 1) {
			t.Fatal(x)
		}
	}
	if _, e := g.CommitDecision(t.Context(), decision("closed", "id", 0, 1)); connect.CodeOf(e) != connect.CodeUnavailable {
		t.Fatal(e)
	}
}

func TestBatchLimits(t *testing.T) {
	var jobs []*job
	for i := range 9 {
		jobs = append(jobs, &job{r: decision(string(rune(65+i)), "id", 0, 1)})
	}
	if width(jobs, maxBatchWidth) != 8 {
		t.Fatal("count")
	}
	jobs[2].r = jobs[0].r
	if width(jobs, maxBatchWidth) != 2 {
		t.Fatal("duplicate")
	}
	jobs[1].r = decision("b", "id", 0, 256)
	if width(jobs, maxBatchWidth) != 1 {
		t.Fatal("events")
	}
	jobs[1].r = decision("b", "id", 0, 1)
	jobs[0].size = 600000
	jobs[1].size = 600000
	if width(jobs, maxBatchWidth) != 1 {
		t.Fatal("bytes")
	}
}

type unavailableDB struct{ fdb.Transactor }

func (unavailableDB) Transact(func(fdb.Transaction) (any, error)) (any, error) {
	return nil, fdb.Error{Code: 1031}
}

func TestBatchUnavailable(t *testing.T) {
	g := &gateway{db: unavailableDB{}}
	got := g.commitGroup(0, []*v.CommitDecisionRequest{decision("a", "id", 0, 1), decision("b", "id", 0, 1)})
	if len(got) != 2 {
		t.Fatal(len(got))
	}
	for _, x := range got {
		if x.out != nil || connect.CodeOf(x.err) != connect.CodeUnavailable {
			t.Fatal(x)
		}
	}
}

// TestBatchBurst holds the first commit while a full group and a spill
// arrive. The second transaction must skip stale decisions without
// allocating positions, even when the following stream also appends.
func TestBatchBurst(t *testing.T) {
	checkBurst(t, 8, []int{1, 8, 1})
}

func TestBatchSerial(t *testing.T) {
	checkBurst(t, 1, []int{1, 1, 1, 1, 1, 1, 1, 1, 1, 1})
}

func checkBurst(t *testing.T, limit int, want []int) {
	g, b := pair(t, 1)
	entered, release := make(chan struct{}), make(chan struct{})
	db := &interleave{Transactor: g.db, beforeCommit: func() { close(entered); <-release }}
	g.db = db
	q := newBatcher(g, limit)
	var widths []int
	q.observe = func(jobs []*job) { widths = append(widths, len(jobs)) }
	enqueue := func(r *v.CommitDecisionRequest) chan answer {
		ch, e := q.enqueue(t.Context(), r)
		if e != nil {
			t.Fatal(e)
		}
		return ch
	}
	first := enqueue(decision("first", "id", 0, 1))
	<-entered
	staleEmpty := enqueue(decision("empty", "id", 1, 0))
	reject := decision("reject", "id", 1, 0)
	reject.SetRejection([]byte("no"))
	staleReject := enqueue(reject)
	var pending []chan answer
	for i := range 7 {
		pending = append(pending, enqueue(decision(fmt.Sprint(i), "id", 0, 2)))
	}
	close(release)
	q.close()
	if db.attempts != len(want) || !slices.Equal(widths, want) {
		t.Fatal(db.attempts, widths)
	}
	if x := <-first; x.err != nil || x.out.GetToken() != g.position(0, 1) {
		t.Fatal(x)
	}
	for _, ch := range []chan answer{staleEmpty, staleReject} {
		if x := <-ch; connect.CodeOf(x.err) != connect.CodeAborted {
			t.Fatal(x)
		}
	}
	for i, ch := range pending {
		if x := <-ch; x.err != nil || x.out.GetToken() != g.position(0, uint64(3+2*i)) {
			t.Fatal(i, x)
		}
	}
	for _, id := range []string{"empty", "reject"} {
		out, e := b.CommitDecision(t.Context(), decision(id, "id", 0, 1))
		if e != nil || out.GetReplayed() || out.GetVersion() != 1 {
			t.Fatal(id, out, e)
		}
	}
}
