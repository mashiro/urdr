package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"math"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
)

type answer struct {
	out *v.CommitDecisionResponse
	err error
}

type job struct {
	ctx    context.Context
	r      *v.CommitDecisionRequest
	size   int
	queued time.Time
	done   chan answer
}

const maxBatchWidth = 8

type batcher struct {
	split   bool
	slot    int // -1 accepts every shard.
	limit   int
	g       *gateway
	mu      sync.Mutex
	queues  map[int][]*job // Presence means a drainer owns this queue.
	stopped bool
	workers sync.WaitGroup
	observe func([]*job)
}

func newBatcher(g *gateway, limit int) *batcher {
	if limit != 1 && limit != maxBatchWidth && !(g.stamped && limit == 32) {
		panic("unsupported batch width")
	}
	return &batcher{slot: -1, g: g, limit: limit, queues: make(map[int][]*job)}
}

func (q *batcher) close() {
	q.mu.Lock()
	q.stopped = true
	q.mu.Unlock()
	q.workers.Wait()
}

func (q *batcher) submit(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	defer trace.SpanFromContext(ctx).AddEvent("fdb.return")
	done, e := q.enqueue(ctx, r)
	if e != nil {
		return nil, e
	}
	select {
	case x := <-done:
		return x.out, x.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (q *batcher) enqueue(ctx context.Context, r *v.CommitDecisionRequest) (chan answer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	j := q.g.shard(r.GetStreamId())
	if q.slot >= 0 && j%2 != q.slot {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "wrong gateway for shard")
	}
	// An in-flight write can outlive its RPC.
	x := &job{ctx: ctx, r: proto.CloneOf(r), size: proto.Size(r), done: make(chan answer, 1)}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.stopped {
		return nil, connect.NewError(connect.CodeUnavailable, "gateway stopping")
	}
	// Partition only the local queue. The durable log shard remains j.
	queue := j
	if q.split {
		queue += int(crc32.ChecksumIEEE([]byte(r.GetStreamId()))%4) * q.g.shards
	}
	waiting, busy := q.queues[queue]
	if len(waiting) >= 64 {
		return nil, connect.NewError(connect.CodeResourceExhausted, "shard queue full")
	}
	x.queued = time.Now()
	trace.SpanFromContext(ctx).AddEvent("fdb.queued")
	q.queues[queue] = append(waiting, x)
	if !busy {
		q.workers.Go(func() { q.drain(j, queue) })
	}
	return x.done, nil
}

// width selects a FIFO prefix of validated requests without waiting for more.
func width(waiting []*job, limit int) int {
	seen := map[string]bool{}
	size, events := 0, 0
	for i, x := range waiting {
		id := x.r.GetStreamId()
		size += x.size
		events += len(x.r.GetEvents())
		if i == limit || seen[id] || size > 1<<20 || events > 256 {
			return i
		}
		seen[id] = true
	}
	return len(waiting)
}

func (q *batcher) drain(j, queue int) {
	for {
		q.mu.Lock()
		waiting := q.queues[queue]
		if len(waiting) == 0 {
			delete(q.queues, queue)
			q.mu.Unlock()
			return
		}
		n := width(waiting, q.limit)
		q.queues[queue] = waiting[n:]
		q.mu.Unlock()

		var active []*job
		for _, x := range waiting[:n] {
			if e := x.ctx.Err(); e != nil {
				x.done <- answer{err: e}
				continue
			}
			active = append(active, x)
		}
		if len(active) == 0 {
			continue
		}
		if q.observe != nil {
			q.observe(active)
		}
		for i, res := range q.g.commitBatch(j, active) {
			active[i].done <- res
		}
	}
}

type groupResults []answer

func (g *gateway) commitBatch(j int, jobs []*job) groupResults {
	if g.stamped {
		return g.commitStampedGroup(jobs, nil)
	}
	var spans []trace.Span
	for _, x := range jobs {
		if span := trace.SpanFromContext(x.ctx); span.IsRecording() {
			spans = append(spans, span)
		}
	}
	event := func(name string) {
		for _, span := range spans {
			span.AddEvent(name)
		}
	}
	var routes []ownerRoute
	if g.generation != 0 {
		routes = make([]ownerRoute, len(jobs))
		for i, x := range jobs {
			r := x.r
			routes[i] = g.route(r.GetStreamId())
		}
	}
	results, e := run(context.Background(), g.db.Transact, func(tx fdb.Transaction) (*groupResults, error) {
		event("fdb.attempt")
		for _, route := range routes {
			if err := g.checkOwner(tx, route); err != nil {
				return nil, err
			}
		}
		heads := make([]fdb.FutureByteSlice, len(jobs))
		outcomes := make([]fdb.FutureByteSlice, len(jobs))
		counter := g.key("counter", j)
		var tail fdb.FutureByteSlice
		for i, x := range jobs {
			r := x.r
			id := r.GetStreamId()
			heads[i] = tx.Get(g.key("head", id))
			outcomes[i] = tx.Get(g.key("outcome", id, r.GetCommandId()))
			if tail == nil && len(r.GetEvents()) > 0 {
				tail = tx.Get(counter)
			}
		}
		var base uint64
		var tailErr error
		if tail != nil {
			base, tailErr = number(tail.MustGet())
		}
		reads := make([]struct{ head, prior []byte }, len(jobs))
		for i := range reads {
			reads[i].head, reads[i].prior = heads[i].MustGet(), outcomes[i].MustGet()
		}
		event("fdb.reads_done")
		next := base
		answers := make(groupResults, len(jobs))
		for i, x := range jobs {
			r := x.r
			out, err := g.applyMember(tx, j, r, reads[i].head, reads[i].prior, next, tailErr)
			answers[i] = answer{out, err}
			if len(spans) > 0 && out.GetReplayed() {
				trace.SpanFromContext(x.ctx).AddEvent("fdb.replay")
			}
			if err == nil && !out.GetReplayed() {
				next += uint64(len(r.GetEvents()))
			}
		}
		if next != base {
			tx.Set(counter, binary.BigEndian.AppendUint64(nil, next))
		}
		event("fdb.staged")
		return &answers, nil
	})
	if e == nil {
		return *results
	}
	failed := make(groupResults, len(jobs))
	for i := range failed {
		failed[i].err = e
	}
	return failed
}

// applyMember stages all fallible encodings before the first mutation.
// A member error must leave no writes in the shared transaction.
func (g *gateway) applyMember(tx fdb.Transaction, j int, r *v.CommitDecisionRequest, head, prior []byte, base uint64, tailErr error) (*v.CommitDecisionResponse, error) {
	current, err := number(head)
	if err != nil {
		return nil, err
	}
	if prior != nil {
		return saved(prior, r.GetCommand(), r.GetPayload())
	}
	if current != r.GetExpectedVersion() {
		return nil, connect.NewError(connect.CodeAborted, "stale version")
	}
	id := r.GetStreamId()
	n := uint64(len(r.GetEvents()))
	out := v.CommitDecisionResponse_builder{Version: current + n, Rejection: r.GetRejection()}.Build()
	records := make([][]byte, n)
	if n > 0 {
		if tailErr != nil {
			return nil, tailErr
		}
		if base > math.MaxInt64-n {
			return nil, connect.NewError(connect.CodeResourceExhausted, "shard full")
		}
		now := g.now().UnixMicro()
		for i, event := range r.GetEvents() {
			off := uint64(i) + 1
			rec := v.ClusterRecord_builder{StreamId: id, Version: current + off, Command: r.GetCommand(), RecordedMicros: now, Position: g.position(j, base+off), Event: event}.Build()
			data, e := proto.Marshal(rec)
			if e != nil || len(data) > maxValue {
				return nil, invalid()
			}
			records[i] = data
		}
		out.SetToken(g.position(j, base+n))
	}
	hash := sha256.Sum256(r.GetPayload())
	data, err := proto.Marshal(out)
	if err != nil {
		return nil, err
	}
	raw := tuple.Tuple{r.GetCommand(), hash[:], data}.Pack()
	if len(raw) > maxValue {
		return nil, invalid()
	}
	for i, data := range records {
		off := uint64(i) + 1
		tx.Set(g.key("history", id, current+off), data)
		tx.Set(g.key("log", j, base+off), data)
	}
	if n > 0 {
		tx.Set(g.key("head", id), binary.BigEndian.AppendUint64(nil, current+n))
	}
	tx.Set(g.key("outcome", id, r.GetCommandId()), raw)
	return out, nil
}
