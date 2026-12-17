// Command gateway serves the existing ClusterService over a dense FDB log.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"flag"
	"log"
	"math"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/store"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
)

const (
	pageSize  = 32
	maxValue  = 64 << 10
	maxShards = 256
)

type gateway struct {
	hint                *readHint
	tail                *recentEvents
	replica             func(context.Context, string, uint64, int) map[uint64]*v.ClusterRecord
	stamped, indexed    bool
	widePull            bool
	rangeAudit          bool
	headProbe           bool
	hybrid              bool
	blockEntries        int
	commandFirst        bool
	shortKeys           bool
	index               *decisionIndex
	exactAudit          bool
	shardRead           bool
	db                  fdb.Transactor
	generation          uint64
	domain, typ, source string
	shards              int
	now                 func() time.Time
	windowed, adaptive  bool
	staged              bool
	auditPause          func()
	singleOnExpiry      bool
	moveBoundary        bool
	policies            sync.Map
	observed            func(name string, windowed, hit, changed bool)
	capSpare            bool
	spare               func(*spareSample)
	turns               sync.Map
	writes              *batcher
}

func main() {
	domain := flag.String("domain", "", "immutable domain")
	typ := flag.String("type", "cart", "stream type")
	source := flag.String("source", "", "unique durable source ID")
	shards := flag.Int("shards", store.DefaultShards, "fixed log width")
	addr := flag.String("listen", "127.0.0.1:8080", "HTTP address")
	var generation uint64
	flag.Func("owner-generation", "pin a guarded layout to this positive generation", func(raw string) error {
		n, err := strconv.ParseUint(raw, 10, 63)
		if err != nil || n == 0 || n >= math.MaxInt64 {
			return errors.New("invalid owner generation")
		}
		generation = n
		return nil
	})
	slot := flag.Int("write-slot", -1, "serialize writes for even (0) or odd (1) shards only")
	grouped := flag.Bool("batch", false, "coalesce queued writes per shard")
	limit := flag.Int("batch-width", maxBatchWidth, "maximum commands with -batch (1 or 8)")
	windowed := flag.Bool("pull-window", false, "probe eight shards before the remainder")
	adaptive := flag.Bool("pull-adaptive", false, "adapt prefetch to first-eight hits")
	audit := flag.Bool("audit-log", false, "check immutable stamped log copies and renew delivery every 30 seconds")
	flag.Parse()
	if os.Getenv("FDB_STAMPED") == "1" && (*slot >= 0 || *grouped) {
		log.Fatal("stamped layout requires independent writes")
	}
	if *slot < -1 || *slot > 1 {
		log.Fatal("write-slot must be -1, 0 or 1")
	}
	if *adaptive && *windowed {
		log.Fatal("choose one Pull mode")
	}
	if *limit != 1 && *limit != maxBatchWidth {
		log.Fatal("batch-width must be 1 or 8")
	}
	g, err := openLayout(*domain, *typ, *source, *shards, generation)
	if err != nil {
		log.Fatal(err)
	}
	if *audit {
		if !g.stamped {
			log.Fatal("audit requires stamped layout")
		}
		if os.Getenv("FDB_PACE") == "1" {
			g.auditPause = func() { time.Sleep(5 * time.Millisecond) }
		}
		for {
			started := time.Now()
			if err := g.auditLog(); err != nil {
				log.Fatal(err)
			}
			log.Printf("audited stamped log in %s", time.Since(started))
			time.Sleep(auditDelay(time.Since(started)))
		}
	}
	g.windowed = *windowed
	g.staged = *windowed && os.Getenv("FDB_STAGED") == "1"
	g.adaptive = *adaptive
	if *grouped || *slot >= 0 {
		g.writes = newBatcher(g, *limit)
		g.writes.slot = *slot
	}
	err = serveCapacity(*addr, handler(g), nil)
	if g.writes != nil {
		g.writes.close()
	}
	if err != nil {
		log.Fatal(err)
	}
}

func handler(g urdrv1connect.ClusterServiceHandler) http.Handler {
	srv := connect.NewServer()
	urdrv1connect.RegisterClusterServiceHandler(srv, g)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv, connecthttp.WithCompressMinBytes(1024))
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	return mux
}

func valid(s string) bool { return len(s) > 0 && len(s) <= 512 }

func open(domain, typ, source string, shards int) (*gateway, error) {
	return openLayout(domain, typ, source, shards, 0)
}

func openLayout(domain, typ, source string, shards int, generation uint64) (*gateway, error) {
	if shards == 0 {
		shards = store.DefaultShards
	}
	if !valid(domain) || !valid(typ) || !valid(source) || shards < 1 || shards > maxShards {
		return nil, errors.New("invalid layout")
	}
	fdb.MustAPIVersion(740)
	db, err := fdb.OpenDatabase("/tmp/fdb.cluster")
	if err != nil {
		return nil, err
	}
	if err = db.Options().SetTransactionTimeout(5000); err != nil {
		return nil, err
	}
	if err = db.Options().SetTransactionRetryLimit(20); err != nil {
		return nil, err
	}
	return bindLayout(db, domain, typ, source, shards, generation)
}

func bindLayout(db fdb.Transactor, domain, typ, source string, shards int, generation uint64) (*gateway, error) {
	layout := fdb.Key(tuple.Tuple{"dense", "layout", domain}.Pack())
	owner := fdb.Key(tuple.Tuple{"dense", "source", source}.Pack())
	// Layout 3 groups records by stream. Never open a family-first domain
	// with this encoding: its old heads and command outcomes would be invisible.
	config := tuple.Tuple{denseLayout, typ, source, shards}.Pack()
	stamped := os.Getenv("FDB_STAMPED") == "1"
	indexed := os.Getenv("FDB_INDEX") == "1"
	rangeAudit := os.Getenv("FDB_RANGE_AUDIT") == "1"
	headProbe := os.Getenv("FDB_HEAD_PROBE") == "1"
	hybrid := os.Getenv("FDB_HYBRID") == "1"
	entries := pageSize
	if os.Getenv("FDB_SMALL_HEAD") == "1" {
		if !hybrid {
			return nil, errors.New("small head requires hybrid layout")
		}
		entries = 8
	}
	commandFirst := os.Getenv("FDB_COMMAND_FIRST") == "1"
	shortKeys := os.Getenv("FDB_SHORT_KEYS") == "1"
	var decisions *decisionIndex
	if os.Getenv("FDB_DECISION_INDEX") == "1" {
		if !shortKeys || commandFirst {
			return nil, errors.New("decision index requires short stream-first keys")
		}
		decisions = newDecisionIndex(1 << 20)
	}
	if (shortKeys || commandFirst) && (!hybrid || entries != 8) {
		return nil, errors.New("short keys and command-first outcomes require the small hybrid head")
	}
	if hybrid && !headProbe {
		return nil, errors.New("hybrid requires head probe")
	}
	if headProbe && !rangeAudit {
		return nil, errors.New("head probe requires range audit")
	}
	if rangeAudit && (!stamped || indexed) {
		return nil, errors.New("range audit requires stamped full history")
	}
	if indexed && !stamped {
		return nil, errors.New("history index requires stamped layout")
	}
	if stamped {
		if generation != 0 || denseLayout != 1 {
			return nil, errors.New("incompatible stamped layout")
		}
		layoutID := 4
		if rangeAudit {
			layoutID = 6
			if headProbe {
				layoutID = 7
				if hybrid {
					layoutID = 11
					if entries != pageSize {
						layoutID = 12
						if shortKeys {
							layoutID = 14
							if decisions != nil {
								layoutID = 16
							}
						}
						if commandFirst {
							layoutID++
						}
					}
				}
			}
		}
		if indexed {
			layoutID = 5
		}
		config = tuple.Tuple{layoutID, typ, source, shards}.Pack()
	}
	if generation != 0 {
		config = tuple.Tuple{2, typ, source, shards, ownerBuckets}.Pack()
	}
	_, err := db.Transact(func(tx fdb.Transaction) (any, error) {
		a, b := tx.Get(layout), tx.Get(owner)
		old, bound := a.MustGet(), b.MustGet()
		if old == nil && bound == nil {
			tx.Set(layout, config)
			tx.Set(owner, []byte(domain))
		} else if !bytes.Equal(old, config) || string(bound) != domain {
			return nil, errors.New("layout mismatch")
		}
		return nil, nil
	})
	if err != nil {
		return nil, err
	}
	return &gateway{
		stamped: stamped, indexed: indexed, rangeAudit: rangeAudit, headProbe: headProbe, hybrid: hybrid, blockEntries: entries, commandFirst: commandFirst, shortKeys: shortKeys, index: decisions,
		shardRead:  rangeAudit && os.Getenv("FDB_SHARD_READ") == "1",
		exactAudit: rangeAudit && os.Getenv("FDB_EXACT_AUDIT") == "1",
		widePull:   stamped && os.Getenv("FDB_WIDE_PULL") == "1",
		db:         db, generation: generation, domain: domain, typ: typ, source: source, shards: shards, now: time.Now,
	}, nil
}

func (g *gateway) key(kind string, parts ...tuple.TupleElement) fdb.Key {
	if g.commandFirst && kind == "outcome" && len(parts) == 2 {
		return g.familyKey(kind, parts[1], parts[0])
	}
	if g.rangeAudit && kind == "history" && len(parts) > 0 {
		return g.familyKey(kind, append(tuple.Tuple{g.shard(parts[0].(string))}, parts...)...)
	}
	// Keep the three random writes adjacent. Guarded moves still copy
	// family ranges, and delivery still scans the log in shard order.
	if denseLayout == 3 && g.generation == 0 && (kind == "head" || kind == "history" || kind == "outcome") {
		return append(tuple.Tuple{"dense", g.domain, g.source, "stream", parts[0], kind}, parts[1:]...).Pack()
	}
	return g.familyKey(kind, parts...)
}

func (g *gateway) familyKey(kind string, parts ...tuple.TupleElement) fdb.Key {
	// The durable domain binding fixes the source. A byte string keeps
	// these keys separate from all text-prefixed metadata and older layouts.
	if g.shortKeys {
		return append(tuple.Tuple{[]byte(g.domain), kind}, parts...).Pack()
	}
	return append(tuple.Tuple{"dense", g.domain, g.source, kind}, parts...).Pack()
}

func (g *gateway) shard(id string) int {
	return int(store.Shard(store.StreamRef{Type: g.typ, ID: id}, g.shards))
}

func (g *gateway) position(j int, q uint64) string {
	return store.ScopePosition(g.source, store.EventKey{Shard: int16(j), Seq: q}.String())
}

func run[Tx, T any](ctx context.Context, runner func(func(Tx) (any, error)) (any, error), fn func(Tx) (*T, error)) (*T, error) {
	result, err := runner(func(tx Tx) (any, error) {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return fn(tx)
	})
	if _, ok := err.(fdb.Error); ok {
		return nil, connect.NewError(connect.CodeUnavailable, "storage outcome unresolved").WithCause(err)
	}
	if err != nil {
		return nil, err
	}
	return result.(*T), nil
}

func invalid() error { return connect.NewError(connect.CodeInvalidArgument, "invalid request") }

func gap() error { return connect.NewError(connect.CodeDataLoss, "inconsistent stored prefix") }

func number(raw []byte) (uint64, error) {
	if raw == nil {
		return 0, nil
	}
	if len(raw) != 8 {
		return 0, gap()
	}
	n := binary.BigEndian.Uint64(raw)
	if n == 0 || n > math.MaxInt64 {
		return 0, gap()
	}
	return n, nil
}

func (g *gateway) ReadHistory(ctx context.Context, r *v.ReadHistoryRequest) (*v.ReadHistoryResponse, error) {
	return g.readWindow(ctx, r, pageSize)
}

// readWindow keeps the public page limit independent of in-process rebuild reads.
func (g *gateway) readWindow(ctx context.Context, r *v.ReadHistoryRequest, limit int) (*v.ReadHistoryResponse, error) {
	if limit < 1 || limit > widePageSize {
		return nil, invalid()
	}
	id := r.GetStreamId()
	if !valid(id) {
		return nil, invalid()
	}
	var copies func() map[uint64]*v.ClusterRecord
	if g.hybrid && g.replica != nil {
		// Start once outside the retry loop. Join even on an empty or invalid range.
		readCtx, cancel := context.WithCancel(ctx)
		ready := make(chan struct{})
		var rows map[uint64]*v.ClusterRecord
		after := r.GetAfterVersion()
		go func() { defer close(ready); rows = g.replica(readCtx, id, after, limit) }()
		defer func() { cancel(); <-ready }()
		copies = func() map[uint64]*v.ClusterRecord { <-ready; return rows }
	}
	route := g.route(id)
	return run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.ReadHistoryResponse, error) {
		if err := g.checkOwner(tx, route); err != nil {
			return nil, err
		}
		raw := tx.Get(g.key("head", id)).MustGet()
		n, err := g.headNumber(raw)
		if err != nil {
			return nil, err
		}
		through := r.GetThroughVersion()
		if through == 0 {
			through = n
		}
		after := r.GetAfterVersion()
		if after > through {
			return nil, invalid()
		}
		if through > n {
			return nil, connect.NewError(connect.CodeOutOfRange, "missing version")
		}
		if g.hybrid && after < through {
			return g.blockPage(tx, id, after, through, raw, copies, limit)
		}
		return g.rangeWindow(tx, id, after, through, limit)
	})
}

func (g *gateway) denseRange(tx fdb.ReadTransaction, id string, after, through uint64) (*v.ReadHistoryResponse, error) {
	return g.rangeWindow(tx, id, after, through, pageSize)
}

func (g *gateway) rangeWindow(tx fdb.ReadTransaction, id string, after, through uint64, limit int) (*v.ReadHistoryResponse, error) {
	// Guarded layouts must still validate the history origin on empty reads.
	if after == through && g.generation == 0 {
		return v.ReadHistoryResponse_builder{ThroughVersion: through}.Build(), nil
	}
	if g.hybrid {
		return g.blockPage(tx, id, after, through, tx.Get(g.key("head", id)).MustGet(), nil, limit)
	}
	rows := tx.GetRange(fdb.KeyRange{Begin: g.key("history", id, after+1), End: g.key("history", id, through+1)}, fdb.RangeOptions{Limit: limit}).GetSliceOrPanic()
	if uint64(len(rows)) != min(uint64(limit), through-after) {
		return nil, gap()
	}
	origin, err := g.historyOrigin(tx, id)
	if err != nil {
		return nil, err
	}
	var bodies []fdb.FutureByteSlice
	if g.indexed {
		// Start the whole page before waiting for any log row.
		j := g.shard(id)
		for _, row := range rows {
			if len(row.Value) != indexSize {
				return nil, gap()
			}
			s := decodeStamp(row.Value[:12])
			bodies = append(bodies, tx.Get(g.key("log", j, s)))
		}
	}
	var records []*v.ClusterRecord
	for i, row := range rows {
		rec := new(v.ClusterRecord)
		version := after + uint64(i) + 1
		data := row.Value
		if g.indexed {
			data = bodies[i].MustGet()
			if !bytes.Equal(g.historyValue(data), row.Value[12:]) {
				return nil, gap()
			}
		} else if g.stamped {
			if len(data) < 12 {
				return nil, gap()
			}
			data = data[12:]
		}
		if !bytes.Equal(row.Key, g.key("history", id, version)) || proto.Unmarshal(data, rec) != nil || rec.GetStreamId() != id || rec.GetVersion() != version || !rec.HasEvent() {
			return nil, gap()
		}
		if g.stamped {
			if rec.GetPosition() != "" {
				return nil, gap()
			}
			rec.SetPosition(g.token(g.shard(id), row.Value[:12]))
			records = append(records, rec)
			continue
		}
		cell := g
		if version <= origin.through {
			cell = origin.source
			staged := append(origin.stage, cell.familyKey("history", id, version)...)
			if !bytes.Equal(row.Value, tx.Get(staged).MustGet()) {
				return nil, gap()
			}
		}
		k, e := store.ParseEventKey(rec.GetPosition())
		if e != nil || k.IsZero() || rec.GetPosition() != cell.position(cell.shard(id), k.Seq) {
			return nil, gap()
		}
		records = append(records, rec)
	}
	return v.ReadHistoryResponse_builder{ThroughVersion: through, Records: records}.Build(), nil
}

func saved(raw []byte, name string, payload []byte) (*v.CommitDecisionResponse, error) {
	if raw == nil {
		return nil, nil
	}
	prior, err := tuple.Unpack(raw)
	if err != nil || len(prior) != 3 {
		return nil, gap()
	}
	command, ok := prior[0].(string)
	digest, hashOK := prior[1].([]byte)
	data, dataOK := prior[2].([]byte)
	if !ok || !hashOK || !dataOK {
		return nil, gap()
	}
	hash := sha256.Sum256(payload)
	if name != command || !bytes.Equal(digest, hash[:]) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "command ID reused")
	}
	out := new(v.CommitDecisionResponse)
	if proto.Unmarshal(data, out) != nil {
		return nil, gap()
	}
	out.SetReplayed(true)
	return out, nil
}

func (g *gateway) LookupDecision(ctx context.Context, r *v.LookupDecisionRequest) (*v.LookupDecisionResponse, error) {
	if !valid(r.GetStreamId()) || !valid(r.GetCommandId()) || !valid(r.GetCommand()) || len(r.GetPayload()) > maxValue {
		return nil, invalid()
	}
	route := g.route(r.GetStreamId())
	return run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.LookupDecisionResponse, error) {
		if err := g.checkOwner(tx, route); err != nil {
			return nil, err
		}
		id := r.GetStreamId()
		prior := tx.Get(g.key("outcome", id, r.GetCommandId()))
		var head fdb.FutureByteSlice
		if r.HasHistoryAfterVersion() {
			head = tx.Get(g.key("head", id))
		}
		out, err := g.outcome(g.shard(id), prior.MustGet(), r.GetCommand(), r.GetPayload())
		if err != nil || out != nil || head == nil {
			return v.LookupDecisionResponse_builder{Outcome: out}.Build(), err
		}
		raw := head.MustGet()
		n, err := g.headNumber(raw)
		if err != nil {
			return nil, err
		}
		after := r.GetHistoryAfterVersion()
		if after > n {
			return nil, invalid()
		}
		var page *v.ReadHistoryResponse
		if g.hybrid && after < n {
			page, err = g.blockPage(tx, id, after, n, raw, nil, pageSize)
		} else {
			page, err = g.denseRange(tx, id, after, n)
		}
		return v.LookupDecisionResponse_builder{History: page}.Build(), err
	})
}

func validateDecision(r *v.CommitDecisionRequest) error {
	id, cmd := r.GetStreamId(), r.GetCommandId()
	n := uint64(len(r.GetEvents()))
	expected := r.GetExpectedVersion()
	if !valid(id) || !valid(cmd) || !valid(r.GetCommand()) || n > 256 || expected > math.MaxInt64-n || n > 0 && len(r.GetRejection()) > 0 || len(r.GetPayload()) > maxValue || proto.Size(r) > 1<<20 {
		return invalid()
	}
	for _, e := range r.GetEvents() {
		if !valid(e.GetEventCase()) {
			return invalid()
		}
	}
	return nil
}

func (g *gateway) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	if err := validateDecision(r); err != nil {
		return nil, err
	}
	id, cmd := r.GetStreamId(), r.GetCommandId()
	n := uint64(len(r.GetEvents()))
	expected := r.GetExpectedVersion()
	if g.writes != nil {
		return g.writes.submit(ctx, r)
	}
	if g.stamped {
		return g.commitStamped(ctx, r)
	}
	j := g.shard(id)
	route := g.route(id)
	// Transact owns commit and backoff. A new callback marks a retry.
	span := trace.SpanFromContext(ctx)
	defer span.AddEvent("fdb.return")
	return run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.CommitDecisionResponse, error) {
		span.AddEvent("fdb.attempt")
		if err := g.checkOwner(tx, route); err != nil {
			return nil, err
		}
		head, key, counter := g.key("head", id), g.key("outcome", id, cmd), g.key("counter", j)
		h, o := tx.Get(head), tx.Get(key)
		var tail fdb.FutureByteSlice
		if n > 0 {
			tail = tx.Get(counter)
		}
		current, err := number(h.MustGet())
		if err != nil {
			return nil, err
		}
		if prior := o.MustGet(); prior != nil {
			span.AddEvent("fdb.replay")
			return saved(prior, r.GetCommand(), r.GetPayload())
		}
		if current != expected {
			return nil, connect.NewError(connect.CodeAborted, "stale version")
		}
		var base uint64
		if n > 0 {
			base, err = number(tail.MustGet())
			if err != nil {
				return nil, err
			}
			if base > math.MaxInt64-n {
				return nil, connect.NewError(connect.CodeResourceExhausted, "shard full")
			}
		}
		span.AddEvent("fdb.reads_done")
		out := v.CommitDecisionResponse_builder{Version: current + n, Rejection: r.GetRejection()}.Build()
		if n > 0 {
			tx.Set(counter, binary.BigEndian.AppendUint64(nil, base+n))
			tx.Set(head, binary.BigEndian.AppendUint64(nil, current+n))
			now := g.now().UnixMicro()
			for i, event := range r.GetEvents() {
				off := uint64(i) + 1
				rec := v.ClusterRecord_builder{StreamId: id, Version: current + off, Command: r.GetCommand(), RecordedMicros: now, Position: g.position(j, base+off), Event: event}.Build()
				data, err := proto.Marshal(rec)
				if err != nil || len(data) > maxValue {
					return nil, invalid()
				}
				tx.Set(g.key("history", id, current+off), data)
				tx.Set(g.key("log", j, base+off), data)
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
		tx.Set(key, raw)
		span.AddEvent("fdb.staged")
		return out, nil
	})
}
