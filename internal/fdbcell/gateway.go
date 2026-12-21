//go:build fdb

package fdbcell

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

const (
	pageSize                  = 32
	maxValue                  = 64 << 10
	ephemeralOutcomeRetention = time.Hour
	minOutcomeRetention       = 10 * skew
	outcomePurgeBatch         = 4096
	outcomePurgeIdleInterval  = time.Hour
	outcomePurgeBusyInterval  = 500 * time.Millisecond
	defaultMaxGrantAge        = 5 * time.Minute
)

type gateway struct {
	hint               *readHint
	tail               *recentEvents
	replica            Replica
	blockEntries       int
	index              *decisionIndex
	db                 fdb.Transactor
	clusterFile        string
	domain, source     string
	types              []string
	shards             int
	outcomeRetention   time.Duration
	ephemeralRetention time.Duration
	maxGrantAge        time.Duration
	clock              atomic.Pointer[func() time.Time]
	turns              sync.Map
	polls              sync.Map // queueKey -> *queuePoll
}

// Option configures a FoundationDB gateway.
type Option func(*gateway)

// WithOutcomeRetention sets how long explicit command outcomes remain eligible
// for duplicate replay before expiry and background pruning (0 keeps explicit
// outcomes indefinitely). Positive values below 10s are raised to 10s to stay
// safely above clock skew.
func WithOutcomeRetention(d time.Duration) Option {
	return func(g *gateway) {
		if d > 0 {
			if d < minOutcomeRetention {
				d = minOutcomeRetention
			}
			g.outcomeRetention = d
		}
	}
}

// WithMaxGrantAge bounds how long one delivery grant can be renewed before
// RenewGrant rejects it with Aborted (default 5m; 0 disables the cap).
func WithMaxGrantAge(d time.Duration) Option {
	return func(g *gateway) {
		if d >= 0 {
			g.maxGrantAge = d
		}
	}
}

func (g *gateway) clockNow() time.Time {
	if fn := g.clock.Load(); fn != nil && *fn != nil {
		return (*fn)()
	}
	return time.Now()
}

func (g *gateway) setClock(fn func() time.Time) {
	if fn == nil {
		g.clock.Store(nil)
		return
	}
	g.clock.Store(&fn)
}

// Open binds an immutable stream type set and shard count to a domain.
func Open(path, domain, source string, shards int, types ...string) (*gateway, error) {
	return OpenWithOptions(path, domain, source, shards, types)
}

// OpenWithOptions binds an immutable stream type set and shard count to a
// domain with optional gateway settings.
func OpenWithOptions(path, domain, source string, shards int, types []string, opts ...Option) (*gateway, error) {
	// Tokens and replica positions encode the shard in one byte.
	if shards < 1 || shards > 256 || len(types) == 0 || !valid(domain) || !valid(source) {
		return nil, errors.New("invalid layout")
	}
	types = slices.Clone(types)
	slices.Sort(types)
	for i, typ := range types {
		if !valid(typ) || i > 0 && types[i-1] == typ {
			return nil, errors.New("invalid stream type")
		}
	}
	if err := fdb.APIVersion(740); err != nil {
		return nil, err
	}
	db, err := fdb.OpenDatabase(path)
	if err != nil {
		return nil, err
	}
	if err = db.Options().SetTransactionTimeout(5000); err != nil {
		return nil, err
	}
	if err = db.Options().SetTransactionRetryLimit(20); err != nil {
		return nil, err
	}

	g := &gateway{
		clusterFile:        path,
		blockEntries:       8,
		index:              newDecisionIndex(1 << 20),
		hint:               new(readHint),
		db:                 db,
		domain:             domain,
		types:              types,
		source:             source,
		shards:             shards,
		ephemeralRetention: ephemeralOutcomeRetention,
		maxGrantAge:        defaultMaxGrantAge,
	}
	for _, opt := range opts {
		opt(g)
	}
	if err := g.Migrate(context.Background()); err != nil {
		return nil, err
	}
	return g, nil
}

// Migrate creates the immutable binding or verifies the existing one.
func (g *gateway) Migrate(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	domain, source, types, shards := g.domain, g.source, g.types, g.shards
	layout, owner, config := binding(domain, source, types, shards)
	if len(config) > maxValue {
		return errors.New("invalid layout")
	}
	_, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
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
	return err
}

func (g *gateway) key(j int, kind string, parts ...tuple.TupleElement) fdb.Key {
	return append(tuple.Tuple{[]byte(g.domain), j, kind}, parts...).Pack()
}

func (g *gateway) shard(ref store.StreamRef) int { return int(store.Shard(ref, g.shards)) }

func (g *gateway) streamKey(kind tuple.TupleElement, ref store.StreamRef, parts ...tuple.TupleElement) fdb.Key {
	return g.streamKeyAt(g.shard(ref), kind, ref, parts...)
}

// streamKeyAt packs the stream and its suffix in one tuple. Leave room for
// the two suffix fields of an owner key without allocating another slice.
func (g *gateway) streamKeyAt(j int, kind tuple.TupleElement, ref store.StreamRef, parts ...tuple.TupleElement) fdb.Key {
	var fields [7]tuple.TupleElement
	key := append(tuple.Tuple(fields[:0]), []byte(g.domain), j, kind, ref.Type, ref.ID)
	return append(key, parts...).Pack()
}

func (g *gateway) accepts(ref store.StreamRef) bool {
	_, ok := slices.BinarySearch(g.types, ref.Type)
	return ok && valid(ref.ID)
}

func run[Tx, T any](ctx context.Context, runner func(func(Tx) (any, error)) (any, error), fn func(Tx) (*T, error)) (*T, error) {
	result, err := runner(func(tx Tx) (any, error) {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return fn(tx)
	})
	var fdbErr fdb.Error
	if errors.As(err, &fdbErr) {
		return nil, connect.NewError(connect.CodeUnavailable, "storage outcome unresolved").WithCause(err)
	}
	if err != nil {
		return nil, err
	}
	return result.(*T), nil
}

func invalid() error { return connect.NewError(connect.CodeInvalidArgument, "invalid request") }

func gap() error { return connect.NewError(connect.CodeDataLoss, "inconsistent stored prefix") }

func (g *gateway) ReadHistory(ctx context.Context, r *v.ReadHistoryRequest) (*v.ReadHistoryResponse, error) {
	return g.readWindow(ctx, r, pageSize)
}

// readWindow keeps the public page limit independent of in-process rebuild reads.
func (g *gateway) readWindow(ctx context.Context, r *v.ReadHistoryRequest, limit int) (*v.ReadHistoryResponse, error) {
	if limit < 1 || limit > widePageSize {
		return nil, invalid()
	}
	ref := streamRef(r)
	if !g.accepts(ref) {
		return nil, invalid()
	}
	var copies func() map[uint64]*v.ClusterRecord
	wantSnapshot := r.GetAfterVersion() == 0 && r.GetSnapshotStateVersion() != "" && valid(r.GetSnapshotStateVersion())
	if g.replica != nil && !wantSnapshot {
		// Start once outside the retry loop. Join even on an empty or invalid range.
		readCtx, cancel := context.WithCancel(ctx)
		ready := make(chan struct{})
		var rows map[uint64]*v.ClusterRecord
		after := r.GetAfterVersion()
		go func() { defer close(ready); rows = g.replica.Read(readCtx, ref, after, limit) }()
		defer func() { cancel(); <-ready }()
		copies = func() map[uint64]*v.ClusterRecord { <-ready; return rows }
	}

	return run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.ReadHistoryResponse, error) {
		headF := tx.Get(g.streamKey("head", ref))
		sv := r.GetSnapshotStateVersion()
		var snapF fdb.FutureByteSlice
		if r.GetAfterVersion() == 0 && sv != "" && valid(sv) {
			snapF = tx.Get(g.streamKey("snap", ref, sv))
		}
		raw := headF.MustGet()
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
		if snapF != nil {
			if snapVer, snapData, ok := decodeSnapshot(snapF.MustGet()); ok && snapVer <= through {
				snapMsg := v.StreamSnapshot_builder{StateVersion: sv, Version: snapVer, Data: snapData}.Build()
				if snapVer == through {
					return v.ReadHistoryResponse_builder{ThroughVersion: through, Snapshot: snapMsg}.Build(), nil
				}
				page, err := g.blockPage(tx, ref, snapVer, through, raw, nil, limit)
				if err != nil {
					return nil, err
				}
				page.SetSnapshot(snapMsg)
				return page, nil
			}
		}
		if after < through {
			return g.blockPage(tx, ref, after, through, raw, copies, limit)
		}
		return v.ReadHistoryResponse_builder{ThroughVersion: through}.Build(), nil
	})
}

// ReadStreamPage returns a bounded page of one stream's history in ascending
// or reverse order together with whether additional records remain.
func (g *gateway) ReadStreamPage(ctx context.Context, r *v.ReadStreamPageRequest) (*v.ReadStreamPageResponse, error) {
	ref := streamRef(r)
	if !g.accepts(ref) {
		return nil, invalid()
	}
	after := r.GetAfterVersion()
	before := r.GetBeforeVersion()
	if after > math.MaxInt64 || before > math.MaxInt64 {
		return nil, invalid()
	}
	if r.GetReverse() && after > 0 {
		return nil, invalid()
	}
	limit := widePageSize
	if reqLimit := int(r.GetLimit()); reqLimit > 0 && reqLimit < limit {
		limit = reqLimit
	}
	return run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.ReadStreamPageResponse, error) {
		raw := tx.Get(g.streamKey("head", ref)).MustGet()
		n, err := g.headNumber(raw)
		if err != nil {
			return nil, err
		}
		if r.GetReverse() {
			end := n
			if before > 0 {
				if before == 1 {
					end = 0
				} else if before-1 < end {
					end = before - 1
				}
			}
			if end == 0 {
				return v.ReadStreamPageResponse_builder{}.Build(), nil
			}
			startAfter := uint64(0)
			if end > uint64(limit) {
				startAfter = end - uint64(limit)
			}
			page, err := g.blockPage(tx, ref, startAfter, end, raw, nil, limit)
			if err != nil {
				return nil, err
			}
			recs := page.GetRecords()
			slices.Reverse(recs)
			recs = cellatomic.Page(recs)
			more := len(recs) > 0 && recs[len(recs)-1].GetVersion() > 1
			return v.ReadStreamPageResponse_builder{Records: recs, More: more}.Build(), nil
		}
		end := n
		if before > 0 {
			if before == 1 {
				end = 0
			} else if before-1 < end {
				end = before - 1
			}
		}
		if after >= end {
			return v.ReadStreamPageResponse_builder{}.Build(), nil
		}
		page, err := g.blockPage(tx, ref, after, end, raw, nil, limit)
		if err != nil {
			return nil, err
		}
		recs := cellatomic.Page(page.GetRecords())
		more := len(recs) > 0 && recs[len(recs)-1].GetVersion() < end
		return v.ReadStreamPageResponse_builder{Records: recs, More: more}.Build(), nil
	})
}

func saved(raw []byte, name string, payload []byte, now time.Time) (*v.CommitDecisionResponse, error) {
	if raw == nil {
		return nil, nil
	}
	prior, err := tuple.Unpack(raw)
	if err != nil || (len(prior) != 3 && len(prior) != 4) {
		return nil, gap()
	}
	if len(prior) == 4 {
		expiresAt, ok := prior[3].(int64)
		if !ok {
			return nil, gap()
		}
		if expiresAt > 0 && now.Unix() >= expiresAt {
			return nil, nil
		}
	}
	command, ok := prior[0].(string)
	digest, hashOK := prior[1].([]byte)
	data, dataOK := prior[2].([]byte)
	if !ok || !hashOK || !dataOK {
		return nil, gap()
	}
	hash := sha256.Sum256(payload)
	if name != command || !bytes.Equal(digest, hash[:]) {
		return nil, cellatomic.ReusedID()
	}
	out := new(v.CommitDecisionResponse)
	if proto.Unmarshal(data, out) != nil {
		return nil, gap()
	}
	out.SetReplayed(true)
	return out, nil
}

// outcomeExpired reports whether a raw stored outcome value has a finite expiry
// at or before now.
func outcomeExpired(raw []byte, now time.Time) bool {
	if len(raw) < 12 {
		return false
	}
	prior, err := tuple.Unpack(raw[12:])
	if err != nil || len(prior) != 4 {
		return false
	}
	expiresAt, ok := prior[3].(int64)
	return ok && expiresAt > 0 && now.Unix() >= expiresAt
}

func (g *gateway) LookupDecision(ctx context.Context, r *v.LookupDecisionRequest) (*v.LookupDecisionResponse, error) {
	if !g.accepts(streamRef(r)) || !valid(r.GetCommandId()) || !valid(r.GetCommand()) || len(r.GetPayload()) > maxValue {
		return nil, invalid()
	}

	var t timing
	defer func() { t.keep(ctx, timing.lookup) }()
	return run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.LookupDecisionResponse, error) {
		t.begin()
		ref := streamRef(r)
		j := g.shard(ref)
		prior := tx.Get(g.streamKeyAt(j, "outcome", ref, r.GetCommandId()))
		var head fdb.FutureByteSlice
		var snapF fdb.FutureByteSlice
		sv := r.GetSnapshotStateVersion()
		if r.HasHistoryAfterVersion() {
			head = tx.Get(g.streamKeyAt(j, "head", ref))
			if r.GetHistoryAfterVersion() == 0 && sv != "" && valid(sv) {
				snapF = tx.Get(g.streamKeyAt(j, "snap", ref, sv))
			}
		}
		t.issued = time.Now()
		data := prior.MustGet()
		t.read = time.Now()
		out, err := g.outcome(j, data, r.GetCommand(), r.GetPayload())
		if err != nil || out != nil || head == nil {
			return v.LookupDecisionResponse_builder{Outcome: out}.Build(), err
		}
		raw := head.MustGet()
		t.staged = time.Now()
		n, err := g.headNumber(raw)
		if err != nil {
			return nil, err
		}
		after := r.GetHistoryAfterVersion()
		if after > n {
			return nil, invalid()
		}
		var page *v.ReadHistoryResponse
		if snapF != nil {
			if snapVer, snapData, ok := decodeSnapshot(snapF.MustGet()); ok && snapVer <= n {
				snapMsg := v.StreamSnapshot_builder{StateVersion: sv, Version: snapVer, Data: snapData}.Build()
				if snapVer == n {
					page = v.ReadHistoryResponse_builder{ThroughVersion: n, Snapshot: snapMsg}.Build()
				} else {
					page, err = g.blockPage(tx, ref, snapVer, n, raw, nil, pageSize)
					if err == nil {
						page.SetSnapshot(snapMsg)
					}
				}
				return v.LookupDecisionResponse_builder{History: page}.Build(), err
			}
		}
		if after < n {
			page, err = g.blockPage(tx, ref, after, n, raw, nil, pageSize)
		} else {
			page = v.ReadHistoryResponse_builder{ThroughVersion: n}.Build()
		}
		return v.LookupDecisionResponse_builder{History: page}.Build(), err
	})
}

// decisionSize returns the serialized decision size excluding snapshots that
// exceed FDB's per-value cap and will not be stored.
func decisionSize(r *v.CommitDecisionRequest) int {
	size := proto.Size(r)
	if r.HasSnapshot() && 8+len(r.GetSnapshot().GetData()) > maxValue {
		size -= proto.Size(r.GetSnapshot())
	}
	return size
}

func (g *gateway) validateDecision(r *v.CommitDecisionRequest) error {
	ref, cmd := streamRef(r), r.GetCommandId()
	n := uint64(len(r.GetEvents()))
	expected := r.GetExpectedVersion()
	if !g.accepts(ref) || !valid(cmd) || !valid(r.GetCommand()) || expected > math.MaxInt64-n || n > 0 && len(r.GetRejection()) > 0 || len(r.GetPayload()) > maxValue {
		return invalid()
	}
	if n > 0 {
		if _, _, err := store.PositionSource(r.GetCausedBy()); err != nil {
			return connect.NewError(connect.CodeInvalidArgument, "invalid caused_by position")
		}
		if r.HasSnapshot() {
			snap := r.GetSnapshot()
			if !valid(snap.GetStateVersion()) || snap.GetVersion() != expected+n {
				return invalid()
			}
		}
	}
	if err := cellatomic.CheckEvents(r); err != nil {
		return err
	}
	if size := decisionSize(r); size > 1<<20 {
		return connect.Errorf(connect.CodeInvalidArgument, "decision size %d bytes exceeds limit %d", size, 1<<20)
	}
	return nil
}

func (g *gateway) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	if err := g.validateDecision(r); err != nil {
		return nil, err
	}
	return g.commitStamped(ctx, r)
}

func valid(s string) bool { return cellatomic.ValidName(s) }

// CompactPosition validates a scoped token before storing it in SQL.
func (g *gateway) CompactPosition(rec *v.ClusterRecord) ([]byte, error) {
	j := g.shard(streamRef(rec))
	s, err := g.stamp(j, rec.GetPosition())
	if err != nil {
		return nil, err
	}
	return append([]byte{byte(j)}, s.Bytes()...), nil
}

func binding(domain, source string, types []string, shards int) (fdb.Key, fdb.Key, []byte) {
	config := tuple.Tuple{18, source, shards}
	for _, typ := range types {
		config = append(config, typ)
	}
	return tuple.Tuple{"dense", "layout", domain}.Pack(), tuple.Tuple{"dense", "source", source}.Pack(), config.Pack()
}

// StreamTypes returns the types bound to the domain.
func (g *gateway) StreamTypes() []string { return slices.Clone(g.types) }

// Check verifies that storage still has the expected layout and source and
// that the log audit has not halted the cell.
func (g *gateway) Check(ctx context.Context) error {
	_, err := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*struct{}, error) {
		layoutKey, ownerKey, config := binding(g.domain, g.source, g.types, g.shards)
		layout, owner, audit := tx.Get(layoutKey), tx.Get(ownerKey), tx.Get(g.auditKey())
		if !bytes.Equal(layout.MustGet(), config) || string(owner.MustGet()) != g.domain {
			return nil, gap()
		}
		if string(audit.MustGet()) == "halt" {
			return nil, errAuditHalted
		}
		return &struct{}{}, nil
	})
	return err
}

// tupleChildren excludes a longer final string or byte slice whose next
// byte is NUL. Tuple encoding escapes that byte as 00 ff.
func tupleChildren(prefix fdb.Key) fdb.KeyRange {
	p := prefix[:len(prefix):len(prefix)]
	return fdb.KeyRange{Begin: append(p, 0), End: append(p, 0xff)}
}
