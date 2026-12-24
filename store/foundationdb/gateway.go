package foundationdb

import (
	"bytes"
	"context"
	"crypto/rand"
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
	"github.com/mashiro/urdr/internal/commandtoken"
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
	replica            replica
	blockEntries       int
	index              *decisionIndex
	db                 fdb.Transactor
	clusterFile        string
	domain, source     string
	tokens             commandtoken.Issuer
	shards             int
	outcomeRetention   time.Duration
	ephemeralRetention time.Duration
	maxGrantAge        time.Duration
	clock              atomic.Pointer[func() time.Time]
	turns              sync.Map
	polls              sync.Map // queueKey -> *queuePoll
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

// openGateway binds a source and shard count to a domain.
func openGateway(path, domain, source string, shards int) (*gateway, error) {
	return openGatewayWithOptions(path, domain, source, shards)
}

// openGatewayWithOptions binds a source and shard count to a domain with
// optional gateway settings.
func openGatewayWithOptions(path, domain, source string, shards int, opts ...Option) (*gateway, error) {
	// Tokens and replica positions encode the shard in one byte.
	if shards < 1 || shards > 256 || !valid(domain) || !valid(source) {
		return nil, errors.New("invalid layout")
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
		source:             source,
		shards:             shards,
		ephemeralRetention: ephemeralOutcomeRetention,
		maxGrantAge:        defaultMaxGrantAge,
	}
	var cfg config
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.outcomeRetention > 0 {
		g.outcomeRetention = max(cfg.outcomeRetention, minOutcomeRetention)
	}
	if cfg.maxGrantAge != nil && *cfg.maxGrantAge >= 0 {
		g.maxGrantAge = *cfg.maxGrantAge
	}
	if g.tokens, err = g.bind(context.Background()); err != nil {
		return nil, err
	}
	return g, nil
}

// Migrate verifies the binding that opening the gateway created.
func (g *gateway) Migrate(ctx context.Context) error {
	tokens, err := g.bind(ctx)
	if err != nil {
		return err
	}
	if tokens.Epoch() != g.tokens.Epoch() {
		return errors.New("the domain has another epoch than when it was opened")
	}
	return nil
}

// bind creates the immutable binding or verifies the existing one.
func (g *gateway) bind(ctx context.Context) (commandtoken.Issuer, error) {
	if err := ctx.Err(); err != nil {
		return commandtoken.Issuer{}, err
	}
	domain, source, shards := g.domain, g.source, g.shards
	layout, owner, config := binding(domain, source, shards)
	if len(config) > maxValue {
		return commandtoken.Issuer{}, errors.New("invalid layout")
	}
	raw, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		a, b, c := tx.Get(layout), tx.Get(owner), tx.Get(identityKey(domain))
		old, bound, identity := a.MustGet(), b.MustGet(), c.MustGet()
		if old == nil && bound == nil {
			identity = tuple.Tuple{rand.Text(), []byte(rand.Text())}.Pack()
			tx.Set(layout, config)
			tx.Set(owner, []byte(domain))
			tx.Set(identityKey(domain), identity)
		} else if !bytes.Equal(old, config) || string(bound) != domain {
			return nil, errors.New("layout mismatch")
		}
		return identity, nil
	})
	if err != nil {
		return commandtoken.Issuer{}, err
	}
	return decodeIdentity(source, raw.([]byte))
}

// identityKey holds the domain's epoch and the key that signs its command
// tokens. No client may learn the key.
func identityKey(domain string) fdb.Key { return tuple.Tuple{"dense", "identity", domain}.Pack() }

func decodeIdentity(source string, raw []byte) (commandtoken.Issuer, error) {
	fields, err := tuple.Unpack(raw)
	if err != nil || len(fields) != 2 {
		return commandtoken.Issuer{}, gap()
	}
	epoch, ok := fields[0].(string)
	key, keyed := fields[1].([]byte)
	if !ok || !keyed || epoch == "" || len(key) < 16 {
		return commandtoken.Issuer{}, gap()
	}
	return commandtoken.NewIssuer(source, epoch, key), nil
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
	if !validStream(ref) {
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
	if !validStream(ref) {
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

// Identity names the log and epoch that the Cell was opened on.
func (g *gateway) Identity(context.Context, *v.IdentityRequest) (*v.IdentityResponse, error) {
	return cellatomic.Identity(g.source, g.tokens.Epoch(), g.outcomeRetention, g.clockNow()), nil
}

func (g *gateway) LookupDecision(ctx context.Context, r *v.LookupDecisionRequest) (*v.LookupDecisionResponse, error) {
	if !validStream(streamRef(r)) || !valid(r.GetCommandId()) || !valid(r.GetCommand()) || len(r.GetPayload()) > maxValue {
		return nil, invalid()
	}
	if err := cellatomic.CheckSource(r, g.source); err != nil {
		return nil, err
	}

	var t timing
	defer func() { t.keep(ctx, timing.lookup) }()
	resp, err := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.LookupDecisionResponse, error) {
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
		out, err := g.outcome(ref, data, r.GetCommand(), r.GetPayload(), r.GetPrepared())
		if err == nil && out == nil {
			if err = cellatomic.CheckEpoch(r, g.tokens.Epoch()); err == nil {
				err = cellatomic.CheckLookupWindow(r, g.clockNow())
			}
		}
		if err != nil || out != nil {
			return v.LookupDecisionResponse_builder{Outcome: out}.Build(), err
		}
		if head == nil {
			return &v.LookupDecisionResponse{}, nil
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
	if cellatomic.ReasonOf(err) == cellatomic.ResendExpiredReason {
		out, unsettled := g.settled(ctx, []store.StreamRef{streamRef(r)}, r)
		if out != nil || unsettled != nil {
			return v.LookupDecisionResponse_builder{Outcome: oneDecision(out)}.Build(), unsettled
		}
	}
	if err == nil && !resp.HasOutcome() {
		resp.SetUndecidedCommandId(cellatomic.Undecided(r))
	}
	return resp, err
}

func oneDecision(out *v.CommitAtomicResponse) *v.CommitDecisionResponse {
	if out == nil {
		return nil
	}
	return v.CommitDecisionResponse_builder{Version: out.GetVersions()[0], Token: out.GetToken(), Rejection: out.GetRejection(), Replayed: out.GetReplayed(), Epoch: out.GetEpoch()}.Build()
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
	if !validStream(ref) || !valid(cmd) || !valid(r.GetCommand()) || expected > math.MaxInt64-n || n > 0 && len(r.GetRejection()) > 0 || len(r.GetPayload()) > maxValue {
		return invalid()
	}
	if err := cellatomic.CheckCommit(r, g.source, g.tokens.Epoch()); err != nil {
		return err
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

func validStream(ref store.StreamRef) bool { return cellatomic.ValidStream(ref.Type, ref.ID) }

func valid(s string) bool { return cellatomic.ValidName(s) }

// compactPosition validates a scoped token before storing it in SQL.
func (g *gateway) compactPosition(rec *v.ClusterRecord) ([]byte, error) {
	j := g.shard(streamRef(rec))
	s, err := g.stamp(j, rec.GetPosition())
	if err != nil {
		return nil, err
	}
	return append([]byte{byte(j)}, s.Bytes()...), nil
}

func binding(domain, source string, shards int) (fdb.Key, fdb.Key, []byte) {
	config := tuple.Tuple{23, source, shards}
	return tuple.Tuple{"dense", "layout", domain}.Pack(), tuple.Tuple{"dense", "source", source}.Pack(), config.Pack()
}

// Check verifies that storage still has the expected layout and source and
// that the log audit has not halted the cell.
func (g *gateway) Check(ctx context.Context) error {
	_, err := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*struct{}, error) {
		layoutKey, ownerKey, config := binding(g.domain, g.source, g.shards)
		layout, owner, audit := tx.Get(layoutKey), tx.Get(ownerKey), tx.Get(g.auditKey())
		identity := tx.Get(identityKey(g.domain))
		if !bytes.Equal(layout.MustGet(), config) || string(owner.MustGet()) != g.domain {
			return nil, gap()
		}
		if tokens, err := decodeIdentity(g.source, identity.MustGet()); err != nil || tokens.Epoch() != g.tokens.Epoch() {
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
