//go:build fdb

package fdbcell

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
	"google.golang.org/protobuf/proto"
)

const (
	pageSize = 32
	maxValue = 64 << 10
)

type gateway struct {
	hint                *readHint
	tail                *recentEvents
	replica             Replica
	blockEntries        int
	index               *decisionIndex
	db                  fdb.Transactor
	domain, typ, source string
	shards              int
	now                 func() time.Time
	turns               sync.Map
}

// OpenStream binds a fixed two-shard layout to a single stream type.
func OpenStream(path, domain, source, typ string) (*gateway, error) {
	const shards = 2
	if !valid(typ) || !valid(domain) || !valid(source) {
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
	layout, owner, config := binding(domain, source, typ, shards)
	_, err = db.Transact(func(tx fdb.Transaction) (any, error) {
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

	return &gateway{blockEntries: 8, index: newDecisionIndex(1 << 20), hint: new(readHint), db: db, domain: domain, typ: typ, source: source, shards: shards, now: time.Now}, nil
}

func (g *gateway) key(kind string, parts ...tuple.TupleElement) fdb.Key {
	return append(tuple.Tuple{[]byte(g.domain), kind}, parts...).Pack()
}

func (g *gateway) shard(id string) int {
	return int(store.Shard(store.StreamRef{Type: g.typ, ID: id}, g.shards))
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
	if g.replica != nil {
		// Start once outside the retry loop. Join even on an empty or invalid range.
		readCtx, cancel := context.WithCancel(ctx)
		ready := make(chan struct{})
		var rows map[uint64]*v.ClusterRecord
		after := r.GetAfterVersion()
		go func() { defer close(ready); rows = g.replica.Read(readCtx, id, after, limit) }()
		defer func() { cancel(); <-ready }()
		copies = func() map[uint64]*v.ClusterRecord { <-ready; return rows }
	}

	return run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.ReadHistoryResponse, error) {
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
		if after < through {
			return g.blockPage(tx, id, after, through, raw, copies, limit)
		}
		return v.ReadHistoryResponse_builder{ThroughVersion: through}.Build(), nil
	})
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

	return run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.LookupDecisionResponse, error) {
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
		if after < n {
			page, err = g.blockPage(tx, id, after, n, raw, nil, pageSize)
		} else {
			page = v.ReadHistoryResponse_builder{ThroughVersion: n}.Build()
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
	return g.commitStamped(ctx, r)
}

func valid(s string) bool { return len(s) > 0 && len(s) <= 512 }

// CompactPosition validates a scoped token before storing it in SQL.
func (g *gateway) CompactPosition(rec *v.ClusterRecord) ([]byte, error) {
	j := g.shard(rec.GetStreamId())
	s, err := g.stamp(j, rec.GetPosition())
	if err != nil {
		return nil, err
	}
	return append([]byte{byte(j)}, s.Bytes()...), nil
}

func binding(domain, source, typ string, shards int) (fdb.Key, fdb.Key, []byte) {
	return tuple.Tuple{"dense", "layout", domain}.Pack(), tuple.Tuple{"dense", "source", source}.Pack(), tuple.Tuple{16, typ, source, shards}.Pack()
}

// StreamType returns the type bound to the domain.
func (g *gateway) StreamType() string { return g.typ }

// Check verifies that storage still has the expected layout and source.
func (g *gateway) Check(ctx context.Context) error {
	_, err := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*struct{}, error) {
		layoutKey, ownerKey, config := binding(g.domain, g.source, g.typ, g.shards)
		layout, owner := tx.Get(layoutKey), tx.Get(ownerKey)
		if !bytes.Equal(layout.MustGet(), config) || string(owner.MustGet()) != g.domain {
			return nil, gap()
		}
		return &struct{}{}, nil
	})
	return err
}
