package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
	"google.golang.org/protobuf/proto"
)

type service struct {
	windows                          atomic.Pointer[window]
	db                               fdb.Transactor
	retries, conflicts, events, acks atomic.Int64
}

func openService() *service {
	fdb.MustAPIVersion(740)
	db, err := fdb.OpenDatabase("/tmp/fdb.cluster")
	if err != nil {
		panic(err)
	}
	if err = db.Options().SetTransactionTimeout(15000); err != nil {
		panic(err)
	}
	return &service{db: db}
}

// Read-only operations need no commit future. Keep the same retry and
// cancellation handling for both FDB transaction runners.
func transact[Tx, T any](ctx context.Context, s *service, run func(func(Tx) (any, error)) (any, error), fn func(Tx) (T, error)) (T, error) {
	var result T
	first := true
	_, err := run(func(tx Tx) (any, error) {
		if !first {
			s.retries.Add(1)
		}
		first = false
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var e error
		result, e = fn(tx)
		return nil, e
	})
	if _, ok := err.(fdb.Error); ok {
		return result, connect.NewError(connect.CodeUnavailable, err.Error())
	}
	return result, err
}

func head(id string) fdb.Key              { return tuple.Tuple{"h", id}.Pack() }
func history(id string, n uint64) fdb.Key { return tuple.Tuple{"e", id, n}.Pack() }
func outcome(id, cmd string) fdb.Key      { return tuple.Tuple{"o", id, cmd}.Pack() }
func version(b []byte) uint64 {
	if len(b) == 0 {
		return 0
	}
	return binary.BigEndian.Uint64(b)
}
func position(id string, n uint64, stamp []byte) string {
	shard := store.Shard(store.StreamRef{Type: "cart", ID: id}, 64)
	return store.ScopePosition(hex.EncodeToString(stamp), store.EventKey{Shard: shard, Seq: n}.String())
}

func (s *service) ReadHistory(ctx context.Context, r *v.ReadHistoryRequest) (*v.ReadHistoryResponse, error) {
	return transact(ctx, s, s.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.ReadHistoryResponse, error) {
		id := r.GetStreamId()
		return historyPage(tx, id, r.GetAfterVersion(), r.GetThroughVersion(), tx.Get(head(id)))
	})
}

// historyPage pins the first page to the head observed by this transaction.
// The head read can overlap a command lookup on the same read version.
func historyPage(tx fdb.ReadTransaction, id string, after, through uint64, current fdb.FutureByteSlice) (*v.ReadHistoryResponse, error) {
	n := version(current.MustGet())
	if through > 0 {
		if through > n {
			return nil, connect.NewError(connect.CodeOutOfRange, "missing version")
		}
		n = through
	}
	if after > n {
		return nil, connect.NewError(connect.CodeInvalidArgument, "after head")
	}
	out := v.ReadHistoryResponse_builder{ThroughVersion: n}.Build()
	if n == after {
		return out, nil
	}
	rows := tx.GetRange(fdb.KeyRange{Begin: history(id, after+1), End: history(id, n+1)}, fdb.RangeOptions{Limit: 256}).GetSliceOrPanic()
	var records []*v.ClusterRecord
	for _, kv := range rows {
		rec := new(v.ClusterRecord)
		if err := proto.Unmarshal(kv.Value[10:], rec); err != nil {
			return nil, err
		}
		rec.SetPosition(position(id, rec.GetVersion(), kv.Value[:10]))
		records = append(records, rec)
	}
	out.SetRecords(records)
	return out, nil
}

func fingerprint(name string, payload []byte) []byte {
	h := sha256.Sum256(tuple.Tuple{name, payload}.Pack())
	return h[:]
}

func recorded(data []byte, id string, hash []byte) (*v.CommitDecisionResponse, error) {
	if data == nil {
		return nil, nil
	}
	if !bytes.Equal(data[10:42], hash) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "command ID reused")
	}
	out := new(v.CommitDecisionResponse)
	if err := proto.Unmarshal(data[42:], out); err != nil {
		return nil, err
	}
	if len(out.GetRejection()) == 0 {
		out.SetToken(position(id, out.GetVersion(), data[:10]))
	}
	out.SetReplayed(true)
	return out, nil
}

func (s *service) LookupDecision(ctx context.Context, r *v.LookupDecisionRequest) (*v.LookupDecisionResponse, error) {
	return transact(ctx, s, s.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.LookupDecisionResponse, error) {
		id := r.GetStreamId()
		prior := tx.Get(outcome(id, r.GetCommandId()))
		var current fdb.FutureByteSlice
		if r.HasAfterVersion() {
			current = tx.Get(head(id))
		}
		hash := fingerprint(r.GetCommand(), r.GetPayload())
		out, err := recorded(prior.MustGet(), id, hash)
		if err != nil {
			return nil, err
		}
		if out != nil || current == nil {
			return v.LookupDecisionResponse_builder{Outcome: out}.Build(), nil
		}
		page, err := historyPage(tx, id, r.GetAfterVersion(), 0, current)
		if err != nil {
			return nil, err
		}
		return v.LookupDecisionResponse_builder{History: page}.Build(), nil
	})
}

// stamped reserves ten bytes and appends the little-endian offset required by FDB.
func stamped(value []byte) []byte {
	return binary.LittleEndian.AppendUint32(append(make([]byte, 10), value...), 0)
}

type decision struct {
	result *v.CommitDecisionResponse
	stamp  fdb.FutureKey
}

func (s *service) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	id := r.GetStreamId()
	rejected := len(r.GetRejection()) > 0
	if id == "" || r.GetCommandId() == "" || r.GetCommand() == "" || (!rejected && len(r.GetEvents()) != 1) || (rejected && len(r.GetEvents()) != 0) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "expected one event or rejection")
	}
	key := outcome(id, r.GetCommandId())
	hash := fingerprint(r.GetCommand(), r.GetPayload())
	var m measurement
	var started time.Time
	if w := s.windows.Load(); w != nil {
		m.target = &w.commit
		started = time.Now()
	}
	d, err := transact(ctx, s, s.db.Transact, func(tx fdb.Transaction) (decision, error) {
		if m.target != nil {
			m.begin()
			defer m.end()
		}
		// Both ordinary reads contribute conflict ranges, including absent keys.
		prior := tx.Get(key)
		current := tx.Get(head(id))
		old, err := recorded(m.wait(prior), id, hash)
		if err != nil || old != nil {
			return decision{result: old}, err
		}
		n := version(m.wait(current))
		if n != r.GetExpectedVersion() {
			s.conflicts.Add(1)
			return decision{}, connect.NewError(connect.CodeAborted, "version changed")
		}
		if !rejected {
			n++
			rec := v.ClusterRecord_builder{StreamId: id, Version: n, Event: r.GetEvents()[0], Command: r.GetCommand(), RecordedMicros: time.Now().UnixMicro()}.Build()
			data, err := proto.Marshal(rec)
			if err != nil {
				return decision{}, err
			}
			tx.Set(head(id), binary.BigEndian.AppendUint64(nil, n))
			tx.SetVersionstampedValue(history(id, n), stamped(data))
			tx.SetVersionstampedKey(fdb.Key(binary.LittleEndian.AppendUint32(append([]byte{'L'}, make([]byte, 10)...), 1)), data)
		}
		out := v.CommitDecisionResponse_builder{Version: n, Rejection: r.GetRejection()}.Build()
		data, err := proto.Marshal(out)
		if err != nil {
			return decision{}, err
		}
		tx.SetVersionstampedValue(key, stamped(append(hash, data...)))
		return decision{out, tx.GetVersionstamp()}, nil
	})
	if m.target != nil {
		m.finish(time.Since(started))
	}
	if err != nil {
		return nil, err
	}
	if d.stamp != nil && !rejected {
		if m.target != nil {
			started = time.Now()
		}
		stamp, err := d.stamp.Get()
		if m.target != nil {
			m.target.stamp.add(uint64(time.Since(started).Microseconds()))
		}
		if err != nil {
			return nil, err
		}
		d.result.SetToken(position(id, d.result.GetVersion(), stamp))
		s.events.Add(1)
	}
	return d.result, nil
}

var progress = fdb.Key("progress")

func (s *service) Pull(ctx context.Context, r *v.PullRequest) (*v.PullResponse, error) {
	return transact(ctx, s, s.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.PullResponse, error) {
		last := tx.Get(progress).MustGet()
		begin := append(append(fdb.Key("L"), last...), 0)
		rows := tx.GetRange(fdb.KeyRange{Begin: begin, End: fdb.Key("M")}, fdb.RangeOptions{Limit: 512}).GetSliceOrPanic()
		out := new(v.PullResponse)
		var batch []*v.ClusterRecord
		for _, kv := range rows {
			rec := new(v.ClusterRecord)
			if err := proto.Unmarshal(kv.Value, rec); err != nil {
				return nil, err
			}
			rec.SetPosition(position(rec.GetStreamId(), rec.GetVersion(), kv.Key[1:]))
			batch = append(batch, rec)
		}
		if len(batch) > 0 {
			out.SetRecords(batch)
			out.SetGrantId(hex.EncodeToString(rows[len(rows)-1].Key[1:]))
		}
		return out, nil
	})
}

func (s *service) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	stamp, err := hex.DecodeString(r.GetGrantId())
	if err != nil || len(stamp) != 10 {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid grant")
	}
	var m measurement
	var started time.Time
	if w := s.windows.Load(); w != nil {
		m.target = &w.ack
		started = time.Now()
	}
	out, err := transact(ctx, s, s.db.Transact, func(tx fdb.Transaction) (*v.AckResponse, error) {
		if m.target != nil {
			m.begin()
			defer m.end()
		}
		if bytes.Compare(m.wait(tx.Get(progress)), stamp) < 0 {
			tx.Set(progress, stamp)
		}
		s.acks.Add(1)
		return new(v.AckResponse), nil
	})
	if m.target != nil {
		m.finish(time.Since(started))
	}
	return out, err
}

func (s *service) Passed(ctx context.Context, r *v.PassedRequest) (*v.PassedResponse, error) {
	source, _, err := store.PositionSource(r.GetToken())
	if err != nil {
		return nil, err
	}
	stamp, err := hex.DecodeString(source)
	if err != nil || len(stamp) != 10 {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid token")
	}
	return transact(ctx, s, s.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.PassedResponse, error) {
		return v.PassedResponse_builder{Passed: bytes.Compare(tx.Get(progress).MustGet(), stamp) >= 0}.Build(), nil
	})
}
