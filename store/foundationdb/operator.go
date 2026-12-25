package foundationdb

import (
	"bytes"
	"context"
	"slices"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellinspect"
	"github.com/mashiro/urdr/store"
)

func (g *gateway) ReadEvent(ctx context.Context, r *v.ReadEventRequest) (*v.ReadEventResponse, error) {
	j, stamp, err := g.place(r.GetPosition())
	if err != nil {
		return nil, g.refuse(ctx, err)
	}
	return read(ctx, g, func(tx fdb.ReadTransaction) (*v.ReadEventResponse, error) {
		key := g.key(j, "log", stamp)
		raw := tx.Get(key).MustGet()
		if raw == nil {
			return nil, connect.NewError(connect.CodeNotFound, "no event at position")
		}
		rec := new(v.ClusterRecord)
		if _, err := g.decodeLogRow(j, g.key(j, "log"), fdb.KeyValue{Key: key, Value: raw}, rec); err != nil {
			return nil, err
		}
		if !rec.HasEvent() || gone(tx.Get(g.streamKey("head", streamRef(rec))).MustGet()) {
			return nil, connect.NewError(connect.CodeNotFound, "no event at position")
		}
		rec.SetPosition(r.GetPosition())
		return v.ReadEventResponse_builder{Record: rec}.Build(), nil
	})
}

func (g *gateway) ListStreams(ctx context.Context, r *v.Inspection_ListStreamsRequest) (*v.Inspection_ListStreamsResponse, error) {
	typ := r.GetStreamType()
	if !valid(typ) {
		return nil, invalid()
	}
	limit := cellinspect.Filter(r)
	first := 0
	if r.GetAfterId() != "" {
		first = g.shard(store.StreamRef{Type: typ, ID: r.GetAfterId()})
	}
	return read(ctx, g, func(tx fdb.ReadTransaction) (*v.Inspection_ListStreamsResponse, error) {
		var heads []*v.StreamSummary
		for j := first; j < g.shards; j++ {
			filter := store.StreamFilter{Type: typ, Prefix: r.GetIdPrefix()}
			if j == first {
				filter.After = r.GetAfterId()
			}
			from, inclusive, to := filter.Bounds()
			rng := tupleChildren(g.key(j, "head", typ))
			if from != "" {
				rng.Begin = g.key(j, "head", typ, from)
				if !inclusive {
					rng.Begin = append(rng.Begin.FDBKey(), 0)
				}
			}
			if to != "" {
				rng.End = g.key(j, "head", typ, to)
			}
			if bytes.Compare(rng.Begin.FDBKey(), rng.End.FDBKey()) >= 0 {
				continue
			}
			iter := tx.GetRange(rng, fdb.RangeOptions{}).Iterator()
			for iter.Advance() {
				row := iter.MustGet()
				n, err := g.headNumber(row.Value)
				if err != nil {
					return nil, err
				}
				if n == 0 {
					continue
				}
				parts, err := tuple.Unpack(row.Key)
				if err != nil || len(parts) != 5 {
					return nil, gap()
				}
				id, ok := parts[4].(string)
				if !ok {
					return nil, gap()
				}
				ref := store.StreamRef{Type: typ, ID: id}
				page, err := g.blockPage(tx, ref, n-1, n, row.Value, nil, 1)
				if err != nil {
					return nil, err
				}
				if len(page.GetRecords()) != 1 {
					return nil, gap()
				}
				heads = append(heads, cellinspect.Head(page.GetRecords()[0]))
				if len(heads) == limit {
					return cellinspect.Streams(heads, limit), nil
				}
			}
		}
		return cellinspect.Streams(heads, limit), nil
	})
}

// A reverse scan fixes the end of every shard at one read version. Later
// pages only read older keys, so concurrent appends cannot enter the scan.
type reverseScan struct {
	total uint64
	cuts  []*v.ReplayCut
	lanes []reverseLane
}
type reverseLane struct {
	shard     int
	prefix    fdb.Key
	rows      []fdb.KeyValue
	remaining uint64
	gone      store.StreamRef
	erased    map[store.StreamRef]bool
}

func (g *gateway) captureLatest(ctx context.Context, withCuts bool) (*reverseScan, error) {
	return read(ctx, g, func(tx fdb.ReadTransaction) (*reverseScan, error) {
		scan := new(reverseScan)
		counters := make([]fdb.FutureByteSlice, g.shards)
		for j := range counters {
			counters[j] = tx.Get(g.key(j, "counter"))
		}
		ranges := make([]fdb.RangeResult, g.shards)
		erasing := make([]func() (map[store.StreamRef]bool, error), g.shards)
		for j, f := range counters {
			n, err := g.total(f.MustGet())
			if err != nil {
				return nil, err
			}
			scan.total += n
			if !withCuts || n == 0 {
				continue
			}
			prefix := g.key(j, "log")
			rng, err := fdb.PrefixRange(prefix)
			if err != nil {
				return nil, err
			}
			ranges[j] = tx.GetRange(rng, fdb.RangeOptions{Limit: 1, Reverse: true})
			erasing[j] = g.erasing(tx, j)
			gone, err := g.deletingRef(tx, j, f.MustGet())
			if err != nil {
				return nil, err
			}
			scan.lanes = append(scan.lanes, reverseLane{shard: j, prefix: prefix, remaining: n - 1, gone: gone})
		}
		for i := range scan.lanes {
			l := &scan.lanes[i]
			l.rows = ranges[l.shard].GetSliceOrPanic()
			if len(l.rows) != 1 {
				return nil, gap()
			}
			var err error
			if l.erased, err = erasing[l.shard](); err != nil {
				return nil, err
			}
			stamp, err := g.decodeLogRow(l.shard, l.prefix, l.rows[0], new(v.ClusterRecord))
			if err != nil {
				return nil, err
			}
			scan.cuts = append(scan.cuts, v.ReplayCut_builder{Source: g.source, Shard: int32(l.shard), EndPosition: g.position(l.shard, stamp.Bytes())}.Build())
		}
		return scan, nil
	})
}

func (l *reverseLane) load(ctx context.Context, g *gateway, end fdb.Key) error {
	page, err := read(ctx, g, func(tx fdb.ReadTransaction) (*[]fdb.KeyValue, error) {
		rng := fdb.KeyRange{Begin: l.prefix, End: end}
		rows := tx.GetRange(rng, fdb.RangeOptions{Reverse: true, Limit: 64}).GetSliceOrPanic()
		if len(rows) == 0 || uint64(len(rows)) > l.remaining {
			return nil, gap()
		}
		return &rows, nil
	})
	if err != nil {
		return err
	}
	l.rows = *page
	l.remaining -= uint64(len(l.rows))
	return nil
}

// Merge by commit stamp, including the ordinal of each event in its packet.
func (s *reverseScan) walk(ctx context.Context, g *gateway, visit func(*v.ClusterRecord) bool) error {
	for len(s.lanes) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		best := 0
		var latest []byte
		for i, l := range s.lanes {
			key := l.rows[0].Key
			if len(key) != len(l.prefix)+13 {
				return gap()
			}
			stamp := key[len(l.prefix)+1:]
			if bytes.Compare(stamp, latest) > 0 {
				latest = stamp
				best = i
			}
		}
		l := &s.lanes[best]
		row := l.rows[0]
		rec := new(v.ClusterRecord)
		stamp, err := g.decodeLogRow(l.shard, l.prefix, row, rec)
		if err != nil {
			return err
		}
		rec.SetPosition(g.position(l.shard, stamp.Bytes()))
		if rec.HasEvent() && streamRef(rec) != l.gone && !l.erased[streamRef(rec)] && !visit(rec) {
			return nil
		}
		l.rows = l.rows[1:]
		if len(l.rows) > 0 {
			continue
		}
		if l.remaining == 0 {
			s.lanes = slices.Delete(s.lanes, best, best+1)
			continue
		}
		if err := l.load(ctx, g, row.Key); err != nil {
			return err
		}
	}
	return nil
}

func (g *gateway) ReadLatest(ctx context.Context, r *v.ReadLatestRequest) (*v.ReadLatestResponse, error) {
	if err := g.checkResume(ctx, r.GetResumePositions()); err != nil {
		return nil, err
	}
	if r.HasPage() {
		return cellinspect.Page(g.readReplay(ctx, r.GetPage(), false))
	}
	if typ := r.GetStreamType(); typ != "" && !valid(typ) {
		return nil, invalid()
	}
	scan, err := g.captureLatest(ctx, true)
	if err != nil {
		return nil, err
	}
	var records []*v.ClusterRecord
	var budget cellatomic.PageBudget
	if r.GetLimit() != 0 {
		err = scan.walk(ctx, g, func(rec *v.ClusterRecord) bool {
			if r.GetStreamType() == "" || rec.GetStreamType() == r.GetStreamType() {
				if !budget.Add(rec) {
					return false
				}
				records = append(records, rec)
			}
			return len(records) < int(r.GetLimit())
		})
		if err != nil {
			return nil, err
		}
		slices.Reverse(records)
	}
	return v.ReadLatestResponse_builder{Records: records, Cuts: scan.cuts}.Build(), nil
}

func (g *gateway) ReadActivity(ctx context.Context, r *v.ReadActivityRequest) (*v.ReadActivityResponse, error) {
	a, err := cellinspect.NewActivity(r)
	if err != nil {
		return nil, err
	}
	scan, err := g.captureLatest(ctx, r.GetLimit() > 0)
	if err != nil {
		return nil, err
	}
	if err = scan.walk(ctx, g, a.Add); err != nil {
		return nil, err
	}
	return a.Result(scan.total), nil
}

// ReadAudit tells apart an audit that is too old from one that found damage. It
// reads what a pull checks, and starts no audit.
func (g *gateway) ReadAudit(ctx context.Context, _ *v.ReadAuditRequest) (*v.ReadAuditResponse, error) {
	return run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.ReadAuditResponse, error) {
		a, err := g.auditIn(tx.Get(g.auditKey()).MustGet())
		if err != nil && connect.CodeOf(err) != connect.CodeDataLoss {
			return nil, err
		}
		out := v.AuditStatus_builder{State: v.AuditStatus_STATE_FRESH}.Build()
		switch {
		case err != nil || a.until == auditHalted: // No one can read the mark, or it says so.
			out.SetState(v.AuditStatus_STATE_DAMAGED)
		case a.until == auditPending:
			out.SetState(v.AuditStatus_STATE_PENDING)
		default:
			expires := time.Unix(0, a.until)
			if !expires.After(g.clockNow()) {
				out.SetState(v.AuditStatus_STATE_STALE)
			}
			out.SetSucceededAt(timestamppb.New(expires.Add(-auditLifetime)))
			out.SetExpiresAt(timestamppb.New(expires))
		}
		return v.ReadAuditResponse_builder{Audit: out}.Build(), nil
	})
}
