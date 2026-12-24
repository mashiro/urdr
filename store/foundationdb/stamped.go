package foundationdb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math"
	random "math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/store"
	"google.golang.org/protobuf/proto"
)

const (
	auditLifetime         = 90 * time.Second
	auditShardConcurrency = 8
	auditLanePageSize     = 256
)

var errAuditHalted = connect.NewError(connect.CodeDataLoss, "log audit halted")

func (g *gateway) total(raw []byte) (uint64, error) {
	if raw == nil {
		return 0, nil
	}
	if len(raw) != 8 {
		return 0, gap()
	}
	return binary.LittleEndian.Uint64(raw) & math.MaxInt64, nil
}

func (g *gateway) position(j int, stamp []byte) string {
	return store.ScopePosition(g.source, "v1"+string([]byte{byte(j)})+string(stamp))
}

func (g *gateway) stamp(j int, position string) (tuple.Versionstamp, error) {
	var s tuple.Versionstamp
	local, err := store.LocalPosition(g.source, position)
	if err != nil || len(local) != 15 || g.position(j, []byte(local[3:])) != position {
		return s, invalid()
	}
	return decodeStamp([]byte(local[3:])), nil
}

// decodeStamp takes a validated 12-byte transaction stamp and ordinal.
func decodeStamp(raw []byte) tuple.Versionstamp {
	var s tuple.Versionstamp
	copy(s.TransactionVersion[:], raw[:10])
	s.UserVersion = binary.BigEndian.Uint16(raw[10:])
	return s
}

// stampedValue reserves the first ten bytes for FDB. The ordinal follows
// them, then an ordinary protobuf or outcome tuple without a position.
func stampedValue(tx fdb.Transaction, key fdb.Key, ordinal uint16, data []byte) {
	raw := append(tuple.IncompleteVersionstamp(ordinal).Bytes(), data...)
	tx.SetVersionstampedValue(key, binary.LittleEndian.AppendUint32(raw, 0))
}

func (g *gateway) stageRecord(tx fdb.Transaction, j int, ordinal uint16, data []byte) error {
	key, err := tuple.Tuple{tuple.IncompleteVersionstamp(ordinal)}.PackWithVersionstamp(g.key(j, "log"))
	if err != nil {
		return err
	}
	hash := sha256.Sum256(data)
	tx.SetVersionstampedKey(fdb.Key(key), append(hash[:], data...))
	return nil
}

// Even a stream with only no-event outcomes has a head.
// The absence of a head therefore rules out every prior command ID.
const emptyHead = "empty"

func (g *gateway) headNumber(raw []byte) (uint64, error) {
	raw, _, err := g.splitHead(raw)
	if err != nil {
		return 0, err
	}
	if string(raw) == emptyHead || string(raw) == deletedHead {
		return 0, nil
	}
	if raw != nil {
		return g.blockEnd(raw)
	}
	return 0, nil
}

func (g *gateway) commitStamped(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	ref := streamRef(r)
	j := g.shard(ref)
	n := uint64(len(r.GetEvents()))
	var confirmed uint64
	var future fdb.FutureKey
	var t timing
	out, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.CommitDecisionResponse, error) {
		t.begin()
		future = nil
		confirmed = 0
		head, key := g.streamKeyAt(j, "head", ref), g.streamKeyAt(j, "outcome", ref, r.GetCommandId())
		audit := tx.Snapshot().Get(g.auditKey())
		h := tx.Get(head)
		t.issued = time.Now()
		if string(audit.MustGet()) == "halt" {
			return nil, errAuditHalted
		}
		// A normal conflict read serializes concurrent first decisions. Keep
		// both reads in flight for proposals on existing versions.
		if r.GetExpectedVersion() != 0 || h.MustGet() != nil {
			if prior := tx.Get(key).MustGet(); prior != nil {
				out, err := g.outcome(ref, prior, r.GetCommand(), r.GetPayload(), r.GetPrepared())
				if err != nil || out != nil {
					return out, err
				}
			}
		}
		headData := h.MustGet()
		t.read = time.Now()
		out, err := g.stageStamped(tx, j, r, head, key, headData, 0)
		t.staged = time.Now()
		if err == nil && g.index != nil {
			_, count, e := g.splitHead(headData)
			if e != nil {
				return nil, e
			}
			confirmed = count + 1
		}
		if err != nil || n == 0 {
			return out, err
		}
		future = tx.GetVersionstamp()
		return out, nil
	})
	t.returned = time.Now()
	t.keep(ctx, timing.commit)
	if err == nil && confirmed != 0 {
		g.index.confirm(ref, r.GetCommandId(), confirmed)
	}
	if err != nil {
		earlier, err := g.refused(ctx, []store.StreamRef{ref}, r, err)
		return oneDecision(earlier), err
	}
	if future == nil {
		return out, nil
	}
	stamp, err := future.Get()
	if err != nil || len(stamp) != 10 {
		return nil, connect.NewError(connect.CodeUnavailable, "unresolved commit stamp")
	}
	out.SetToken(g.tokens.Issue(g.tokens.Epoch(), g.written(ref, out.GetVersion(), uint16(n), stamp, uint16(n-1))))
	return out, nil
}

func (g *gateway) stampedPage(tx fdb.ReadTransaction, j int, after string, n int, verify bool) ([]*v.ClusterRecord, error) {
	prefix := g.key(j, "log")
	r, err := fdb.PrefixRange(prefix)
	if err != nil {
		return nil, err
	}
	if after != "" {
		stamp, e := g.stamp(j, after)
		if e != nil {
			return nil, gap()
		}
		r.Begin = append(g.key(j, "log", stamp), 0)
	}
	// Keep the previous response budget for large records. Stop reading
	// before materializing a full wide grant. Audits always verify all n rows.
	iter := tx.GetRange(r, fdb.RangeOptions{Limit: n, Mode: fdb.StreamingModeLarge}).Iterator()
	rows := make([]fdb.KeyValue, 0, n)
	size := 0
	for len(rows) < n {
		if !iter.Advance() {
			return nil, gap()
		}
		row := iter.MustGet()
		size += len(row.Value)
		if !verify && len(rows) >= pageSize && size > pageSize*maxValue {
			break
		}
		rows = append(rows, row)
	}
	n = len(rows)
	records := make([]*v.ClusterRecord, n)
	var byStream map[store.StreamRef][]*v.ClusterRecord
	if verify {
		byStream = make(map[store.StreamRef][]*v.ClusterRecord)
	}
	for i, row := range rows {
		rec := new(v.ClusterRecord)
		s, err := g.decodeLogRow(j, prefix, row, rec)
		if err != nil {
			return nil, err
		}
		rec.SetPosition(g.position(j, s.Bytes()))
		records[i] = rec
		if verify && rec.HasEvent() {
			ref := streamRef(rec)
			byStream[ref] = append(byStream[ref], rec)
		}
	}
	// A page can interleave streams. Check every version and stamp
	// against one directory window per stream at the same read version.
	// Issue all independent head reads before waiting on any one stream.
	heads := make(map[store.StreamRef]fdb.FutureByteSlice, len(byStream))
	for ref := range byStream {
		heads[ref] = tx.Get(g.streamKey("head", ref))
	}
	for ref, group := range byStream {
		after := group[0].GetVersion() - 1
		head, err := g.auditHead(tx, ref, heads[ref].MustGet())
		if err != nil {
			return nil, err
		}
		stamps, err := g.positions(tx, ref, after, len(group), head)
		if err != nil {
			return nil, err
		}
		for i, rec := range group {
			if rec.GetVersion() != after+uint64(i)+1 || rec.GetPosition() != g.position(j, stamps[i].Bytes()) {
				return nil, gap()
			}
		}
	}
	return records, nil
}

// Each log key ends in one tuple tag and the 12-byte versionstamp.
var logStampTag = tuple.Tuple{tuple.Versionstamp{}}.Pack()[0]

func (g *gateway) decodeLogRow(j int, prefix fdb.Key, row fdb.KeyValue, rec *v.ClusterRecord) (tuple.Versionstamp, error) {
	suffix, ok := bytes.CutPrefix(row.Key, prefix)
	if !ok || len(suffix) != 13 || suffix[0] != logStampTag {
		return tuple.Versionstamp{}, gap()
	}
	if isTombstone(row.Key, row.Value) {
		return decodeStamp(suffix[1:]), nil
	}
	row.Value = checkedBody(row.Value)
	if proto.Unmarshal(row.Value, rec) != nil || !rec.HasEvent() || !validStream(streamRef(rec)) || g.shard(streamRef(rec)) != j || rec.GetVersion() == 0 || rec.GetPosition() != "" {
		return tuple.Versionstamp{}, gap()
	}
	return decodeStamp(suffix[1:]), nil
}

func (g *gateway) auditKey() fdb.Key { return tuple.Tuple{"audit", g.domain, g.source}.Pack() }

func (g *gateway) auditShardKey(j int) fdb.Key {
	return tuple.Tuple{"audit_cut", g.domain, g.source, j}.Pack()
}

func decodeAuditCut(raw []byte) (uint64, tuple.Versionstamp, error) {
	if raw == nil {
		return 0, tuple.Versionstamp{}, nil
	}
	if len(raw) != 20 {
		return 0, tuple.Versionstamp{}, gap()
	}
	n := binary.BigEndian.Uint64(raw[:8])
	if n == 0 || n > math.MaxInt64 {
		return 0, tuple.Versionstamp{}, gap()
	}
	return n, decodeStamp(raw[8:20]), nil
}

func encodeAuditCut(n uint64, s tuple.Versionstamp) []byte {
	buf := make([]byte, 20)
	binary.BigEndian.PutUint64(buf[:8], n)
	copy(buf[8:20], s.Bytes())
	return buf
}

func (g *gateway) audited(tx fdb.ReadTransaction) error {
	raw := tx.Snapshot().Get(g.auditKey()).MustGet()
	if string(raw) == "halt" {
		return errAuditHalted
	}
	if raw == nil {
		return connect.NewError(connect.CodeUnavailable, "log audit pending")
	}
	if len(raw) != 8 {
		return gap()
	}
	if binary.BigEndian.Uint64(raw) <= uint64(g.clockNow().UnixNano()) {
		return connect.NewError(connect.CodeUnavailable, "log audit expired")
	}
	return nil
}

// Audit performs a full verification of all shard prefixes and subscriber lanes
// and renews delivery eligibility.
func (g *gateway) Audit(ctx context.Context) error {
	if err := g.auditShards(ctx, false); err != nil {
		return err
	}
	_, err := g.publishAudit(ctx)
	return err
}

// auditIncremental verifies only events appended after each shard's recorded
// audit watermark, plus subscriber lane invariants, and renews delivery
// eligibility monotonically.
func (g *gateway) auditIncremental(ctx context.Context) (time.Time, error) {
	if err := g.auditShards(ctx, true); err != nil {
		return time.Time{}, err
	}
	return g.publishAudit(ctx)
}

func (g *gateway) auditShards(ctx context.Context, incremental bool) error {
	workers := min(g.shards, auditShardConcurrency)
	offset := random.IntN(g.shards)
	auditCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var next atomic.Int64
	var errMu sync.Mutex
	var firstErr error
	recordErr := func(err error) {
		errMu.Lock()
		if firstErr == nil || (connect.CodeOf(firstErr) != connect.CodeDataLoss && connect.CodeOf(err) == connect.CodeDataLoss) {
			firstErr = err
		}
		errMu.Unlock()
		cancel()
	}

	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for {
				idx := int(next.Add(1) - 1)
				if idx >= g.shards || auditCtx.Err() != nil {
					return
				}
				j := (offset + idx) % g.shards
				if err := g.auditShard(auditCtx, j, incremental); err != nil {
					recordErr(err)
					return
				}
				if err := g.auditLanes(auditCtx, j); err != nil {
					recordErr(err)
					return
				}
			}
		})
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func (g *gateway) auditShard(ctx context.Context, j int, incremental bool) error {
	type cut struct {
		n         uint64
		last      string
		prevCount uint64
		prevStamp tuple.Versionstamp
	}
	c, err := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*cut, error) {
		prefix := g.key(j, "log")
		r, e := fdb.PrefixRange(prefix)
		if e != nil {
			return nil, e
		}
		counterF := tx.Get(g.key(j, "counter"))
		var cutF fdb.FutureByteSlice
		if incremental {
			cutF = tx.Get(g.auditShardKey(j))
		}
		rows := tx.GetRange(r, fdb.RangeOptions{Limit: 1, Reverse: true}).GetSliceOrPanic()
		counter := counterF.MustGet()
		if deleting(counter) {
			if _, err := g.deletingRef(tx, j, counter); err != nil {
				return nil, err
			}
		}
		n, e := g.total(counter)
		if e != nil {
			return nil, e
		}
		var prevCount uint64
		var prevStamp tuple.Versionstamp
		if incremental {
			prevCount, prevStamp, e = decodeAuditCut(cutF.MustGet())
			if e != nil {
				return nil, e
			}
		}
		if len(rows) == 0 && n == 0 {
			if prevCount != 0 {
				return nil, gap()
			}
			return &cut{}, nil
		}
		if len(rows) != 1 || n == 0 {
			return nil, gap()
		}
		last := string(rows[0].Key)
		if prevCount > n {
			return nil, gap()
		}
		if prevCount > 0 {
			prevKey := g.key(j, "log", prevStamp)
			prevVal := tx.Get(prevKey).MustGet()
			if prevVal == nil {
				return nil, gap()
			}
			if _, e := g.decodeLogRow(j, prefix, fdb.KeyValue{Key: prevKey, Value: prevVal}, new(v.ClusterRecord)); e != nil {
				return nil, e
			}
			if prevCount == n {
				if string(prevKey) != last {
					return nil, gap()
				}
			} else if bytes.Compare(prevKey, rows[0].Key) >= 0 {
				return nil, gap()
			}
		}
		return &cut{n: n, last: last, prevCount: prevCount, prevStamp: prevStamp}, nil
	})
	if err != nil {
		return g.auditError(err)
	}
	if c.n == 0 || (incremental && c.prevCount == c.n) {
		return nil
	}
	after := ""
	verified := uint64(0)
	if incremental && c.prevCount > 0 {
		after = g.position(j, c.prevStamp.Bytes())
		verified = c.prevCount
	}
	left := c.n - verified
	pagesSinceSave := 0
	for left > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := int(min(left, 256))
		page, e := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*[]*v.ClusterRecord, error) {
			recs, err := g.stampedPage(tx, j, after, n, true)
			if err != nil {
				return nil, err
			}
			return &recs, nil
		})
		if e != nil {
			return g.auditError(e)
		}
		after = (*page)[n-1].GetPosition()
		verified += uint64(n)
		left -= uint64(n)
		pagesSinceSave++
		if pagesSinceSave >= 16 && left > 0 {
			s, e := g.stamp(j, after)
			if e != nil {
				return g.auditError(gap())
			}
			if e := g.saveAuditCut(ctx, j, verified, s); e != nil {
				return e
			}
			pagesSinceSave = 0
		}
	}
	s, e := g.stamp(j, after)
	if e != nil || string(g.key(j, "log", s)) != c.last {
		return g.auditError(gap())
	}
	return g.saveAuditCut(ctx, j, c.n, s)
}

func (g *gateway) saveAuditCut(ctx context.Context, j int, count uint64, s tuple.Versionstamp) error {
	_, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*struct{}, error) {
		if string(tx.Get(g.auditKey()).MustGet()) == "halt" {
			return nil, errAuditHalted
		}
		curCount, _, err := decodeAuditCut(tx.Get(g.auditShardKey(j)).MustGet())
		if err != nil {
			return nil, err
		}
		if curCount >= count {
			return &struct{}{}, nil
		}
		tx.Set(g.auditShardKey(j), encodeAuditCut(count, s))
		return &struct{}{}, nil
	})
	return err
}

func (g *gateway) auditLanes(ctx context.Context, j int) error {
	fullRange, err := fdb.PrefixRange(g.key(j, "lane"))
	if err != nil {
		return err
	}
	begin := fullRange.Begin
	type pageResult struct {
		corrupt []fdb.Key
		lastKey fdb.Key
		count   int
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		page, err := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*pageResult, error) {
			tail := tx.Get(g.key(j, "counter"))
			rng := fdb.KeyRange{Begin: begin, End: fullRange.End}
			rows := tx.GetRange(rng, fdb.RangeOptions{Limit: auditLanePageSize, Mode: fdb.StreamingModeWantAll}).GetSliceOrPanic()
			count, err := g.total(tail.MustGet())
			if err != nil {
				return nil, err
			}
			res := &pageResult{count: len(rows)}
			for _, kv := range rows {
				res.lastKey = slices.Clone(kv.Key)
				parts, e := tuple.Unpack(kv.Key)
				if e != nil || len(parts) != 4 {
					return nil, gap()
				}
				name, ok := parts[3].(string)
				if !ok || !valid(name) {
					return nil, gap()
				}
				if g.damaged(j, kv.Value, count) {
					res.corrupt = append(res.corrupt, slices.Clone(kv.Key))
				}
			}
			return res, nil
		})
		if err != nil {
			return g.auditError(err)
		}
		if len(page.corrupt) > 0 {
			// Isolate corrupt subscriber lanes without halting cell-wide writes.
			// The page may be old by now, so judge what is stored again.
			if _, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*struct{}, error) {
				tail := tx.Snapshot().Get(g.key(j, "counter"))
				rows := make([]fdb.FutureByteSlice, len(page.corrupt))
				for i, key := range page.corrupt {
					rows[i] = tx.Get(key)
				}
				count, err := g.total(tail.MustGet())
				if err != nil {
					return nil, err
				}
				for i, row := range rows {
					if raw := row.MustGet(); raw != nil && g.damaged(j, raw, count) {
						tx.Set(page.corrupt[i], encodeLane(halted(raw)))
					}
				}
				return &struct{}{}, nil
			}); err != nil {
				return err
			}
		}
		if page.count < auditLanePageSize {
			return nil
		}
		begin = append(page.lastKey, 0)
	}
}

// damaged reports a lane that no write of the Cell leaves behind, unless it is
// halted already.
func (g *gateway) damaged(j int, raw []byte, tail uint64) bool {
	l, err := readLane(raw)
	if err != nil {
		return true
	}
	return !l.Halted && !g.soundLane(j, l, tail)
}

// soundLane also decodes the positions that validLane leaves to later reads.
func (g *gateway) soundLane(j int, l lane, tail uint64) bool {
	if !g.validLane(l, tail) || (l.Checkpoint == 0) != (l.Position == "") {
		return false
	}
	if l.Checkpoint > 0 {
		if _, err := g.stamp(j, l.Position); err != nil {
			return false
		}
	}
	if l.placed() {
		if _, err := g.laneStart(j, l); err != nil {
			return false
		}
	}
	return true
}

// laneStart reads where a lane began, which is before every event for
// fromFirst. Its checkpoint never moves back, so it is not before that.
func (g *gateway) laneStart(j int, l lane) (tuple.Versionstamp, error) {
	if l.Start == fromFirst {
		return tuple.Versionstamp{}, nil
	}
	start, err := g.stamp(j, l.Start)
	if err != nil {
		return start, gap()
	}
	at, err := g.stamp(j, l.Position)
	if err != nil || bytes.Compare(at.Bytes(), start.Bytes()) < 0 {
		return start, gap()
	}
	return start, nil
}

func (g *gateway) publishAudit(ctx context.Context) (time.Time, error) {
	expiry := g.clockNow().Add(auditLifetime)
	want := uint64(expiry.UnixNano())
	var published time.Time
	_, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*struct{}, error) {
		cur := tx.Get(g.auditKey()).MustGet()
		if string(cur) == "halt" {
			return nil, errAuditHalted
		}
		if cur != nil && len(cur) != 8 {
			return nil, gap()
		}
		if len(cur) == 8 {
			if existing := binary.BigEndian.Uint64(cur); existing >= want {
				published = time.Unix(0, int64(existing))
				return &struct{}{}, nil
			}
		}
		tx.Set(g.auditKey(), binary.BigEndian.AppendUint64(nil, want))
		published = expiry
		return &struct{}{}, nil
	})
	return published, err
}

func (g *gateway) auditError(err error) error {
	if connect.CodeOf(err) == connect.CodeDataLoss {
		_, e := g.db.Transact(func(tx fdb.Transaction) (any, error) { tx.Set(g.auditKey(), []byte("halt")); return nil, nil })
		if e != nil {
			return e
		}
	}
	return err
}

// readLast returns the event at stamp s, which the stream's directory must
// name too. A deleted event has no body.
func (g *gateway) readLast(tx fdb.ReadTransaction, j int, s tuple.Versionstamp) (*v.ClusterRecord, error) {
	key := g.key(j, "log", s)
	rec := new(v.ClusterRecord)
	if _, err := g.decodeLogRow(j, g.key(j, "log"), fdb.KeyValue{Key: key, Value: tx.Get(key).MustGet()}, rec); err != nil {
		return nil, err
	}
	if rec.HasEvent() {
		if err := g.checkPosition(tx, rec, s); err != nil {
			return nil, err
		}
	}
	return rec, nil
}

// reachedLane reads the subscriber's lane on a shard and whether its
// checkpoint is at or after s.
func (g *gateway) reachedLane(tx fdb.ReadTransaction, j int, name string, s tuple.Versionstamp) (lane, bool, error) {
	raw, counter := tx.Get(g.key(j, "lane", name)), tx.Get(g.key(j, "counter"))
	l, e := readLane(raw.MustGet())
	n, err := g.total(counter.MustGet())
	if err != nil || e != nil {
		return l, false, gap()
	}
	if l.Halted {
		return l, false, errLaneHalted
	}
	if !g.soundLane(j, l, n) {
		return l, false, gap()
	}
	if l.Checkpoint == 0 {
		return l, false, nil
	}
	at, e := g.stamp(j, l.Position)
	if e != nil {
		return l, false, gap()
	}
	return l, bytes.Compare(at.Bytes(), s.Bytes()) >= 0, nil
}

// Passed reads both streams of a token at one read version.
func (g *gateway) Passed(ctx context.Context, r *v.PassedRequest) (*v.PassedResponse, error) {
	name := r.GetSubscriber()
	if !valid(name) {
		return nil, invalid()
	}
	ranges, err := g.tokens.Verify(r.GetToken())
	if err != nil {
		return nil, err
	}
	reached := make([]cellstate.Reached, len(ranges))
	if len(ranges) == 0 {
		return cellstate.PassedStatus(ranges, reached)
	}
	return run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.PassedResponse, error) {
		if err := g.audited(tx); err != nil {
			return nil, err
		}
		for i, events := range ranges {
			if string(tx.Get(g.streamKey("head", events.Stream)).MustGet()) == deletedHead {
				return nil, cellatomic.Deleted()
			}
			j := g.shard(events.Stream)
			last, err := g.stamp(j, events.Position)
			if err != nil {
				return nil, err
			}
			rec, err := g.readLast(tx, j, last)
			if err != nil {
				return nil, err
			}
			if streamRef(rec) != events.Stream || rec.GetVersion() != events.Last {
				return nil, gap()
			}
			if reached[i], err = g.reached(tx, j, name, events, last); err != nil {
				return nil, err
			}
		}
		return cellstate.PassedStatus(ranges, reached)
	})
}

func (g *gateway) reached(tx fdb.ReadTransaction, j int, name string, events commandtoken.Range, last tuple.Versionstamp) (cellstate.Reached, error) {
	l, acknowledged, err := g.reachedLane(tx, j, name, last)
	if err != nil {
		return cellstate.Reached{}, err
	}
	out := cellstate.Reached{Started: l.placed(), Acknowledged: acknowledged}
	if out.Started {
		start, err := g.laneStart(j, l)
		if err != nil {
			return out, err
		}
		// One transaction gives the events of a range consecutive ordinals.
		first := last
		first.UserVersion -= uint16(events.Last - events.First)
		out.BeforeStart = bytes.Compare(first.Bytes(), start.Bytes()) <= 0
	}
	if out.BeforeStart {
		row, err := g.readState(tx, j, []string{cellstate.InheritedKey(name, events.Stream)})
		if err != nil {
			return out, err
		}
		out.Inherited = row[0]
	}
	if acknowledged && l.Parked > 0 {
		row, err := g.readState(tx, j, []string{cellstate.ParkedKey(name, events.Stream)})
		if err != nil {
			return out, err
		}
		out.Parked = row[0]
	}
	return out, nil
}

func (g *gateway) PassedEvent(ctx context.Context, r *v.PassedEventRequest) (*v.PassedEventResponse, error) {
	name := r.GetSubscriber()
	local, err := store.LocalPosition(g.source, r.GetPosition())
	if err != nil || !valid(name) || len(local) != 15 || int(local[2]) >= g.shards {
		return nil, invalid()
	}
	j := int(local[2])
	s, err := g.stamp(j, r.GetPosition())
	if err != nil {
		return nil, err
	}
	return run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.PassedEventResponse, error) {
		if err := g.audited(tx); err != nil {
			return nil, err
		}
		rec, err := g.readLast(tx, j, s)
		if err != nil {
			return nil, err
		}
		l, passed, err := g.reachedLane(tx, j, name, s)
		if err != nil {
			return nil, err
		}
		if passed && l.Parked > 0 && rec.HasEvent() {
			row, err := g.readState(tx, j, []string{cellstate.ParkedKey(name, streamRef(rec))})
			if err != nil {
				return nil, err
			}
			if row[0].GetVersion() != 0 {
				parks, err := cellstate.ReadParks(row)
				if err != nil {
					return nil, err
				}
				passed = !parks.Unread(rec)
			}
		}
		return v.PassedEventResponse_builder{Passed: passed}.Build(), nil
	})
}

// stageStamped reserves consecutive ordinals starting at base. The caller must
// abort the entire transaction if any mutation fails.
func (g *gateway) stageStamped(tx fdb.Transaction, j int, r *v.CommitDecisionRequest, head, key fdb.Key, headData []byte, base uint16) (*v.CommitDecisionResponse, error) {
	ref := streamRef(r)
	n := uint64(len(r.GetEvents()))
	if string(headData) == deletedHead {
		return nil, cellatomic.Deleted()
	}
	current, err := g.headNumber(headData)

	if err != nil {
		return nil, err
	}
	if current != r.GetExpectedVersion() {
		return nil, connect.NewError(connect.CodeAborted, "stale version")
	}
	var out *v.CommitDecisionResponse
	var raw []byte
	// A pair has one outcome for both streams. Its caller writes that
	// outcome after staging the streams with a nil key.
	if key != nil {
		out = v.CommitDecisionResponse_builder{Version: current + n, Rejection: r.GetRejection()}.Build()
		hash := sha256.Sum256(r.GetPayload())
		// An empty head or a packet's index can save the read of a missing
		// outcome. Still conflict with settled, which writes only this key.
		if r.GetPrepared() && r.HasDecideBefore() {
			if err := tx.AddReadConflictKey(key); err != nil {
				return nil, err
			}
		}
		expiresAt, err := g.outcomeExpiry(r)
		if err != nil {
			return nil, err
		}
		raw, err = g.encodeOutcome(r.GetCommand(), hash[:], [2]uint16{uint16(n)}, out, expiresAt)
		if err != nil {
			return nil, err
		}
		out.SetEpoch(g.tokens.Epoch())
		if expiresAt > 0 {
			tx.Set(g.outcomeExpiryKey(j, expiresAt, ref, r.GetCommandId()), nil)
		}
	}
	if n == 0 {
		if g.index != nil {
			body, count, e := g.splitHead(headData)
			if e != nil {
				return nil, e
			}
			if body == nil {
				body = []byte(emptyHead)
			}
			tx.Set(head, binary.BigEndian.AppendUint64(body, count+1))
		} else if headData == nil {
			tx.Set(head, []byte(emptyHead))
		}
		if key != nil {
			tx.Set(key, append(make([]byte, 12), raw...))
			out.SetToken(g.tokens.Issue(g.tokens.Epoch()))
		}
		return out, nil
	}
	if _, _, err := store.PositionSource(r.GetCausedBy()); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid caused_by position")
	}
	now := g.clockNow().UnixMicro()
	for i, event := range r.GetEvents() {
		version := current + uint64(i) + 1
		rec := v.ClusterRecord_builder{
			StreamType:     ref.Type,
			StreamId:       ref.ID,
			Version:        version,
			Command:        r.GetCommand(),
			RecordedMicros: now,
			RunId:          r.GetRunId(),
			CausedBy:       r.GetCausedBy(),
			CorrelationId:  r.GetCorrelationId(),
			Actor:          r.GetActor(),
			TraceParent:    r.GetTraceParent(),
			Event:          event,
		}.Build()
		data, err := proto.Marshal(rec)
		if size := len(data) + 32; size > maxValue {
			return nil, connect.Errorf(connect.CodeInvalidArgument, "stored event size %d bytes exceeds limit %d", size, maxValue)
		}
		if err != nil {
			return nil, invalid()
		}
		if err := g.stageRecord(tx, j, base+uint16(i), data); err != nil {
			return nil, err
		}
	}
	if err := g.stageBlock(tx, ref, head, headData, current+n, base+uint16(n-1), uint16(n)); err != nil {
		return nil, err
	}
	if r.HasSnapshot() {
		snap := r.GetSnapshot()
		if !valid(snap.GetStateVersion()) || snap.GetVersion() != current+n {
			return nil, invalid()
		}
		if 8+len(snap.GetData()) <= maxValue {
			tx.Set(g.streamKeyAt(j, "snap", ref, snap.GetStateVersion()), encodeSnapshot(snap.GetVersion(), snap.GetData()))
		}
	}
	tx.Add(g.key(j, "counter"), binary.LittleEndian.AppendUint64(nil, n))
	if key != nil {
		stampedValue(tx, key, base+uint16(n-1), raw)
	}
	return out, nil
}

func encodeSnapshot(version uint64, data []byte) []byte {
	buf := make([]byte, 8+len(data))
	binary.BigEndian.PutUint64(buf[:8], version)
	copy(buf[8:], data)
	return buf
}

func decodeSnapshot(raw []byte) (uint64, []byte, bool) {
	if len(raw) < 8 {
		return 0, nil, false
	}
	ver := binary.BigEndian.Uint64(raw[:8])
	if ver == 0 || ver > math.MaxInt64 {
		return 0, nil, false
	}
	return ver, raw[8:], true
}

// outcomeExpiry returns when the outcome of r expires, in Unix seconds, or 0
// for never. The transaction has read by then that there is no outcome. That
// read used an earlier time of the same clock, and a purge waits for cellatomic.ClockSkew.
func (g *gateway) outcomeExpiry(r *v.CommitDecisionRequest) (int64, error) {
	d := g.outcomeRetention
	if r.GetEphemeralOutcome() && (d <= 0 || g.ephemeralRetention < d) {
		d = g.ephemeralRetention
	}
	end, err := cellatomic.OutcomeExpiry(r, g.clockNow(), d)
	if err != nil || end.IsZero() {
		return 0, err
	}
	return end.Add(time.Second - 1).Unix(), nil
}

func (g *gateway) outcomeExpiryKey(j int, expiresAt int64, ref store.StreamRef, commandID string) fdb.Key {
	return g.key(j, "outcome_exp", expiresAt, ref.Type, ref.ID, commandID)
}

// PurgeExpiredOutcomes removes expired command outcomes in bounded batches of
// 256 index entries across log shards starting from a random shard. If
// limit > 0, at most limit index entries are processed. An outcome goes only
// when it has expired by every clock within cellatomic.ClockSkew, because a
// process with a slower one may still decide a request that relies on it.
func (g *gateway) PurgeExpiredOutcomes(ctx context.Context, limit int) (int, error) {
	const batchSize = 256
	total := 0
	start := random.IntN(g.shards)
	for k := range g.shards {
		j := (start + k) % g.shards
		for {
			if err := ctx.Err(); err != nil {
				return total, err
			}
			batchLimit := batchSize
			if limit > 0 {
				rem := limit - total
				if rem <= 0 {
					return total, nil
				}
				if rem < batchLimit {
					batchLimit = rem
				}
			}
			now := g.clockNow().Add(-cellatomic.ClockSkew)
			res, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*int, error) {
				rng, err := fdb.PrefixRange(g.key(j, "outcome_exp"))
				if err != nil {
					return nil, err
				}
				rng.End = g.key(j, "outcome_exp", now.Unix()+1)
				rows := tx.GetRange(rng, fdb.RangeOptions{Limit: batchLimit, Mode: fdb.StreamingModeWantAll}).GetSliceOrPanic()
				if len(rows) == 0 {
					zero := 0
					return &zero, nil
				}
				type entry struct {
					idxKey fdb.Key
					outKey fdb.Key
					fut    fdb.FutureByteSlice
				}
				entries := make([]entry, 0, len(rows))
				for _, kv := range rows {
					parts, e := tuple.Unpack(kv.Key)
					if e != nil || len(parts) != 7 {
						tx.Clear(kv.Key)
						continue
					}
					typ, ok1 := parts[4].(string)
					id, ok2 := parts[5].(string)
					cmdID, ok3 := parts[6].(string)
					if !ok1 || !ok2 || !ok3 {
						tx.Clear(kv.Key)
						continue
					}
					outKey := g.streamKey("outcome", store.StreamRef{Type: typ, ID: id}, cmdID)
					entries = append(entries, entry{
						idxKey: kv.Key,
						outKey: outKey,
						fut:    tx.Get(outKey),
					})
				}
				for _, e := range entries {
					tx.Clear(e.idxKey)
					if outcomeExpired(e.fut.MustGet(), now) {
						tx.Clear(e.outKey)
					}
				}
				n := len(rows)
				return &n, nil
			})
			if err != nil {
				return total, err
			}
			total += *res
			if *res < batchLimit {
				break
			}
		}
	}
	return total, nil
}
