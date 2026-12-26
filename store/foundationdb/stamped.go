package foundationdb

import (
	"bytes"
	"cmp"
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
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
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

// stampBytes is the length of the key of every position: the ten bytes that
// FoundationDB gives a transaction and the ordinal of the event in it.
const stampBytes = 12

func (g *gateway) position(j int, stamp []byte) string {
	return g.log.At(j, string(stamp))
}

// place returns where a position of this log is. It refuses a key that
// FoundationDB cannot have issued.
func (g *gateway) place(position string) (int, tuple.Versionstamp, error) {
	at, err := g.log.Place(position)
	if err != nil {
		return 0, tuple.Versionstamp{}, err
	}
	if !committedStamp(at.Key) {
		return 0, tuple.Versionstamp{}, invalid()
	}
	return at.Shard, decodeStamp([]byte(at.Key)), nil
}

// committedStamp reports whether key can be the one of an event. All ones stand
// for a transaction that has not committed. No transaction commits at version
// zero.
func committedStamp(key string) bool {
	unset, zero := tuple.IncompleteVersionstamp(0).TransactionVersion, [10]byte{}
	return len(key) == stampBytes && key[:len(unset)] != string(unset[:]) && key[:len(zero)] != string(zero[:])
}

// refuse returns the error for a token or a position that err refused. A halted
// domain still answers it.
func (g *gateway) refuse(ctx context.Context, err error) error {
	return cellatomic.Refusal(ctx, err, func(ctx context.Context) error {
		_, err := read(ctx, g, func(fdb.ReadTransaction) (*struct{}, error) { return nil, nil })
		return err
	})
}

// checkResume refuses positions that this log cannot have issued.
func (g *gateway) checkResume(ctx context.Context, positions []string) error {
	for _, p := range positions {
		if _, _, err := g.place(p); err != nil {
			return g.refuse(ctx, err)
		}
	}
	return nil
}

// stamp returns the stamp of a position on shard j.
func (g *gateway) stamp(j int, position string) (tuple.Versionstamp, error) {
	shard, s, err := g.place(position)
	if err != nil {
		return tuple.Versionstamp{}, err
	}
	if shard != j {
		return tuple.Versionstamp{}, invalid()
	}
	return s, nil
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
	tx.SetVersionstampedKey(fdb.Key(key), data)
	return nil
}

// Even a stream with only no-event outcomes has a head.
// The absence of a head therefore rules out every prior command ID, but no
// effect: its outcome can be of another stream.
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

func (g *gateway) commitStamped(ctx context.Context, r *v.CommitDecisionRequest, changes []*v.RowChange) (*v.CommitDecisionResponse, error) {
	ref := streamRef(r)
	j := g.shard(ref)
	n := uint64(len(r.GetEvents()))
	var confirmed uint64
	var future fdb.FutureKey
	var expires time.Time
	var t timing
	out, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.CommitDecisionResponse, error) {
		t.begin()
		future = nil
		confirmed = 0
		head, key := g.streamKeyAt(j, "head", ref), g.streamKey("outcome", cellatomic.Home(r, ref), r.GetCommandId())
		admission := g.admit(tx, ref)
		h := tx.Get(head)
		var o fdb.FutureByteSlice
		if r.HasEffect() {
			// It can have an outcome of another stream, whatever the head says.
			o = tx.Get(key)
		}
		t.issued = time.Now()
		c, err := admission.wait()
		if err != nil {
			return nil, err
		}
		// A normal conflict read serializes concurrent first decisions. Keep
		// both reads in flight for proposals on existing versions. A new stream
		// has no outcome yet.
		if o == nil && (r.GetExpectedVersion() != 0 || h.MustGet() != nil) {
			o = tx.Get(key)
		}
		if o != nil {
			if prior := o.MustGet(); prior != nil {
				out, err := g.replay(tx, ref, h.MustGet(), prior, r)
				if err != nil || out != nil {
					return out, err
				}
			}
		}
		headData := h.MustGet()
		t.read = time.Now()
		contract, err := g.contract(tx, c)
		if err != nil {
			return nil, err
		}
		if err := contract.CheckDecision(c.epoch, r); err != nil {
			return nil, err
		}
		expires = g.tokenExpiry()
		rows := g.readRows(tx, contract, changes, r)
		out, err := g.stageStamped(tx, j, r, head, key, headData, 0, expires)
		if err == nil {
			err = g.writeRows(tx, rows)
		}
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
		return cellatomic.One(earlier), err
	}
	if future == nil {
		return out, nil
	}
	stamp, err := future.Get()
	if err != nil || len(stamp) != 10 {
		return nil, connect.NewError(connect.CodeUnavailable, "unresolved commit stamp")
	}
	out.SetToken(g.tokens.Issue(g.log.Epoch(), expires, g.written(ref, out.GetVersion(), uint16(n), stamp, uint16(n-1))))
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
	epoch, ok := decodeEvent(row.Value, rec)
	if !ok || !validStream(streamRef(rec)) || g.shard(streamRef(rec)) != j || rec.GetVersion() == 0 {
		return tuple.Versionstamp{}, gap()
	}
	return decodeStamp(suffix[1:]), g.checkEpoch(j, suffix[1:], epoch)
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
	a, err := g.auditIn(tx.Snapshot().Get(g.auditKey()).MustGet())
	switch {
	case err != nil:
		return err
	case a.until == auditHalted:
		return errAuditHalted
	case a.until == auditPending:
		return connect.NewError(connect.CodeUnavailable, "log audit pending")
	case a.until <= g.clockNow().UnixNano():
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
	if g.inspecting {
		return nil
	}
	_, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*struct{}, error) {
		if err := g.checkRunning(tx, j)(); err != nil {
			return nil, err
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
		names   []string // Of the subscribers of these lanes.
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
					res.corrupt, res.names = append(res.corrupt, slices.Clone(kv.Key)), append(res.names, name)
				}
			}
			return res, nil
		})
		if err != nil {
			return g.auditError(err)
		}
		if len(page.corrupt) > 0 && !g.inspecting {
			// Isolate corrupt subscriber lanes without halting cell-wide writes.
			// The page may be old by now, so judge what is stored again.
			if _, err := mutate(ctx, g, func(tx fdb.Transaction) (*struct{}, error) {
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
						g.setBack(tx, j, page.names[i])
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
	want := expiry.UnixNano()
	var published time.Time
	_, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*struct{}, error) {
		// This read conflicts with a restore, a halt and another renewal.
		cur, err := g.auditIn(tx.Get(g.auditKey()).MustGet())
		if err != nil {
			return nil, err
		}
		if cur.until == auditHalted {
			return nil, errAuditHalted
		}
		if cur.until >= want {
			published = time.Unix(0, cur.until)
			return &struct{}{}, nil
		}
		tx.Set(g.auditKey(), auditState{cur.epoch, want}.pack())
		published = expiry
		return &struct{}{}, nil
	})
	return published, err
}

// halt stops the Cell. A transaction that has read the control record of its
// shard before cannot commit any more. A process from before a restore can
// misread the log, and must not halt it.
func (g *gateway) halt() error {
	_, err := run(context.Background(), g.db.Transact, func(tx fdb.Transaction) (*struct{}, error) {
		cur, err := g.auditIn(tx.Get(g.auditKey()).MustGet())
		if err != nil {
			return nil, err
		}
		tx.Set(g.auditKey(), auditState{cur.epoch, auditHalted}.pack())
		return new(struct{}), g.eachControl(tx, func(c control, err error) (control, error) {
			if err != nil {
				c = control{epoch: cur.epoch, version: emission.FirstVersion}
			}
			c.halted = true
			return c, nil
		})
	})
	return err
}

func (g *gateway) auditError(err error) error {
	if connect.CodeOf(err) == connect.CodeDataLoss && !g.inspecting {
		if e := g.halt(); e != nil {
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
	return g.reachLane(tx, j, name)(s)
}

// reachLane is reachedLane for several lanes or events. It starts the reads.
func (g *gateway) reachLane(tx fdb.ReadTransaction, j int, name string) func(tuple.Versionstamp) (lane, bool, error) {
	raw, counter := tx.Get(g.key(j, "lane", name)), tx.Get(g.key(j, "counter"))
	return func(s tuple.Versionstamp) (lane, bool, error) { return g.laneAt(j, raw, counter, s) }
}

func (g *gateway) laneAt(j int, raw, counter fdb.FutureByteSlice, s tuple.Versionstamp) (lane, bool, error) {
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
	ranges, err := g.tokens.Verify(r.GetToken(), g.clockNow())
	if err != nil {
		return nil, g.refuse(ctx, err)
	}
	reached := make([]cellstate.Reached, len(ranges))
	return read(ctx, g, func(tx fdb.ReadTransaction) (*v.PassedResponse, error) {
		if len(ranges) == 0 {
			return cellstate.PassedStatus(ranges, reached)
		}
		if err := g.audited(tx); err != nil {
			return nil, err
		}
		for i, events := range ranges {
			if gone(tx.Get(g.streamKey("head", events.Stream)).MustGet()) {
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
	if !valid(name) {
		return nil, invalid()
	}
	j, s, err := g.place(r.GetPosition())
	if err != nil {
		return nil, g.refuse(ctx, err)
	}
	return read(ctx, g, func(tx fdb.ReadTransaction) (*v.PassedEventResponse, error) {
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
			raw := tx.Get(g.key(j, "state", cellstate.ParkedKey(name, streamRef(rec)))).MustGet()
			unread, err := g.unread(tx, j, name, rec, raw)
			if err != nil {
				return nil, err
			}
			passed = !unread
		}
		return v.PassedEventResponse_builder{Passed: passed}.Build(), nil
	})
}

// stageStamped reserves consecutive ordinals starting at base. The caller must
// abort the entire transaction if any mutation fails.
func (g *gateway) stageStamped(tx fdb.Transaction, j int, r *v.CommitDecisionRequest, head, key fdb.Key, headData []byte, base uint16, expires time.Time) (*v.CommitDecisionResponse, error) {
	ref := streamRef(r)
	n := uint64(len(r.GetEvents()))
	if err := refusal(ref, headData); err != nil {
		return nil, err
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
		counts := [2]uint16{uint16(n)}
		if r.HasEffect() {
			raw, err = g.encodeEffect(r, counts, []uint64{out.GetVersion()}, expiresAt, expires, []store.StreamRef{ref})
		} else {
			raw, err = g.encodeOutcome(r.GetCommand(), hash[:], counts, out, expiresAt, expires)
		}
		if err != nil {
			return nil, err
		}
		out.SetEpoch(g.log.Epoch())
		g.saveProof(tx, r, []store.StreamRef{ref}, []uint64{out.GetVersion()})
		if expiresAt > 0 {
			home := cellatomic.Home(r, ref)
			tx.Set(g.outcomeExpiryKey(g.shard(home), expiresAt, home, r.GetCommandId()), nil)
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
			out.SetToken(g.tokens.Issue(g.log.Epoch(), expires))
		}
		return out, nil
	}
	if _, err := store.ParsePosition(r.GetCausedBy()); err != nil {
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
			Event:          cellatomic.StoredEvent(event),
		}.Build()
		data, err := encodeEvent(g.log.Epoch(), rec)
		if err != nil {
			return nil, err
		}
		if size := len(data); size > maxValue {
			return nil, connect.Errorf(connect.CodeInvalidArgument, "stored event size %d bytes exceeds limit %d", size, maxValue)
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

// tokenExpiry is the end of the query period of a command that commits now.
func (g *gateway) tokenExpiry() time.Time { return commandtoken.Expiry(g.clockNow(), g.tokenLifetime) }

// outcomeExpiry returns when the outcome of r expires, in Unix seconds, or 0
// for never. The transaction has read by then that there is no outcome. That
// read used an earlier time of the same clock, and a purge waits for cellatomic.ClockSkew.
func (g *gateway) outcomeExpiry(r *v.CommitDecisionRequest) (int64, error) {
	d := g.outcomeRetention
	if r.GetEphemeralOutcome() && (d <= 0 || g.ephemeralRetention < d) {
		d = g.ephemeralRetention
	}
	end, err := cellatomic.OutcomeExpiry(r, g.clockNow(), d)
	if err != nil {
		return 0, err
	}
	return unixCeil(end), nil
}

// unixCeil returns a time in whole seconds that is not earlier, and 0 for the
// zero time.
func unixCeil(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.Add(time.Second - 1).Unix()
}

func (g *gateway) outcomeExpiryKey(j int, expiresAt int64, ref store.StreamRef, commandID string) fdb.Key {
	return g.key(j, "outcome_exp", expiresAt, ref.Type, ref.ID, commandID)
}

// eventDone is in the index entry of an effect whose event was found done.
var eventDone = []byte{1}

// sendRestored is in the index entry of a send that a restore put back, until a purge
// first looks at it. That one decides by its own retention how long it stays.
var sendRestored = []byte{2}

// PurgeExpiredOutcomes removes expired command outcomes in bounded batches of
// 256 index entries across log shards starting from a random shard. If
// limit > 0, at most limit index entries are processed. An outcome goes only
// when it has expired by every clock within cellatomic.ClockSkew, because a
// process with a slower one may still decide a request that relies on it. That
// of an effect goes only the second time that its handler is found to be done with
// the event, or gone, after cellatomic.EffectGrace. A handler does not go back to
// an event that it has passed, so a snapshot tells, and the workers never conflict
// with this.
func (g *gateway) PurgeExpiredOutcomes(ctx context.Context, limit int) (int, error) {
	released, failed := g.releaseSends(ctx, limit)
	n, err := g.purgeExpired(ctx, limit)
	return max(n, released), cmp.Or(err, failed)
}

func (g *gateway) purgeExpired(ctx context.Context, limit int) (int, error) {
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
				running := g.checkRunning(tx, j)
				rng, err := fdb.PrefixRange(g.key(j, "outcome_exp"))
				if err != nil {
					return nil, err
				}
				rng.End = g.key(j, "outcome_exp", now.Unix()+1)
				rows := tx.GetRange(rng, fdb.RangeOptions{Limit: batchLimit, Mode: fdb.StreamingModeWantAll}).GetSliceOrPanic()
				if err := running(); err != nil {
					return nil, err
				}
				if len(rows) == 0 {
					zero := 0
					return &zero, nil
				}
				type entry struct {
					idxKey    fdb.Key
					outKey    fdb.Key
					fut       fdb.FutureByteSlice
					ref       store.StreamRef
					commandID string
					seen      bool // An earlier purge found the event done.
					restored  bool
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
					ref := store.StreamRef{Type: typ, ID: id}
					outKey := g.streamKey("outcome", ref, cmdID)
					entries = append(entries, entry{
						idxKey:    kv.Key,
						outKey:    outKey,
						fut:       tx.Get(outKey),
						ref:       ref,
						commandID: cmdID,
						seen:      bytes.Equal(kv.Value, eventDone),
						restored:  bytes.Equal(kv.Value, sendRestored),
					})
				}
				var effects []*savedOutcome
				var waiting []entry
				for _, e := range entries {
					tx.Clear(e.idxKey)
					o, err := parseOutcome(e.fut.MustGet())
					if err != nil || !o.expired(now) {
						continue
					}
					if e.restored && g.outcomeRetention <= 0 {
						continue // It stays for good, like those that the Cell records itself.
					}
					if o.effect() {
						effects, waiting = append(effects, o), append(waiting, e)
						continue
					}
					tx.Clear(e.outKey)
				}
				var done []*savedOutcome
				var doneIDs []string
				var over []entry
				for i, passed := range g.effectsDone(tx.Snapshot(), effects) {
					e := waiting[i]
					switch {
					case !passed:
						tx.Set(g.outcomeExpiryKey(j, now.Add(cellatomic.EffectRecheck).Unix(), e.ref, e.commandID), nil)
					case !e.seen:
						tx.Set(g.outcomeExpiryKey(j, now.Add(cellatomic.EffectGrace(g.outcomeRetention)).Unix(), e.ref, e.commandID), eventDone)
					default:
						done, doneIDs, over = append(done, effects[i]), append(doneIDs, e.commandID), append(over, e)
					}
				}
				cleared, err := g.clearSends(tx, done, doneIDs)
				if err != nil {
					return nil, err
				}
				for i, e := range over {
					if cleared[i] {
						tx.Clear(e.outKey)
					} else {
						tx.Set(g.outcomeExpiryKey(j, now.Add(cellatomic.EffectRecheck).Unix(), e.ref, e.commandID), nil)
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
