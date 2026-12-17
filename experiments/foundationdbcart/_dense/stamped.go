package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
	"google.golang.org/protobuf/proto"
)

const auditLifetime = 90 * time.Second

// Reserve half the lifetime for the next scan, starting from this cut.
// A slow audit can consume that allowance. Never extend the deadline.
func auditDelay(elapsed time.Duration) time.Duration {
	const pause = 30 * time.Second
	return max(0, min(pause, auditLifetime/2-elapsed))
}

func (g *gateway) total(raw []byte) (uint64, error) {
	if !g.stamped || raw == nil {
		return number(raw)
	}
	if len(raw) != 8 || binary.LittleEndian.Uint64(raw) > math.MaxInt64 {
		return 0, gap()
	}
	return binary.LittleEndian.Uint64(raw), nil
}

func (g *gateway) token(j int, stamp []byte) string {
	return store.ScopePosition(g.source, "v1"+string([]byte{byte(j)})+string(stamp))
}

func (g *gateway) stamp(j int, token string) (tuple.Versionstamp, error) {
	var s tuple.Versionstamp
	local, err := store.LocalPosition(g.source, token)
	if err != nil || len(local) != 15 || g.token(j, []byte(local[3:])) != token {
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

const indexSize = 12 + sha256.Size

// historyValue follows the stamp and ordinal in the stream history.
func (g *gateway) historyValue(data []byte) []byte {
	if !g.indexed {
		return data
	}
	hash := sha256.Sum256(data)
	return hash[:]
}

func (g *gateway) stageRecord(tx fdb.Transaction, j int, id string, version uint64, ordinal uint16, data []byte) error {
	key, err := tuple.Tuple{tuple.IncompleteVersionstamp(ordinal)}.PackWithVersionstamp(g.key("log", j))
	if err != nil {
		return err
	}
	if g.hybrid {
		hash := sha256.Sum256(data)
		tx.SetVersionstampedKey(fdb.Key(key), append(hash[:], data...))
		return nil
	}
	tx.SetVersionstampedKey(fdb.Key(key), data)
	stampedValue(tx, g.key("history", id, version), ordinal, g.historyValue(data))
	return nil
}

func (g *gateway) outcome(j int, raw []byte, command string, payload []byte) (*v.CommitDecisionResponse, error) {
	if !g.stamped || raw == nil {
		return saved(raw, command, payload)
	}
	if len(raw) < 12 {
		return nil, gap()
	}
	out, err := saved(raw[12:], command, payload)
	if err != nil {
		return nil, err
	}
	if out == nil || out.GetToken() != "" {
		return nil, gap()
	}
	if !bytes.Equal(raw[:12], make([]byte, 12)) {
		out.SetToken(g.token(j, raw[:12]))
	}
	return out, nil
}

// Layout 7 gives even a stream with only no-event outcomes a head.
// The absence of a head therefore rules out every prior command ID.
const emptyHead = "empty"

func (g *gateway) headNumber(raw []byte) (uint64, error) {
	raw, _, err := g.splitHead(raw)
	if err != nil {
		return 0, err
	}
	if g.headProbe && string(raw) == emptyHead {
		return 0, nil
	}
	if g.hybrid && raw != nil {
		return g.blockEnd(raw)
	}
	return number(raw)
}

type writeClockKey struct{}

type writeClock struct {
	version                        time.Duration
	probe                          func(fdb.Transaction)
	start, read, staged, committed time.Time
	attempts                       int
}

func (g *gateway) commitStamped(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	id := r.GetStreamId()
	j := g.shard(id)
	n := uint64(len(r.GetEvents()))
	timing, _ := ctx.Value(writeClockKey{}).(*writeClock)
	if timing != nil {
		timing.start = time.Now()
	}
	var confirmed uint64
	var future fdb.FutureKey
	out, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.CommitDecisionResponse, error) {
		future = nil
		confirmed = 0
		if timing != nil {
			timing.attempts++
		}
		head, key := g.key("head", id), g.key("outcome", id, r.GetCommandId())
		h := tx.Get(head)
		if timing != nil && timing.probe != nil {
			timing.probe(tx)
			timing.version = time.Since(timing.start)
		}
		// A normal conflict read serializes concurrent first decisions. Keep
		// both reads in flight for proposals on existing versions.
		if !g.headProbe || r.GetExpectedVersion() != 0 || h.MustGet() != nil {
			if prior := tx.Get(key).MustGet(); prior != nil {
				return g.outcome(j, prior, r.GetCommand(), r.GetPayload())
			}
		}
		headData := h.MustGet()
		if timing != nil {
			timing.read = time.Now()
		}
		out, err := g.stageStamped(tx, j, r, head, key, headData, 0, nil)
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
		if timing != nil {
			timing.staged = time.Now()
		}
		return out, nil
	})
	if err == nil && confirmed != 0 {
		g.index.confirm(id, r.GetCommandId(), confirmed)
	}
	if err != nil || future == nil {
		return out, err
	}
	stamp, err := future.Get()
	if timing != nil {
		timing.committed = time.Now()
	}
	if err != nil || len(stamp) != 10 {
		return nil, connect.NewError(connect.CodeUnavailable, "unresolved commit stamp")
	}
	out.SetToken(g.token(j, binary.BigEndian.AppendUint16(stamp, uint16(n-1))))
	return out, nil
}

func (g *gateway) stampedPage(tx fdb.ReadTransaction, j int, after string, n int, verify bool) ([]*v.ClusterRecord, error) {
	prefix := g.key("log", j)
	r, err := fdb.PrefixRange(prefix)
	if err != nil {
		return nil, err
	}
	if after != "" {
		stamp, e := g.stamp(j, after)
		if e != nil {
			return nil, gap()
		}
		r.Begin = append(g.key("log", j, stamp), 0)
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
	var copies []fdb.FutureByteSlice
	var byStream map[string][]*v.ClusterRecord
	if verify && g.hybrid {
		byStream = make(map[string][]*v.ClusterRecord)
	}
	for i, row := range rows {
		rec := new(v.ClusterRecord)
		s, err := g.decodeLogRow(j, prefix, row, rec)
		if err != nil {
			return nil, err
		}
		rec.SetPosition(g.token(j, s.Bytes()))
		records[i] = rec
		if verify && g.hybrid {
			id := rec.GetStreamId()
			byStream[id] = append(byStream[id], rec)
		} else if verify {
			copies = append(copies, tx.Get(g.key("history", rec.GetStreamId(), rec.GetVersion())))
		}
	}
	// A page can interleave streams. Check every version and stamp
	// against one directory window per stream at the same read version.
	for id, group := range byStream {
		after := group[0].GetVersion() - 1
		stamps, err := g.positions(tx, id, after, len(group), tx.Get(g.key("head", id)).MustGet())
		if err != nil {
			return nil, err
		}
		for i, rec := range group {
			if rec.GetVersion() != after+uint64(i)+1 || rec.GetPosition() != g.token(j, stamps[i].Bytes()) {
				return nil, gap()
			}
		}
	}
	for i, f := range copies {
		s, _ := g.stamp(j, records[i].GetPosition())
		if !bytes.Equal(f.MustGet(), append(s.Bytes(), g.historyValue(rows[i].Value)...)) {
			return nil, gap()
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
	if g.hybrid {
		row.Value = checkedBody(row.Value)
	}
	if proto.Unmarshal(row.Value, rec) != nil || !rec.HasEvent() || !valid(rec.GetStreamId()) || g.shard(rec.GetStreamId()) != j || rec.GetVersion() == 0 || rec.GetPosition() != "" {
		return tuple.Versionstamp{}, gap()
	}
	return decodeStamp(suffix[1:]), nil
}

func (g *gateway) auditKey() fdb.Key { return tuple.Tuple{"audit", g.domain, g.source}.Pack() }

func (g *gateway) audited(tx fdb.ReadTransaction) error {
	if !g.stamped {
		return nil
	}
	raw := tx.Get(g.auditKey()).MustGet()
	if len(raw) == 8 && binary.BigEndian.Uint64(raw) <= uint64(g.now().UnixNano()) {
		return connect.NewError(connect.CodeDataLoss, "log audit expired")
	}
	if len(raw) != 8 {
		return gap()
	}
	return nil
}

// auditLog fixes an upper key and total at one read version per shard.
// Appends after that cut cannot move the earlier positions.
func (g *gateway) auditLog() error {
	start := g.now()
	for j := range g.shards {
		if err := g.auditShard(j); err != nil {
			return err
		}
	}
	return g.publishAudit(start)
}

func (g *gateway) auditShard(j int) error {
	type cut struct {
		n    uint64
		last string
	}
	x, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		r, e := fdb.PrefixRange(g.key("log", j))
		if e != nil {
			return nil, e
		}
		n, e := g.total(tx.Get(g.key("counter", j)).MustGet())
		if e != nil {
			return nil, e
		}
		rows := tx.GetRange(r, fdb.RangeOptions{Limit: 1, Reverse: true}).GetSliceOrPanic()
		if len(rows) == 0 && n == 0 {
			return cut{}, nil
		}
		if len(rows) != 1 || n == 0 {
			return nil, gap()
		}
		return cut{n, string(rows[0].Key)}, nil
	})
	if err != nil {
		return g.auditError(err)
	}
	c := x.(cut)
	after := ""
	left := c.n
	if g.rangeAudit && !g.hybrid && c.n > 0 {
		checked, e := g.auditRanges(j, c.n, c.last)
		if e != nil {
			return g.auditError(e)
		}
		if checked.n == c.n {
			return nil
		}
		if checked.n > 0 {
			after = g.token(j, checked.last.Bytes())
			left -= checked.n
		}
	}
	for left > 0 {
		n := int(min(left, 256))
		page, e := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) { return g.stampedPage(tx, j, after, n, true) })
		if e != nil {
			return g.auditError(e)
		}
		after = page.([]*v.ClusterRecord)[n-1].GetPosition()
		left -= uint64(n)
		if g.auditPause != nil {
			g.auditPause()
		}
	}
	if c.n != 0 {
		s, _ := g.stamp(j, after)
		if string(g.key("log", j, s)) != c.last {
			return g.auditError(gap())
		}
	}
	return nil
}

func (g *gateway) publishAudit(start time.Time) error {
	_, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		if string(tx.Get(g.auditKey()).MustGet()) == "halt" {
			return nil, gap()
		}
		tx.Set(g.auditKey(), binary.BigEndian.AppendUint64(nil, uint64(start.Add(auditLifetime).UnixNano())))
		return nil, nil
	})
	return err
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

func (g *gateway) passedStamp(ctx context.Context, name, token, local string) (*v.PassedResponse, error) {
	if len(local) != 15 || int(local[2]) >= g.shards {
		return nil, invalid()
	}
	j := int(local[2])
	s, err := g.stamp(j, token)
	if err != nil {
		return nil, err
	}
	return run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.PassedResponse, error) {
		if e := g.audited(tx); e != nil {
			return nil, e
		}
		data := tx.Get(g.key("log", j, s)).MustGet()
		rec := new(v.ClusterRecord)
		if g.hybrid {
			data = checkedBody(data)
		}
		if proto.Unmarshal(data, rec) != nil || !rec.HasEvent() || rec.GetPosition() != "" || !valid(rec.GetStreamId()) || rec.GetVersion() == 0 || g.shard(rec.GetStreamId()) != j {
			return nil, gap()
		}
		if g.hybrid {
			if err := g.checkPosition(tx, rec, s); err != nil {
				return nil, err
			}
		} else if !bytes.Equal(tx.Get(g.key("history", rec.GetStreamId(), rec.GetVersion())).MustGet(), append(s.Bytes(), g.historyValue(data)...)) {
			return nil, gap()
		}
		l, e := readLane(tx.Get(g.key("lane", name, j)).MustGet())
		n, err := g.total(tx.Get(g.key("counter", j)).MustGet())
		if err != nil || e != nil || !g.validLane(l, n) {
			return nil, gap()
		}
		if l.Checkpoint == 0 {
			return new(v.PassedResponse), nil
		}
		at, e := g.stamp(j, l.Position)
		if e != nil {
			return nil, gap()
		}
		return v.PassedResponse_builder{Passed: bytes.Compare(at.Bytes(), s.Bytes()) >= 0}.Build(), nil
	})
}

// stageStamped reserves consecutive ordinals starting at base. The caller must
// abort the entire transaction if any mutation fails.
func (g *gateway) stageStamped(tx fdb.Transaction, j int, r *v.CommitDecisionRequest, head, key fdb.Key, headData []byte, base uint16, cached *[]byte) (*v.CommitDecisionResponse, error) {
	id := r.GetStreamId()
	n := uint64(len(r.GetEvents()))
	current, err := g.headNumber(headData)

	if err != nil {
		return nil, err
	}
	if current != r.GetExpectedVersion() {
		return nil, connect.NewError(connect.CodeAborted, "stale version")
	}
	out := v.CommitDecisionResponse_builder{Version: current + n, Rejection: r.GetRejection()}.Build()
	hash := sha256.Sum256(r.GetPayload())
	data, err := proto.Marshal(out)
	if err != nil {
		return nil, err
	}
	raw := tuple.Tuple{r.GetCommand(), hash[:], data}.Pack()
	if len(raw)+12 > maxValue {
		return nil, invalid()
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
		} else if g.headProbe && headData == nil {
			tx.Set(head, []byte(emptyHead))
		}
		tx.Set(key, append(make([]byte, 12), raw...))
		return out, nil
	}
	now := g.now().UnixMicro()
	for i, event := range r.GetEvents() {
		version := current + uint64(i) + 1
		rec := v.ClusterRecord_builder{StreamId: id, Version: version, Command: r.GetCommand(), RecordedMicros: now, Event: event}.Build()
		data, err := proto.Marshal(rec)
		if err != nil || len(data)+12 > maxValue {
			return nil, invalid()
		}
		if err := g.stageRecord(tx, j, id, version, base+uint16(i), data); err != nil {
			return nil, err
		}
	}
	if g.hybrid {
		if err := g.stageBlock(tx, id, headData, current+n, base+uint16(n-1), uint16(n), cached); err != nil {
			return nil, err
		}
	} else {
		tx.Set(head, binary.BigEndian.AppendUint64(nil, current+n))
	}
	tx.Add(g.key("counter", j), binary.LittleEndian.AppendUint64(nil, n))
	stampedValue(tx, key, base+uint16(n-1), raw)
	return out, nil
}
