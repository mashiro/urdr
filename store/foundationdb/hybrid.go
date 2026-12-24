package foundationdb

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"sync/atomic"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
	"google.golang.org/protobuf/proto"
)

// Each entry stores the last stamp, last version and event count of one
// decision. Only the first entry needs a stamp assigned by this transaction.
const entryBytes = 12 + 8 + 2

func (g *gateway) blockEnd(raw []byte) (uint64, error) {
	if len(raw) == 0 || len(raw)%entryBytes != 0 || len(raw) > g.blockEntries*entryBytes {
		return 0, gap()
	}
	end := binary.BigEndian.Uint64(raw[12:])
	if end == 0 || end > math.MaxInt64 {
		return 0, gap()
	}
	return end, nil
}

func (g *gateway) stageBlock(tx fdb.Transaction, ref store.StreamRef, head fdb.Key, prior []byte, end uint64, last, count uint16) error {
	prior, decisions, err := g.splitHead(prior)
	if err != nil {
		return err
	}
	if string(prior) == emptyHead {
		prior = nil
	}
	if len(prior) == g.blockEntries*entryBytes {
		tx.Set(g.streamKey("directory", ref, end-uint64(count)), prior)
		prior = nil
	}
	data := binary.BigEndian.AppendUint64(nil, end)
	data = binary.BigEndian.AppendUint16(data, count)
	data = append(data, prior...)
	if g.index != nil {
		data = binary.BigEndian.AppendUint64(data, decisions+1)
	}

	stampedValue(tx, head, last, data)
	return nil
}

// blockPositions fills only the requested slice in ascending stream order.
func (g *gateway) blockPositions(raw []byte, after uint64, stamps []tuple.Versionstamp) error {
	end, err := g.blockEnd(raw)
	if err != nil {
		return err
	}
	for len(raw) > 0 {
		s := decodeStamp(raw)
		n := uint64(binary.BigEndian.Uint16(raw[20:]))
		if n == 0 || n > 256 || n > end || n > uint64(s.UserVersion)+1 || binary.BigEndian.Uint64(raw[12:]) != end {
			return gap()
		}
		for version := max(after+1, end-n+1); version <= min(end, after+uint64(len(stamps))); version++ {
			pos := s
			pos.UserVersion -= uint16(end - version)
			slot := &stamps[version-after-1]
			if *slot != (tuple.Versionstamp{}) {
				return gap()
			}
			*slot = pos
		}
		end -= n
		raw = raw[entryBytes:]
	}
	return nil
}

func (g *gateway) positions(tx fdb.ReadTransaction, ref store.StreamRef, after uint64, n int, raw []byte) ([]tuple.Versionstamp, error) {
	raw, _, err := g.splitHead(raw)
	if err != nil {
		return nil, err
	}
	end, err := g.blockEnd(raw)
	if err != nil || end < after+uint64(n) {
		return nil, gap()
	}
	result := make([]tuple.Versionstamp, n)
	if err := g.blockPositions(raw, after, result); err != nil {
		return nil, err
	}
	if result[0] == (tuple.Versionstamp{}) {
		bounds := tupleChildren(g.streamKey("directory", ref))
		bounds.Begin = g.streamKey("directory", ref, after+1)
		rows := tx.GetRange(bounds, fdb.RangeOptions{Limit: 1 + (n+g.blockEntries-2)/g.blockEntries}).GetSliceOrPanic()
		for _, row := range rows {
			last, err := g.blockEnd(row.Value)
			if err != nil || len(row.Value) != g.blockEntries*entryBytes || !bytes.Equal(row.Key, g.streamKey("directory", ref, last)) {
				return nil, gap()
			}
			if err := g.blockPositions(row.Value, after, result); err != nil {
				return nil, err
			}
			if last >= after+uint64(n) {
				break
			}
		}
	}
	for i, s := range result {
		if s == (tuple.Versionstamp{}) || i > 0 && bytes.Compare(result[i-1].Bytes(), s.Bytes()) >= 0 {
			return nil, gap()
		}
	}
	return result, nil
}

func checkedBody(data []byte) []byte {
	if len(data) < sha256.Size {
		return nil
	}
	body := data[sha256.Size:]
	hash := sha256.Sum256(body)
	if !bytes.Equal(hash[:], data[:sha256.Size]) {
		return nil
	}
	return body
}

func (g *gateway) blockPage(tx fdb.ReadTransaction, ref store.StreamRef, after, through uint64, raw []byte, prefetch func() map[uint64]*v.ClusterRecord, limit int) (*v.ReadHistoryResponse, error) {
	stamps, err := g.positions(tx, ref, after, int(min(uint64(limit), through-after)), raw)
	if err != nil {
		return nil, err
	}
	var copies map[uint64]*v.ClusterRecord
	if prefetch != nil {
		copies = prefetch()
	}
	j := g.shard(ref)
	bodies := make([]fdb.FutureByteSlice, len(stamps))
	records := make([]*v.ClusterRecord, len(stamps))
	for i, s := range stamps {
		version := after + uint64(i) + 1
		if r := copies[version]; r != nil && r.HasEvent() && r.GetVersion() == version && streamRef(r) == ref && r.GetPosition() == g.position(j, s.Bytes()) {
			records[i] = r
			continue
		}
		if g.tail != nil {
			if r := g.tail.get(ref, version, g.position(j, s.Bytes())); r != nil {
				records[i] = r
				continue
			}
		}
		bodies[i] = tx.Get(g.key(j, "log", s))
	}
	for i, f := range bodies {
		if records[i] != nil {
			continue
		}
		rec := new(v.ClusterRecord)
		if proto.Unmarshal(checkedBody(f.MustGet()), rec) != nil || !rec.HasEvent() || rec.GetPosition() != "" || streamRef(rec) != ref || rec.GetVersion() != after+uint64(i)+1 {
			return nil, gap()
		}
		if err := g.checkEpoch(j, stamps[i].Bytes(), rec); err != nil {
			return nil, err
		}
		rec.SetPosition(g.position(j, stamps[i].Bytes()))
		records[i] = rec
	}
	return v.ReadHistoryResponse_builder{ThroughVersion: through, Records: records}.Build(), nil
}

func (g *gateway) checkPosition(tx fdb.ReadTransaction, rec *v.ClusterRecord, s tuple.Versionstamp) error {
	ref := streamRef(rec)
	head, err := g.auditHead(tx, ref, tx.Get(g.streamKey("head", ref)).MustGet())
	if err != nil {
		return err
	}
	positions, err := g.positions(tx, ref, rec.GetVersion()-1, 1, head)
	if err != nil || positions[0] != s {
		return gap()
	}
	return nil
}

// recentEvents retains a bounded set of immutable, already copied records.
// A collision or a stale replica can only cause a miss.
type recentEvents struct {
	slots [4096]atomic.Pointer[v.ClusterRecord]
	hits  atomic.Int64
}

func (r *recentEvents) slot(ref store.StreamRef) *atomic.Pointer[v.ClusterRecord] {
	return &r.slots[store.Shard(ref, len(r.slots))]
}

func (r *recentEvents) put(rec *v.ClusterRecord) {
	if proto.Size(rec) <= 4096 {
		r.slot(streamRef(rec)).Store(rec)
	}
}

func (r *recentEvents) get(ref store.StreamRef, version uint64, position string) *v.ClusterRecord {
	rec := r.slot(ref).Load()
	if rec == nil || streamRef(rec) != ref || rec.GetVersion() != version || rec.GetPosition() != position {
		return nil
	}
	r.hits.Add(1)
	return proto.CloneOf(rec)
}
