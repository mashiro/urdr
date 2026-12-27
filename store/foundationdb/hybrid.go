package foundationdb

import (
	"bytes"
	"encoding/binary"
	"math"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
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

func (g *gateway) blockPage(tx fdb.ReadTransaction, ref store.StreamRef, after, through uint64, raw []byte, limit int) (*v.ReadHistoryResponse, error) {
	stamps, err := g.positions(tx, ref, after, int(min(uint64(limit), through-after)), raw)
	if err != nil {
		return nil, err
	}
	j := g.shard(ref)
	bodies := make([]fdb.FutureByteSlice, len(stamps))
	records := make([]*v.ClusterRecord, len(stamps))
	for i, s := range stamps {
		bodies[i] = tx.Get(g.key(j, "log", s))
	}
	for i, f := range bodies {
		rec := new(v.ClusterRecord)
		epoch, ok := decodeEvent(f.MustGet(), rec)
		if !ok || streamRef(rec) != ref || rec.GetVersion() != after+uint64(i)+1 {
			return nil, gap()
		}
		if err := g.checkEpoch(j, stamps[i].Bytes(), epoch); err != nil {
			return nil, err
		}
		rec.SetPosition(g.position(j, stamps[i].Bytes()))
		records[i] = rec
	}
	return v.ReadHistoryResponse_builder{ThroughVersion: through, Records: records}.Build(), nil
}

func (g *gateway) checkPosition(tx fdb.ReadTransaction, rec *v.ClusterRecord, s tuple.Versionstamp) error {
	ref := streamRef(rec)
	head, err := g.frozenHead(tx, ref, tx.Get(g.streamKey("head", ref)).MustGet())
	if err != nil {
		return err
	}
	positions, err := g.positions(tx, ref, rec.GetVersion()-1, 1, head)
	if err != nil || positions[0] != s {
		return gap()
	}
	return nil
}
