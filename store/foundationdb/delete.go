package foundationdb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"maps"
	"math"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

// The head is permanent. The shard has at most one temporary cursor.
// Its original head keeps the remaining directory verifiable until cleanup.
const deletedHead = "deleted"

type deletion struct {
	Ref       store.StreamRef
	Head      []byte
	StepAfter string
	StepsDone bool
	After     uint64
}

// The count occupies the low 63 bits. The high bit lets grants see an
// unfinished deletion without another read on the ordinary path. FDB's
// atomic adds commute with changing this bit while the count fits.
func deleting(counter []byte) bool { return len(counter) == 8 && counter[7]&128 != 0 }

func (g *gateway) pendingDelete(tx fdb.ReadTransaction, j int) (*deletion, error) {
	raw := tx.Get(g.key(j, "deleting")).MustGet()
	if raw == nil {
		return nil, nil
	}
	var d deletion
	if json.Unmarshal(raw, &d) != nil || !validStream(d.Ref) || g.shard(d.Ref) != j {
		return nil, gap()
	}
	n, err := g.headNumber(d.Head)
	if err != nil || n == 0 || d.After >= n {
		return nil, gap()
	}
	return &d, nil
}

func (g *gateway) deletingRef(tx fdb.ReadTransaction, j int, counter []byte) (store.StreamRef, error) {
	if !deleting(counter) {
		return store.StreamRef{}, nil
	}
	d, err := g.pendingDelete(tx, j)
	if err != nil || d == nil {
		return store.StreamRef{}, gap()
	}
	return d.Ref, nil
}

// DeleteStream marks the head and releases ownership in the transaction
// that checks the last acknowledged position. Retries and later deletions
// on the same shard finish an interrupted sweep before starting another.
func (g *gateway) DeleteStream(ctx context.Context, r *v.DeleteStreamRequest) (*v.DeleteStreamResponse, error) {
	if err := cellatomic.CheckDelete(r); err != nil {
		return nil, err
	}
	ref := cellatomic.Ref(r)
	j := g.shard(ref)
	for {
		d, err := g.beginDelete(ctx, r)
		if err != nil {
			return nil, err
		}
		if d == nil {
			return &v.DeleteStreamResponse{}, nil
		}
		for {
			done, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*bool, error) {
				next, err := g.pendingDelete(tx, j)
				if err != nil {
					return nil, err
				}
				finished := next == nil || next.Ref != d.Ref
				if !finished {
					finished, err = g.sweepDelete(tx, j, next)
				}
				return &finished, err
			})
			if err != nil {
				return nil, err
			}
			if *done {
				break
			}
		}
		if d.Ref == ref {
			return &v.DeleteStreamResponse{}, nil
		}
	}
}

func (g *gateway) beginDelete(ctx context.Context, r *v.DeleteStreamRequest) (*deletion, error) {
	ref := cellatomic.Ref(r)
	j := g.shard(ref)
	return run(ctx, g.db.Transact, func(tx fdb.Transaction) (*deletion, error) {
		// A command on the stream that commits after these reads forces a retry,
		// so start them together.
		head := g.streamKey("head", ref)
		stored := tx.Get(head)
		lanes := tx.Snapshot().GetRange(g.laneRange(j), fdb.RangeOptions{Mode: fdb.StreamingModeWantAll})
		claims := tx.GetRange(tupleChildren(g.streamKey("owner", ref)), fdb.RangeOptions{Limit: 1})
		if d, err := g.pendingDelete(tx, j); err != nil || d != nil {
			return d, err
		}
		raw := stored.MustGet()
		if string(raw) == deletedHead {
			return nil, nil
		}
		n, err := g.headNumber(raw)
		if err != nil {
			return nil, err
		}
		if n > 0 {
			if err := g.checkSubscribers(tx, r, j, decodeStamp(raw), lanes); err != nil {
				return nil, err
			}
			if len(claims.GetSliceOrPanic()) > 0 {
				g.releaseClaims(tx, ref)
			}
		}
		tx.Set(head, []byte(deletedHead))
		snaps := tupleChildren(g.streamKey("snap", ref))
		tx.ClearRange(snaps)
		if n == 0 {
			return nil, nil
		}
		d := &deletion{Ref: ref, Head: raw}
		tx.Set(g.key(j, "deleting"), encode(d))
		tx.BitOr(g.key(j, "counter"), binary.LittleEndian.AppendUint64(nil, 1<<63))
		return d, nil
	})
}

// laneRange holds the lane of every subscriber on a shard.
func (g *gateway) laneRange(j int) fdb.KeyRange { return tupleChildren(g.key(j, "lane")) }

// checkSubscribers refuses the deletion while a subscriber has unread events of
// the stream. It removes the failures of those that may miss them.
//
// Workers write their lanes every few milliseconds, so a conflict with each
// write could hold back the deletion forever. The lanes are read as they were
// at the read version, which decides correctly for the commit too:
//   - A lane never moves back, and it parks only events after its checkpoint.
//     Once it has read the stream it stays so.
//   - Only a lane that is new or has not started can become unread. These
//     conflict, as does a new event, which changes the head.
//   - An ignored subscriber may be anywhere. An acknowledgement that parks the
//     stream reads its head, and one that retries it reads its entry, so each
//     of them conflicts with the deletion.
func (g *gateway) checkSubscribers(tx fdb.Transaction, r *v.DeleteStreamRequest, j int, last tuple.Versionstamp, lanes fdb.RangeResult) error {
	unread := cellatomic.NewUnread(r)
	parked := map[string]fdb.FutureByteSlice{}
	prefix := g.key(j, "lane")
	// others is what is left of the range in which a subscriber can start.
	others := g.laneRange(j)
	rows := lanes.Iterator()
	for rows.Advance() {
		row := rows.MustGet()
		fields, err := tuple.Unpack(row.Key[len(prefix):])
		if err != nil || len(fields) != 1 {
			return gap()
		}
		name, ok := fields[0].(string)
		if !ok || name == "" {
			return gap()
		}
		l, err := readLane(row.Value)
		if err != nil {
			return err
		}
		if l.Unstarted {
			continue
		}
		if err := tx.AddReadConflictRange(fdb.KeyRange{Begin: others.Begin, End: row.Key}); err != nil {
			return err
		}
		others.Begin = append(row.Key[:len(row.Key):len(row.Key)], 0)
		unread[name] = true
		if l.Checkpoint == 0 {
			continue
		}
		at, err := g.stamp(j, l.Position)
		if err != nil {
			return gap()
		}
		unread[name] = bytes.Compare(at.Bytes(), last.Bytes()) < 0
		if l.Parked > 0 && !unread[name] {
			parked[name] = tx.Snapshot().Get(g.key(j, "state", cellstate.ParkedKey(name, cellatomic.Ref(r))))
		}
	}
	if err := tx.AddReadConflictRange(others); err != nil {
		return err
	}
	for name, row := range parked {
		unread[name] = row.MustGet() != nil
	}
	behind := maps.Clone(unread)
	if err := unread.Check(r.GetIgnoredSubscribers()); err != nil {
		return err
	}
	// The lanes still count these. The next grant counts what is left.
	for name, missed := range behind {
		if missed {
			key := cellstate.ParkedKey(name, cellatomic.Ref(r))
			tx.Clear(g.key(j, "state", key))
			tx.ClearRange(tupleChildren(g.key(j, "state", []byte(key))))
		}
	}
	return nil
}

// A tombstone has no body. Its digest binds it to this exact log slot.
func isTombstone(key fdb.Key, value []byte) bool {
	if len(value) != sha256.Size {
		return false
	}
	hash := sha256.Sum256(key)
	return bytes.Equal(value, hash[:])
}

const deletePage = 32

func (g *gateway) sweepDelete(tx fdb.Transaction, j int, d *deletion) (bool, error) {
	key := g.key(j, "deleting")
	if !d.StepsDone {
		if err := g.sweepSteps(tx, j, d); err != nil {
			return false, err
		}
		if !d.StepsDone {
			tx.Set(key, encode(d))
			return false, nil
		}
	}
	n, err := g.headNumber(d.Head)
	if err != nil {
		return false, err
	}
	stamps, err := g.positions(tx, d.Ref, d.After, int(min(deletePage, n-d.After)), d.Head)
	if err != nil {
		return false, err
	}
	keys := make([]fdb.Key, len(stamps))
	reads := make([]fdb.FutureByteSlice, len(stamps))
	for i, s := range stamps {
		keys[i] = g.key(j, "log", s)
		reads[i] = tx.Get(keys[i])
	}
	for i, key := range keys {
		rec := new(v.ClusterRecord)
		_, err := g.decodeLogRow(j, g.key(j, "log"), fdb.KeyValue{Key: key, Value: reads[i].MustGet()}, rec)
		if err != nil || streamRef(rec) != d.Ref || rec.GetVersion() != d.After+1 {
			return false, gap()
		}
		hash := sha256.Sum256(key)
		tx.Set(key, hash[:])
		d.After++
	}
	if d.After < n {
		tx.Set(key, encode(d))
		return false, nil
	}
	rng := tupleChildren(g.streamKey("directory", d.Ref))
	tx.ClearRange(rng)
	tx.Clear(key)
	tx.BitAnd(g.key(j, "counter"), binary.LittleEndian.AppendUint64(nil, math.MaxInt64))
	return true, nil
}

// A step key contains its reactor and position. Visit all remaining steps
// on this shard before removing the events that identify their streams.
//
// Reactors record steps of other streams all the time, so this page must not
// conflict with them. A worker that still holds an event of the stream can
// record a step behind the cursor in any case, and removes it when it
// acknowledges the event.
func (g *gateway) sweepSteps(tx fdb.Transaction, j int, d *deletion) error {
	prefix := g.key(j, "state", "step/")
	rng, err := fdb.PrefixRange(prefix[:len(prefix)-1])
	if err != nil {
		return err
	}
	if d.StepAfter != "" {
		rng.Begin = append(g.key(j, "state", d.StepAfter), 0)
	}
	rows := tx.Snapshot().GetRange(rng, fdb.RangeOptions{Limit: deletePage}).GetSliceOrPanic()
	for _, row := range rows {
		fields, err := tuple.Unpack(row.Key)
		if err != nil || len(fields) != 4 {
			return gap()
		}
		name, ok := fields[3].(string)
		if !ok {
			return gap()
		}
		d.StepAfter = name
		pos := cellstate.StepPosition(name)
		if pos == "" {
			continue
		}
		stamp, err := g.stamp(j, pos)
		if err != nil {
			continue
		}
		key := g.key(j, "log", stamp)
		data := tx.Get(key).MustGet()
		rec := new(v.ClusterRecord)
		if _, err := g.decodeLogRow(j, g.key(j, "log"), fdb.KeyValue{Key: key, Value: data}, rec); err != nil {
			return err
		}
		if streamRef(rec) != d.Ref {
			continue
		}
		parts := tupleChildren(g.key(j, "state", []byte(name)))
		tx.ClearRange(parts)
		tx.Clear(row.Key)
	}
	d.StepsDone = len(rows) < deletePage
	return nil
}

// auditHead verifies live rows against the frozen directory even between
// cleanup transactions. A remaining live row after cleanup is corruption.
func (g *gateway) auditHead(tx fdb.ReadTransaction, ref store.StreamRef, raw []byte) ([]byte, error) {
	if string(raw) != deletedHead {
		return raw, nil
	}
	d, err := g.pendingDelete(tx, g.shard(ref))
	if err != nil || d == nil || d.Ref != ref {
		return nil, gap()
	}
	return d.Head, nil
}
