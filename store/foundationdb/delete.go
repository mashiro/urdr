package foundationdb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"maps"
	"math"
	"slices"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

// The head is permanent. The shard has at most one temporary cursor.
// Its original head keeps the remaining directory verifiable until cleanup.
const deletedHead = "deleted"

// A stream that an erasure has closed, and one that it has decided to erase,
// keep their head in front of one of these marks. A head ends with a count of
// decisions or events, which never reaches these letters, or with a word. A mark
// can be added without a read of the head, so a stream that gets commands all the
// time cannot hold it back.
const (
	closedMark  = " closing"
	erasingMark = " erasing"
)

// markOf returns the mark of a head and the head without it. A stream without
// a decision has none.
func markOf(raw []byte) (emission.Mark, []byte) {
	m := emission.Open
	if head, ok := bytes.CutSuffix(raw, []byte(closedMark)); ok {
		m, raw = emission.Closed, head
	} else if head, ok := bytes.CutSuffix(raw, []byte(erasingMark)); ok {
		m, raw = emission.Erased, head
	}
	if string(raw) == deletedHead {
		m = emission.Erased
	}
	if m != emission.Open && len(raw) == 0 {
		raw = nil
	}
	return m, raw[:len(raw):len(raw)]
}

// gone tells whether the stream is deleted. Its events can still be there.
func gone(raw []byte) bool {
	m, _ := markOf(raw)
	return m == emission.Erased
}

// refusal tells why a stream takes no command.
func refusal(ref store.StreamRef, raw []byte) error {
	switch m, _ := markOf(raw); m {
	case emission.Closed:
		return cellatomic.Closing(ref)
	case emission.Erased:
		return cellatomic.Deleted()
	case emission.Open:
	}
	return nil
}

type deletion struct {
	Ref       store.StreamRef
	Head      []byte
	After     uint64
	StepAfter string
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
	if err != nil || n == 0 || d.After > n {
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

// erasingKey is there from the decision of an erasure until the deletion of the
// events begins. The keys of a shard are together, so that a grant finds the
// streams to leave out with one read, which is almost always empty. A reader of the
// log does the same.
func (g *gateway) erasingKey(ref store.StreamRef) fdb.Key {
	return g.key(g.shard(ref), "erasing", ref.Type, ref.ID)
}

// erasing starts to read these streams. A grant in the same transaction conflicts
// with a decision that it has not seen.
func (g *gateway) erasing(tx fdb.ReadTransaction, j int) func() (map[store.StreamRef]bool, error) {
	prefix := g.key(j, "erasing")
	rows := tx.GetRange(tupleChildren(prefix), fdb.RangeOptions{Mode: fdb.StreamingModeWantAll})
	return func() (map[store.StreamRef]bool, error) {
		out := map[store.StreamRef]bool{}
		for _, row := range rows.GetSliceOrPanic() {
			fields, err := tuple.Unpack(row.Key[len(prefix):])
			if err != nil || len(fields) != 2 {
				return nil, gap()
			}
			typ, ok := fields[0].(string)
			id, valid := fields[1].(string)
			if !ok || !valid {
				return nil, gap()
			}
			out[store.StreamRef{Type: typ, ID: id}] = true
		}
		return out, nil
	}
}

// DeleteStream marks the head and releases ownership in the transaction
// that checks the last acknowledged position. Retries and later deletions
// on the same shard finish an interrupted sweep before starting another.
func (g *gateway) DeleteStream(ctx context.Context, r *v.DeleteStreamRequest) (*v.DeleteStreamResponse, error) {
	if err := cellatomic.CheckDelete(r); err != nil {
		return nil, err
	}
	if err := g.deleteStream(ctx, cellatomic.Ref(r), g.checkDelete(r)); err != nil {
		return nil, err
	}
	return &v.DeleteStreamResponse{}, nil
}

func (g *gateway) checkDelete(r *v.DeleteStreamRequest) func(fdb.Transaction) error {
	return func(tx fdb.Transaction) error {
		t := &emissionTx{g: g, tx: tx}
		if err := emission.CheckDelete(t, cellatomic.Ref(r)); err != nil {
			return err
		}
		return t.Drained(r)
	}
}

// deleteStream ends when the events are gone. check decides in the transaction
// that marks the head.
func (g *gateway) deleteStream(ctx context.Context, ref store.StreamRef, check func(fdb.Transaction) error) error {
	j := g.shard(ref)
	for {
		d, err := g.beginDelete(ctx, ref, check)
		if err != nil || d == nil {
			return err
		}
		for {
			done, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*bool, error) {
				running := g.checkRunning(tx, j)
				next, err := g.pendingDelete(tx, j)
				if e := running(); e != nil {
					return nil, e
				}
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
				return err
			}
			if *done {
				break
			}
		}
		if d.Ref == ref {
			return nil
		}
	}
}

func (g *gateway) beginDelete(ctx context.Context, ref store.StreamRef, check func(fdb.Transaction) error) (*deletion, error) {
	j := g.shard(ref)
	return run(ctx, g.db.Transact, func(tx fdb.Transaction) (*deletion, error) {
		running := g.checkRunning(tx, j)
		// A command on the stream that commits after these reads forces a retry,
		// so start them together.
		head := g.streamKey("head", ref)
		stored := tx.Get(head)
		claims := tx.GetRange(tupleChildren(g.streamKey("owner", ref)), fdb.RangeOptions{Limit: 1})
		rows := tx.GetRange(tupleChildren(g.streamKey("row-of", ref)), fdb.RangeOptions{Mode: fdb.StreamingModeWantAll})
		if err := running(); err != nil {
			return nil, err
		}
		if d, err := g.pendingDelete(tx, j); err != nil || d != nil {
			return d, err
		}
		_, raw := markOf(stored.MustGet())
		if string(raw) == deletedHead {
			return nil, nil
		}
		if err := check(tx); err != nil {
			return nil, err
		}
		n, err := g.headNumber(raw)
		if err != nil {
			return nil, err
		}
		if n > 0 && len(claims.GetSliceOrPanic()) > 0 {
			g.releaseClaims(tx, ref)
		}
		if err := g.clearRows(tx, ref, rows.GetSliceOrPanic()); err != nil {
			return nil, err
		}
		if err := tx.AddWriteConflictKey(g.markChanged(ref)); err != nil {
			return nil, err
		}
		tx.Set(head, []byte(deletedHead))
		tx.Clear(g.erasingKey(ref))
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
//     Once it has read the stream it stays so. An operator can clear a lane and
//     start it again, which is then the same as doing so after the deletion.
//   - A handover gives a frozen lane the parked streams of another one, so it
//     conflicts with their entries.
//   - Only a lane that is new or has not started can become unread. These
//     conflict, as does a new event, which changes the head.
//   - An ignored subscriber may be anywhere. An acknowledgement that parks the
//     stream reads its head, and one that retries it reads its entry, so each
//     of them conflicts with the deletion.
//
// A restore writes the control record that checkRunning reads.
func (g *gateway) checkSubscribers(tx fdb.Transaction, r *v.DeleteStreamRequest, j int, last tuple.Versionstamp, lanes fdb.RangeResult) error {
	ref := cellatomic.Ref(r)
	if err := tx.AddReadConflictKey(g.streamKey("pending", ref)); err != nil {
		return err
	}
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
		if err := l.Effects.CanDelete(ref); err != nil {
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
		if entry := g.key(j, "state", cellstate.ParkedKey(name, cellatomic.Ref(r))); l.Frozen {
			// A handover can park streams that the lane has passed.
			parked[name] = tx.Get(entry)
		} else if l.Parked > 0 && !unread[name] {
			parked[name] = tx.Snapshot().Get(entry)
		}
	}
	if err := tx.AddReadConflictRange(others); err != nil {
		return err
	}
	for name, row := range parked {
		unread[name] = unread[name] || row.MustGet() != nil
	}
	behind := maps.Clone(unread)
	if err := unread.Check(r.GetIgnoredSubscribers()); err != nil {
		return err
	}
	for name, missed := range behind {
		if missed {
			if err := g.unpark(tx, name, ref); err != nil {
				return err
			}
		}
	}
	return nil
}

// unpark removes the failure of a subscriber for a stream. It counts it apart from the
// lane (unparkedKey).
func (g *gateway) unpark(tx fdb.Transaction, name string, ref store.StreamRef) error {
	j, key := g.shard(ref), cellstate.ParkedKey(name, ref)
	entries, err := g.readState(tx, j, []string{key})
	if err != nil || entries[0].GetVersion() == 0 {
		return err
	}
	changes, err := cellstate.DeliveryChanges(map[string]*v.StateEntry{key: entries[0]}, map[string]*v.StateEntry{key: nil})
	if err != nil {
		return err
	}
	if err := g.writeState(tx, j, key, entries[0], nil); err != nil {
		return err
	}
	change := changes[name]
	if err := g.repair(tx, j, name, &change); err != nil {
		return err
	}
	needs := ""
	for name := range change.Needs {
		needs = name
	}
	for _, s := range change.Drop {
		tx.Clear(g.slotKey(j, name, s))
	}
	tx.Add(g.unparkedKey(j, name, needs), binary.LittleEndian.AppendUint64(nil, 1))
	return nil
}

// repair looks for the slots of the entries that cannot be read.
func (g *gateway) repair(tx fdb.Transaction, j int, name string, d *cellstate.DeliveryChange) error {
	if len(d.Damaged) == 0 {
		return nil
	}
	slots, err := g.waits(tx.Snapshot(), g.key(j, "parked", name), 0)
	if err != nil {
		return err
	}
	d.Repair(slices.DeleteFunc(slots, func(s cellstate.Slot) bool { return !s.Has(d.Damaged) }))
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

// sweepDelete erases one page of the events, or else of the steps. A step must
// not outlive its event, although a worker can record one at any time. So the
// steps go in later transactions than the last event. A step that committed
// before its event went is then in sight, and applyState drops a later one.
func (g *gateway) sweepDelete(tx fdb.Transaction, j int, d *deletion) (bool, error) {
	key := g.key(j, "deleting")
	n, err := g.headNumber(d.Head)
	if err != nil {
		return false, err
	}
	if d.After < n {
		if err := g.sweepEvents(tx, j, d, n); err != nil {
			return false, err
		}
		tx.Set(key, encode(d))
		return false, nil
	}
	done, err := g.sweepSteps(tx, j, d)
	if err != nil {
		return false, err
	}
	if !done {
		tx.Set(key, encode(d))
		return false, nil
	}
	rng := tupleChildren(g.streamKey("directory", d.Ref))
	tx.ClearRange(rng)
	tx.Clear(key)
	tx.BitAnd(g.key(j, "counter"), binary.LittleEndian.AppendUint64(nil, math.MaxInt64))
	return true, nil
}

// sweepEvents turns the next page of the n events into tombstones.
func (g *gateway) sweepEvents(tx fdb.Transaction, j int, d *deletion, n uint64) error {
	stamps, err := g.positions(tx, d.Ref, d.After, int(min(deletePage, n-d.After)), d.Head)
	if err != nil {
		return err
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
			return gap()
		}
		hash := sha256.Sum256(key)
		tx.Set(key, hash[:])
		d.After++
	}
	return nil
}

// sweepSteps erases the steps of deleted events, page by page, and reports
// whether it saw the last one. A step key contains its group and position,
// so this visits all steps on the shard. Groups record steps of other
// streams all the time, so a page must not conflict with them.
func (g *gateway) sweepSteps(tx fdb.Transaction, j int, d *deletion) (bool, error) {
	prefix := g.key(j, "state", "step/")
	rng, err := fdb.PrefixRange(prefix[:len(prefix)-1])
	if err != nil {
		return false, err
	}
	if d.StepAfter != "" {
		rng.Begin = append(g.key(j, "state", d.StepAfter), 0)
	}
	rows := tx.Snapshot().GetRange(rng, fdb.RangeOptions{Limit: deletePage}).GetSliceOrPanic()
	for _, row := range rows {
		fields, err := tuple.Unpack(row.Key)
		if err != nil || len(fields) != 4 {
			return false, gap()
		}
		name, ok := fields[3].(string)
		if !ok {
			return false, gap()
		}
		d.StepAfter = name
		event, ok := g.stepEvent(j, name)
		if !ok || !isTombstone(event, tx.Get(event).MustGet()) {
			continue
		}
		tx.ClearRange(tupleChildren(g.key(j, "state", []byte(name))))
		tx.Clear(row.Key)
	}
	return len(rows) < deletePage, nil
}

// stepEvent returns the log key of the event that a step belongs to. A state key
// can look like a step without a position of this log, also one of an event that
// a restore removed. It belongs to no event then.
func (g *gateway) stepEvent(j int, step string) (fdb.Key, bool) {
	stamp, err := g.stamp(j, cellstate.StepPosition(step))
	if err != nil {
		return nil, false
	}
	return g.key(j, "log", stamp), true
}

// stepWrite is a step to record, with a read of its event.
type stepWrite struct {
	step  string
	event fdb.Key
	row   fdb.FutureByteSlice
}

// gone reports that the log does not have the event any more.
func (w stepWrite) gone() bool {
	raw := w.row.MustGet()
	return raw == nil || isTombstone(w.event, raw)
}

// stepEvents starts to read the events of the steps that a request records. The
// caller leaves out the steps of deleted events, because the sweep does not come
// back for them. The reads conflict with a deletion that commits meanwhile.
func (g *gateway) stepEvents(tx fdb.ReadTransaction, j int, r *v.ApplyStateRequest) []stepWrite {
	var out []stepWrite
	for _, change := range r.GetChanges() {
		if event, ok := g.stepEvent(j, change.GetKey()); ok && !change.GetDelete() {
			out = append(out, stepWrite{change.GetKey(), event, tx.Get(event)})
		}
	}
	return out
}

// auditHead verifies live rows against the frozen directory even between
// cleanup transactions. A remaining live row after cleanup is corruption.
func (g *gateway) auditHead(tx fdb.ReadTransaction, ref store.StreamRef, raw []byte) ([]byte, error) {
	if _, raw = markOf(raw); string(raw) != deletedHead {
		return raw, nil
	}
	d, err := g.pendingDelete(tx, g.shard(ref))
	if err != nil || d == nil || d.Ref != ref {
		return nil, gap()
	}
	return d.Head, nil
}
