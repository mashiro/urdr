package foundationdb

import (
	"bytes"
	"context"
	"encoding/binary"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
)

// A string tuple component holds a header and the first bytes of the
// value. Overflow uses the distinct byte-string tuple type, so prefix
// scans see only real entries. All pieces change in one transaction.
const stateHeader = 12
const stateInline = maxValue - stateHeader

func (g *gateway) stateEntry(tx fdb.ReadTransaction, j int, k string, raw []byte) (*v.StateEntry, error) {
	if raw == nil {
		return v.StateEntry_builder{Key: k}.Build(), nil
	}
	if len(raw) < stateHeader {
		return nil, gap()
	}
	version := binary.BigEndian.Uint64(raw)
	n := int(binary.BigEndian.Uint32(raw[8:]))
	value := raw[stateHeader:]
	if version == 0 || len(value) != min(n, stateInline) {
		return nil, gap()
	}
	if n > stateInline {
		rng := tupleChildren(g.key(j, "state", []byte(k)))
		rows := tx.GetRange(rng, fdb.RangeOptions{}).GetSliceOrPanic()
		for i, row := range rows {
			if !bytes.Equal(row.Key, g.key(j, "state", []byte(k), i)) {
				return nil, gap()
			}
			value = append(value, row.Value...)
		}
		if len(value) != n {
			return nil, gap()
		}
	}
	return v.StateEntry_builder{Key: k, Version: version, Value: value}.Build(), nil
}

func (g *gateway) readState(tx fdb.ReadTransaction, j int, keys []string) ([]*v.StateEntry, error) {
	fs := make([]fdb.FutureByteSlice, len(keys))
	for i, k := range keys {
		fs[i] = tx.Get(g.key(j, "state", k))
	}
	entries := make([]*v.StateEntry, len(keys))
	for i, k := range keys {
		e, err := g.stateEntry(tx, j, k, fs[i].MustGet())
		if err != nil {
			return nil, err
		}
		entries[i] = e
	}
	return entries, nil
}

func (g *gateway) GetState(ctx context.Context, r *v.GetStateRequest) (*v.GetStateResponse, error) {
	if err := cellstate.Validate(g.shards, r.GetShard(), r.GetKeys()...); err != nil {
		return nil, err
	}
	return read(ctx, g, func(tx fdb.ReadTransaction) (*v.GetStateResponse, error) {
		var marker fdb.FutureByteSlice
		k := cellstate.GenerationKey(r.GetSubscriber())
		if r.GetSubscriber() != "" {
			marker = tx.Get(g.key(0, "state", k))
		}
		entries, err := g.readState(tx, int(r.GetShard()), r.GetKeys())
		if err != nil {
			return nil, err
		}
		var e *v.StateEntry
		if marker != nil {
			e, err = g.stateEntry(tx, 0, k, marker.MustGet())
			if err != nil {
				return nil, err
			}
		}
		return cellstate.Snapshot(entries, e, g.log.Restored())
	})
}

func (g *gateway) ScanState(ctx context.Context, r *v.ScanStateRequest) (*v.ScanStateResponse, error) {
	if err := cellstate.Validate(g.shards, r.GetShard()); err != nil {
		return nil, err
	}
	if id := r.GetPoller(); id != "" && r.GetLimit() != 0 && r.GetAfter() == "" && r.GetPrefix() == g.dueQueue() {
		if len(id) > 128 {
			return nil, invalid()
		}
		return g.pollTimers(ctx, r)
	}
	rng, err := g.stateRange(r)
	if err != nil {
		return nil, err
	}
	return read(ctx, g, func(tx fdb.ReadTransaction) (*v.ScanStateResponse, error) {
		if r.GetLimit() == 0 || bytes.Compare(rng.Begin.FDBKey(), rng.End.FDBKey()) >= 0 {
			return &v.ScanStateResponse{}, nil
		}
		return g.scanPage(tx, r, rng)
	})
}

// A sleeping watch can answer an idle poll without packing any keys.
func (g *gateway) stateRange(r *v.ScanStateRequest) (fdb.KeyRange, error) {
	j := int(r.GetShard())
	rng := statePrefix(g.key(j, "state", r.GetPrefix()))
	if r.GetAfter() >= r.GetPrefix() {
		rng.Begin = append(g.key(j, "state", r.GetAfter()), 0)
	}
	return rng, nil
}

// statePrefix covers every key that goes on after the last string of prefix.
func statePrefix(prefix fdb.Key) fdb.KeyRange {
	rng, err := fdb.PrefixRange(prefix[:len(prefix)-1]) // Without the terminator.
	if err != nil {
		panic(err)
	}
	return rng
}

func (g *gateway) scanPage(tx fdb.ReadTransaction, r *v.ScanStateRequest, rng fdb.KeyRange) (*v.ScanStateResponse, error) {
	j := int(r.GetShard())
	rows := tx.GetRange(rng, fdb.RangeOptions{Limit: int(r.GetLimit())}).GetSliceOrPanic()
	out := v.ScanStateResponse_builder{}
	for _, row := range rows {
		e, err := g.stateRow(tx, j, row)
		if err != nil {
			return nil, err
		}
		out.Entries = append(out.Entries, e)
	}
	return out.Build(), nil
}

func (g *gateway) stateRow(tx fdb.ReadTransaction, j int, row fdb.KeyValue) (*v.StateEntry, error) {
	parts, err := tuple.Unpack(row.Key)
	if err != nil || len(parts) != 4 {
		return nil, gap()
	}
	k, ok := parts[3].(string)
	if !ok {
		return nil, gap()
	}
	return g.stateEntry(tx, j, k, row.Value)
}

func (g *gateway) writeState(tx fdb.Transaction, j int, k string, old, e *v.StateEntry) error {
	if len(old.GetValue()) > stateInline {
		rng := tupleChildren(g.key(j, "state", []byte(k)))
		tx.ClearRange(rng)
	}
	key := g.key(j, "state", k)
	if e == nil {
		tx.Clear(key)
		return nil
	}
	data := e.GetValue()
	header := binary.BigEndian.AppendUint64(nil, e.GetVersion())
	header = binary.BigEndian.AppendUint32(header, uint32(len(data)))
	n := min(len(data), stateInline)
	tx.Set(key, append(header, data[:n]...))
	for offset := n; offset < len(data); offset += maxValue {
		tx.Set(g.key(j, "state", []byte(k), (offset-n)/maxValue), data[offset:min(len(data), offset+maxValue)])
	}
	return nil
}

func (g *gateway) ApplyState(ctx context.Context, r *v.ApplyStateRequest) (*v.ApplyStateResponse, error) {
	keys := cellstate.Keys(r)
	if err := cellstate.Validate(g.shards, r.GetShard(), keys...); err != nil {
		return nil, err
	}
	if err := emission.CheckState(g.log.Epoch(), r); err != nil {
		return nil, err
	}
	return run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.ApplyStateResponse, error) {
		running := g.checkRunning(tx, int(r.GetShard()))
		out, err := g.applyState(tx, r)
		if e := running(); e != nil {
			return nil, e
		}
		return out, err
	})
}

func (g *gateway) applyState(tx fdb.Transaction, r *v.ApplyStateRequest) (*v.ApplyStateResponse, error) {
	j, keys := int(r.GetShard()), cellstate.Keys(r)
	events := g.stepEvents(tx, j, r)
	entries, err := g.readState(tx, j, keys)
	if err != nil {
		return nil, err
	}
	current := map[string]*v.StateEntry{}
	for _, e := range entries {
		current[e.GetKey()] = e
	}
	next, err := cellstate.Update(current, r)
	if err != nil {
		return nil, err
	}
	changes, err := cellstate.DeliveryChanges(current, next)
	if err != nil {
		return nil, err
	}
	if name := r.GetSubscriber(); name != "" {
		control, err := g.readState(tx, 0, cellstate.SubscriberKeys(name))
		if err != nil {
			return nil, err
		}
		owners := func() ([]cellstate.Owner, error) {
			// An acknowledgement on another shard must not hold back a skip.
			s, err := g.subscriber(tx.Snapshot(), name)
			return s.owners(), err
		}
		if err := cellstate.CheckSubscriber(control[0], control[1], r, g.log.Restored(), owners, current, changes); err != nil {
			return nil, err
		}
	}
	for _, e := range events {
		if e.gone() {
			delete(next, e.step)
		}
	}
	for _, k := range keys {
		if err := g.writeState(tx, j, k, current[k], next[k]); err != nil {
			return nil, err
		}
	}
	if err := g.indexDelivery(tx, j, changes); err != nil {
		return nil, err
	}
	g.wakeTimers(tx, j, keys)
	return &v.ApplyStateResponse{}, nil
}
