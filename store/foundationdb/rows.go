package foundationdb

import (
	"bytes"
	"context"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

// A row has two kinds of keys. "row" has the data in the order of a page, and
// "row-of" tells next to the stream where that is:
//
//	row    [list, index, value, sort, stream ID, stream type] = data
//	row-of [list, index]                                      = [value, sort]
//
// The rows of one value are together, and other values are on other shards.

func (g *gateway) rowPrefix(list, index, value string) fdb.Key {
	return g.key(g.shard(store.StreamRef{Type: list, ID: index + "\x00" + value}), "row", list, index, value)
}

func (g *gateway) rowKey(list, index string, k *v.RowKey, ref store.StreamRef) fdb.Key {
	return append(g.rowPrefix(list, index, k.GetValue()), tuple.Tuple{k.GetSort(), ref.ID, ref.Type}.Pack()...)
}

func packPlace(k *v.RowKey) []byte { return tuple.Tuple{k.GetValue(), k.GetSort()}.Pack() }

func unpackPlace(b []byte) (*v.RowKey, error) {
	fields, err := tuple.Unpack(b)
	if err != nil || len(fields) != 2 {
		return nil, gap()
	}
	value, a := fields[0].(string)
	sort, b2 := fields[1].(string)
	if !a || !b2 {
		return nil, gap()
	}
	return v.RowKey_builder{Value: value, Sort: sort}.Build(), nil
}

// A marked stream has a row that is not the one of its events:
//
//	row-mark [list, stream ID] = nothing
//
// The marks of a list are together, so that a page can read them.
func (g *gateway) markPrefix(list string) fdb.Key {
	return g.key(g.shard(store.StreamRef{Type: list}), "row-mark", list)
}

func (g *gateway) markKey(list, id string) fdb.Key {
	return append(g.markPrefix(list), tuple.Tuple{id}.Pack()...)
}

// rowsWrite is what the lists have after one command, with the reads of what
// they had.
type rowsWrite struct {
	rows []rowWrite
	// marks has the rows that the command does not make.
	marks []fdb.Key
}

// readRows reads only keys of the command's streams, whose heads the command has
// read as well, so that it conflicts with nothing else.
func (g *gateway) readRows(tx fdb.Transaction, contract *emission.Definition, rows []*v.RowChange, ds ...*v.CommitDecisionRequest) rowsWrite {
	var w rowsWrite
	stored, outdated := contract.Rows(ds, rows)
	for _, row := range stored {
		w.rows = append(w.rows, g.readRow(tx, streamRef(ds[row.GetStreamIndex()]), row))
	}
	for _, o := range outdated {
		w.marks = append(w.marks, g.markKey(o.List, ds[o.Stream].GetStreamId()))
	}
	return w
}

func (g *gateway) writeRows(tx fdb.Transaction, w rowsWrite) error {
	for _, row := range w.rows {
		if err := g.writeRow(tx, row); err != nil {
			return err
		}
	}
	for _, key := range w.marks {
		tx.Set(key, nil)
	}
	return nil
}

// rowWrite is the new row of a stream, with the reads of where the old one is.
type rowWrite struct {
	ref    store.StreamRef
	row    *v.RowChange
	of     []fdb.Key
	former []fdb.FutureByteSlice
}

func (g *gateway) readRow(tx fdb.Transaction, ref store.StreamRef, row *v.RowChange) rowWrite {
	w := rowWrite{ref: ref, row: row}
	for _, index := range row.GetIndexes() {
		of := g.streamKey("row-of", ref, row.GetList(), index)
		w.of, w.former = append(w.of, of), append(w.former, tx.Get(of))
	}
	return w
}

func (g *gateway) writeRow(tx fdb.Transaction, w rowWrite) error {
	for i, index := range w.row.GetIndexes() {
		key := cellatomic.RowKey(w.row, index)
		var place []byte
		if key != nil {
			place = packPlace(key)
			tx.Set(g.rowKey(w.row.GetList(), index, key, w.ref), w.row.GetData())
		}
		former := w.former[i].MustGet()
		if bytes.Equal(former, place) {
			continue
		}
		if former != nil {
			k, err := unpackPlace(former)
			if err != nil {
				return err
			}
			tx.Clear(g.rowKey(w.row.GetList(), index, k, w.ref))
		}
		if key != nil {
			tx.Set(w.of[i], place)
		} else {
			tx.Clear(w.of[i])
		}
	}
	return nil
}

// StoreRows conflicts with every command on the streams and with their deletion.
// It starts all reads together, so that this time is short.
func (t *emissionTx) StoreRows(typ string, rows []*v.StreamRow, mark bool) error {
	heads, writes := make([]fdb.FutureByteSlice, len(rows)), make([]rowWrite, len(rows))
	for i, r := range rows {
		ref := store.StreamRef{Type: typ, ID: r.GetStreamId()}
		heads[i], writes[i] = t.tx.Get(t.g.streamKey("head", ref)), t.g.readRow(t.tx, ref, r.GetRow())
	}
	for i, r := range rows {
		raw, w := heads[i].MustGet(), writes[i]
		now, err := t.g.headNumber(raw)
		if err != nil {
			return err
		}
		key := t.g.markKey(w.row.GetList(), w.ref.ID)
		switch {
		case gone(raw) || now == 0:
			w.row = v.RowChange_builder{List: w.row.GetList(), Indexes: w.row.GetIndexes()}.Build()
		case now != r.GetVersion():
			if mark {
				t.tx.Set(key, nil)
			}
			continue
		}
		t.tx.Clear(key)
		if err := t.g.writeRow(t.tx, w); err != nil {
			return err
		}
	}
	return nil
}

func (e emissionStore) DropRows(ctx context.Context, list string) (bool, error) {
	more := false
	for j := range e.g.shards {
		page, err := run(ctx, e.g.db.Transact, func(tx fdb.Transaction) (*bool, error) {
			if err := e.g.checkRunning(tx, j)(); err != nil {
				return nil, err
			}
			more, err := e.g.dropRows(tx, j, list)
			return &more, err
		})
		if err != nil {
			return false, err
		}
		more = more || *page
	}
	_, err := run(ctx, e.g.db.Transact, func(tx fdb.Transaction) (*struct{}, error) {
		if err := e.g.checkRunning(tx, 0)(); err != nil {
			return nil, err
		}
		tx.ClearRange(tupleChildren(e.g.markPrefix(list)))
		return new(struct{}), nil
	})
	return more, err
}

// clearRows removes a deleted stream from every list.
func (g *gateway) clearRows(tx fdb.Transaction, ref store.StreamRef, rows []fdb.KeyValue) error {
	prefix := g.streamKey("row-of", ref)
	for _, row := range rows {
		fields, err := tuple.Unpack(row.Key[len(prefix):])
		if err != nil || len(fields) != 2 {
			return gap()
		}
		list, ok := fields[0].(string)
		index, valid := fields[1].(string)
		if !ok || !valid {
			return gap()
		}
		k, err := unpackPlace(row.Value)
		if err != nil {
			return err
		}
		tx.Clear(g.rowKey(list, index, k, ref))
		tx.Clear(row.Key)
	}
	return nil
}

// dropPage limits the rows that one transaction removes. It reads them, and they
// can be large.
const dropPage = 64

// dropRows removes a page of a list on a shard.
func (g *gateway) dropRows(tx fdb.Transaction, j int, list string) (more bool, err error) {
	prefix := g.key(j, "row", list)
	rows := tx.GetRange(tupleChildren(prefix), fdb.RangeOptions{Limit: dropPage}).GetSliceOrPanic()
	for _, row := range rows {
		fields, err := tuple.Unpack(row.Key[len(prefix):])
		if err != nil || len(fields) != 5 {
			return false, gap()
		}
		index, a := fields[0].(string)
		id, b := fields[3].(string)
		typ, c := fields[4].(string)
		if !a || !b || !c {
			return false, gap()
		}
		tx.Clear(row.Key)
		tx.Clear(g.streamKey("row-of", store.StreamRef{Type: typ, ID: id}, list, index))
	}
	return len(rows) == dropPage, nil
}

// ListRows reads a page at one version of the database.
func (g *gateway) ListRows(ctx context.Context, r *v.ListRowsRequest) (*v.ListRowsResponse, error) {
	limit, err := cellatomic.CheckList(r)
	if err != nil {
		return nil, err
	}
	index, value := r.GetIndex(), r.GetValue()
	return read(ctx, g, func(tx fdb.ReadTransaction) (*v.ListRowsResponse, error) {
		// Every shard has the same version. Any of them will do.
		c, err := readControl(tx.Get(g.controlKey(g.shard(store.StreamRef{Type: r.GetList(), ID: value}))).MustGet())
		if err != nil {
			return nil, err
		}
		contract, err := g.contract(tx, c)
		if err != nil {
			return nil, err
		}
		typ, list, err := contract.List(r.GetList(), r.GetVersion())
		if err != nil {
			return nil, err
		}
		page := cellatomic.RowPage{Limit: limit}
		if err := g.outdated(tx, &page, typ, list); err != nil || page.Out.GetMoreOutdated() {
			return &page.Out, err
		}
		prefix := g.rowPrefix(list, index, value)
		rng := tupleChildren(prefix)
		if r.HasAfter() {
			place := append(prefix[:len(prefix):len(prefix)], tuple.Tuple{r.GetAfter().GetSort(), r.GetAfter().GetStreamId()}.Pack()...)
			if r.GetDescending() {
				rng.End = place
			} else {
				// After every stream type of this ID.
				rng.Begin = append(place, 0xff)
			}
		}
		// The iterator stops asking for rows once the page is full.
		rows := tx.GetRange(rng, fdb.RangeOptions{Limit: limit + 1, Reverse: r.GetDescending()}).Iterator()
		for rows.Advance() {
			row := rows.MustGet()
			fields, err := tuple.Unpack(row.Key[len(prefix):])
			if err != nil || len(fields) != 3 {
				return nil, gap()
			}
			sort, a := fields[0].(string)
			id, b := fields[1].(string)
			if !a || !b {
				return nil, gap()
			}
			if !page.Add(sort, id, row.Value) {
				break
			}
		}
		return &page.Out, nil
	})
}

// outdated reads the marked streams of a list with their versions.
func (g *gateway) outdated(tx fdb.ReadTransaction, page *cellatomic.RowPage, typ, list string) error {
	prefix := g.markPrefix(list)
	marks := tx.GetRange(tupleChildren(prefix), fdb.RangeOptions{Limit: cellatomic.MaxOutdated + 1, Mode: fdb.StreamingModeWantAll}).GetSliceOrPanic()
	ids, heads := make([]string, len(marks)), make([]fdb.FutureByteSlice, len(marks))
	for i, m := range marks {
		fields, err := tuple.Unpack(m.Key[len(prefix):])
		if err != nil || len(fields) != 1 {
			return gap()
		}
		ids[i], _ = fields[0].(string)
		heads[i] = tx.Get(g.streamKey("head", store.StreamRef{Type: typ, ID: ids[i]}))
	}
	for i, id := range ids {
		raw := heads[i].MustGet()
		n, err := g.headNumber(raw)
		if err != nil {
			return err
		}
		if gone(raw) {
			n = 0
		}
		if !page.AddOutdated(id, n) {
			break
		}
	}
	return nil
}
