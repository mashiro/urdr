package foundationdb

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"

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
// For the whole list, which has the empty index, row-of ends with the version of
// the stream that the row was made from. A stream that is not in the list has
// only that there, and an empty row in the index absent.
//
// The rows of one value are together, and other values are on other shards.

func (g *gateway) rowPrefix(list, index, value string) fdb.Key {
	return g.key(g.shard(store.StreamRef{Type: list, ID: index + "\x00" + value}), "row", list, index, value)
}

func (g *gateway) rowKey(list, index string, k *v.RowKey, ref store.StreamRef) fdb.Key {
	return append(g.rowPrefix(list, index, k.GetValue()), tuple.Tuple{k.GetSort(), ref.ID, ref.Type}.Pack()...)
}

// absent is an index that no list can have.
const absent = "\x00"

// place is what row-of has. key is nil for a stream that is not in the list.
type place struct {
	key     *v.RowKey
	version uint64
}

func (p place) pack(index string) []byte {
	var t tuple.Tuple
	if p.key != nil {
		t = tuple.Tuple{p.key.GetValue(), p.key.GetSort()}
	}
	if index == "" {
		t = append(t, p.version)
	}
	return t.Pack()
}

func unpackPlace(index string, b []byte) (p place, err error) {
	fields, err := tuple.Unpack(b)
	if err != nil {
		return p, gap()
	}
	if index == "" {
		if len(fields) == 0 {
			return p, gap()
		}
		switch n := fields[len(fields)-1].(type) {
		case int64:
			p.version = uint64(n)
		case uint64:
			p.version = n
		default:
			return p, gap()
		}
		if fields = fields[:len(fields)-1]; len(fields) == 0 {
			return p, nil
		}
	}
	if len(fields) != 2 {
		return p, gap()
	}
	value, a := fields[0].(string)
	sort, b2 := fields[1].(string)
	if !a || !b2 {
		return p, gap()
	}
	p.key = v.RowKey_builder{Value: value, Sort: sort}.Build()
	return p, nil
}

// placeKey is where the row is, or that there is none.
func (g *gateway) placeKey(list, index string, p place, ref store.StreamRef) fdb.Key {
	if p.key == nil {
		return g.rowKey(list, absent, new(v.RowKey), ref)
	}
	return g.rowKey(list, index, p.key, ref)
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
		w.rows = append(w.rows, g.readRow(tx, streamRef(ds[row.GetStreamIndex()]), cellatomic.VersionAfter(ds[row.GetStreamIndex()]), row))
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
	ref     store.StreamRef
	version uint64
	row     *v.RowChange
	// gone takes the stream out for good.
	gone   bool
	of     []fdb.Key
	former []fdb.FutureByteSlice
}

func (g *gateway) readRow(tx fdb.ReadTransaction, ref store.StreamRef, version uint64, row *v.RowChange) rowWrite {
	w := rowWrite{ref: ref, version: version, row: row}
	for _, index := range row.GetIndexes() {
		of := g.streamKey("row-of", ref, row.GetList(), index)
		w.of, w.former = append(w.of, of), append(w.former, tx.Get(of))
	}
	return w
}

// newer tells whether the row replaces the stored one, which can be from the same
// version or a later one. The empty index is the first one and has that.
func (w rowWrite) newer() (bool, error) {
	raw := w.former[0].MustGet()
	if raw == nil || w.gone {
		return true, nil
	}
	p, err := unpackPlace("", raw)
	return p.version < w.version, err
}

func (g *gateway) writeRow(tx fdb.Transaction, w rowWrite) error {
	list := w.row.GetList()
	for i, index := range w.row.GetIndexes() {
		var former fdb.Key
		raw := w.former[i].MustGet()
		if raw != nil {
			p, err := unpackPlace(index, raw)
			if err != nil {
				return err
			}
			former = g.placeKey(list, index, p, w.ref)
		}
		now := place{cellatomic.RowKey(w.row, index), w.version}
		if w.gone || now.key == nil && index != "" {
			if former != nil {
				tx.Clear(former)
				tx.Clear(w.of[i])
			}
			continue
		}
		key := g.placeKey(list, index, now, w.ref)
		if former != nil && !bytes.Equal(former, key) {
			tx.Clear(former)
		}
		tx.Set(key, w.row.GetData())
		if packed := now.pack(index); !bytes.Equal(raw, packed) {
			tx.Set(w.of[i], packed)
		}
	}
	return nil
}

// checkReads tells whether the rows that a command was decided on are the ones
// that there are. It conflicts with every change under the same values, and with
// a command that leaves a row of the list outdated.
func (g *gateway) checkReads(tx fdb.Transaction, contract *emission.Definition, r *v.CommitAtomicRequest) error {
	if len(r.GetReads()) == 0 {
		return nil
	}
	reads, err := contract.Reads(r)
	if err != nil {
		return err
	}
	all := fdb.RangeOptions{Limit: cellatomic.MaxRowPage + 1, Mode: fdb.StreamingModeWantAll}
	marks, rows := make([]fdb.RangeResult, len(reads)), make([]fdb.RangeResult, len(reads))
	prefixes := make([]fdb.Key, len(reads))
	for i, read := range reads {
		prefixes[i] = g.rowPrefix(read.GetList(), read.GetIndex(), read.GetValue())
		marks[i] = tx.GetRange(tupleChildren(g.markPrefix(read.GetList())), fdb.RangeOptions{Limit: 1, Mode: fdb.StreamingModeWantAll})
		rows[i] = tx.GetRange(tupleChildren(prefixes[i]), all)
	}
	for i, read := range reads {
		if len(marks[i].GetSliceOrPanic()) > 0 {
			return cellatomic.RowsOutdated()
		}
		var listed []*v.ListedRow
		for _, row := range rows[i].GetSliceOrPanic() {
			_, id, err := unpackRow(prefixes[i], row.Key)
			if err != nil {
				return err
			}
			listed = append(listed, v.ListedRow_builder{StreamId: id, Data: row.Value}.Build())
		}
		if !bytes.Equal(cellatomic.RowsDigest(listed), read.GetDigest()) {
			return cellatomic.RowsChanged()
		}
	}
	return nil
}

// unpackRow returns the sort value and the stream ID of a row under a value.
func unpackRow(prefix, key fdb.Key) (sort, id string, err error) {
	fields, err := tuple.Unpack(key[len(prefix):])
	if err != nil || len(fields) != 3 {
		return "", "", gap()
	}
	sort, a := fields[0].(string)
	id, b := fields[1].(string)
	if !a || !b {
		return "", "", gap()
	}
	return sort, id, nil
}

// StoreRows starts all reads together. A row that is the one of the stream's
// latest event is no longer outdated, which conflicts with every command on the
// stream. Another attempt finds that the row is not the latest one any more, so
// a stream with commands all the time does not hold up the others. When they
// come on ever more streams, a late attempt leaves the rows outdated. It then
// conflicts only with a deletion, and with whoever stores a newer row.
func (t *emissionTx) StoreRows(typ string, rows []*v.StreamRow, fill bool) error {
	from := t.tx.Snapshot()
	heads, writes := make([]fdb.FutureByteSlice, len(rows)), make([]rowWrite, len(rows))
	for i, r := range rows {
		ref := store.StreamRef{Type: typ, ID: r.GetStreamId()}
		heads[i], writes[i] = from.Get(t.g.streamKey("head", ref)), t.g.readRow(from, ref, r.GetVersion(), r.GetRow())
	}
	for i := range rows {
		raw, w := heads[i].MustGet(), writes[i]
		now, err := t.g.headNumber(raw)
		if err != nil {
			return err
		}
		w.gone = gone(raw) || now == 0
		if !w.gone && (w.version == 0 || w.version > now) {
			continue
		}
		newer, err := w.newer()
		if err != nil {
			return err
		}
		// A deletion clears the row and the mark for good.
		relied := []fdb.Key{t.g.markChanged(w.ref)}
		if newer {
			// Whoever stores the row writes the first key.
			relied = append(relied, w.of[0])
		}
		mark := t.g.markKey(w.row.GetList(), w.ref.ID)
		if w.gone || w.version == now && !t.late {
			relied = append(relied, t.g.streamKey("head", w.ref))
			t.tx.Clear(mark)
		} else if fill {
			t.tx.Set(mark, nil)
		}
		for _, key := range relied {
			if err := t.tx.AddReadConflictKey(key); err != nil {
				return err
			}
		}
		if newer {
			if err := t.g.writeRow(t.tx, w); err != nil {
				return err
			}
		}
	}
	return nil
}

// Differ reads at the version of the transaction, and conflicts with nothing.
func (t *emissionTx) Differ(typ string, rows []*v.StreamRow) (found emission.Difference, err error) {
	tx := t.tx.Snapshot()
	heads, marks := make([]fdb.FutureByteSlice, len(rows)), make([]fdb.FutureByteSlice, len(rows))
	places, data := make([][]fdb.FutureByteSlice, len(rows)), make([]fdb.FutureByteSlice, len(rows))
	refs := make([]store.StreamRef, len(rows))
	for i, r := range rows {
		refs[i] = store.StreamRef{Type: typ, ID: r.GetStreamId()}
		heads[i], marks[i] = tx.Get(t.g.streamKey("head", refs[i])), tx.Get(t.g.markKey(r.GetRow().GetList(), refs[i].ID))
		for _, index := range r.GetRow().GetIndexes() {
			places[i] = append(places[i], tx.Get(t.g.streamKey("row-of", refs[i], r.GetRow().GetList(), index)))
		}
	}
	stored := make([]*v.RowChange, len(rows))
	for i, r := range rows {
		raw := heads[i].MustGet()
		now, err := t.g.headNumber(raw)
		if err != nil {
			return found, err
		}
		switch {
		case now == 0 || gone(raw):
			continue
		case now != r.GetVersion():
			found.Moved = append(found.Moved, r.GetStreamId())
			continue
		case marks[i].MustGet() != nil:
			found.Outdated++
			continue
		}
		stored[i] = new(v.RowChange)
		for j, index := range r.GetRow().GetIndexes() {
			raw := places[i][j].MustGet()
			if raw == nil {
				continue
			}
			p, err := unpackPlace(index, raw)
			if err != nil {
				return found, err
			}
			if p.key == nil {
				continue
			}
			p.key.SetIndex(index)
			stored[i].SetKeys(append(stored[i].GetKeys(), p.key))
			if index == "" {
				data[i] = tx.Get(t.g.placeKey(r.GetRow().GetList(), index, p, refs[i]))
			}
		}
	}
	for i, r := range rows {
		if stored[i] == nil {
			continue
		}
		if data[i] != nil {
			stored[i].SetData(data[i].MustGet())
		}
		if !cellatomic.SameRow(stored[i], r.GetRow()) {
			found.Different = append(found.Different, r.GetStreamId())
		}
	}
	return found, nil
}

func (e emissionStore) DropRows(ctx context.Context, list string) (bool, error) {
	// The rows are read to find the keys of their streams, so that a page takes
	// a while. The shards do not depend on each other.
	const atOnce = 16
	var more atomic.Bool
	var wg sync.WaitGroup
	errs, free := make([]error, e.g.shards), make(chan struct{}, atOnce)
	for j := range e.g.shards {
		free <- struct{}{}
		wg.Go(func() {
			defer func() { <-free }()
			page, err := run(ctx, e.g.db.Transact, func(tx fdb.Transaction) (*bool, error) {
				if err := e.g.checkRunning(tx, j)(); err != nil {
					return nil, err
				}
				more, err := e.g.dropRows(tx, j, list)
				return &more, err
			})
			if errs[j] = err; err == nil && *page {
				more.Store(true)
			}
		})
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return false, err
		}
	}
	_, err := run(ctx, e.g.db.Transact, func(tx fdb.Transaction) (*struct{}, error) {
		if err := e.g.checkRunning(tx, 0)(); err != nil {
			return nil, err
		}
		tx.ClearRange(tupleChildren(e.g.markPrefix(list)))
		return new(struct{}), nil
	})
	return more.Load(), err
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
		p, err := unpackPlace(index, row.Value)
		if err != nil {
			return err
		}
		tx.Clear(g.placeKey(list, index, p, ref))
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
		if index == absent {
			index = ""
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
		if err := g.outdated(tx, &page, typ, list, r.GetOutdatedAfter()); err != nil ||
			page.Out.GetMoreOutdated() && !r.GetSettled() || r.GetOutdatedAfter() != "" {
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
			sort, id, err := unpackRow(prefix, row.Key)
			if err != nil {
				return nil, err
			}
			if !page.Add(sort, id, row.Value) {
				break
			}
		}
		return &page.Out, nil
	})
}

// outdated reads the marked streams of a list with their versions.
func (g *gateway) outdated(tx fdb.ReadTransaction, page *cellatomic.RowPage, typ, list, after string) error {
	prefix := g.markPrefix(list)
	rng := tupleChildren(prefix)
	last := tx.GetRange(rng, fdb.RangeOptions{Limit: 1, Reverse: true})
	if after != "" {
		rng.Begin = append(g.markKey(list, after), 0)
	}
	marks := tx.GetRange(rng, fdb.RangeOptions{Limit: cellatomic.MaxOutdated + 1, Mode: fdb.StreamingModeWantAll}).GetSliceOrPanic()
	id := func(m fdb.KeyValue) (string, error) {
		fields, err := tuple.Unpack(m.Key[len(prefix):])
		if err != nil || len(fields) != 1 {
			return "", gap()
		}
		id, ok := fields[0].(string)
		if !ok {
			return "", gap()
		}
		return id, nil
	}
	for _, m := range last.GetSliceOrPanic() {
		highest, err := id(m)
		if err != nil {
			return err
		}
		page.Out.SetLastOutdated(highest)
	}
	ids, heads := make([]string, len(marks)), make([]fdb.FutureByteSlice, len(marks))
	for i, m := range marks {
		var err error
		if ids[i], err = id(m); err != nil {
			return err
		}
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
