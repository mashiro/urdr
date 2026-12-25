package foundationdb

import (
	"bytes"
	"context"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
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

// stageRows replaces what the lists have of the command's streams. It reads only
// keys of these streams, whose heads the command has read as well, so that it
// conflicts with nothing else.
func (g *gateway) stageRows(tx fdb.Transaction, r *v.CommitAtomicRequest) error {
	type entry struct {
		of     fdb.Key
		former fdb.FutureByteSlice
	}
	read := make([][]entry, len(r.GetRows()))
	for i, row := range r.GetRows() {
		ref := streamRef(r.GetDecisions()[row.GetStreamIndex()])
		for _, index := range row.GetIndexes() {
			of := g.streamKey("row-of", ref, row.GetList(), index)
			read[i] = append(read[i], entry{of, tx.Get(of)})
		}
	}
	for i, row := range r.GetRows() {
		ref := streamRef(r.GetDecisions()[row.GetStreamIndex()])
		for j, index := range row.GetIndexes() {
			e := read[i][j]
			key := cellatomic.RowKey(row, index)
			var place []byte
			if key != nil {
				place = packPlace(key)
				tx.Set(g.rowKey(row.GetList(), index, key, ref), row.GetData())
			}
			former := e.former.MustGet()
			if bytes.Equal(former, place) {
				continue
			}
			if former != nil {
				k, err := unpackPlace(former)
				if err != nil {
					return err
				}
				tx.Clear(g.rowKey(row.GetList(), index, k, ref))
			}
			if key != nil {
				tx.Set(e.of, place)
			} else {
				tx.Clear(e.of)
			}
		}
	}
	return nil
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

// dropRows removes a page of a list on a shard.
func (g *gateway) dropRows(tx fdb.Transaction, j int, list string) (more bool, err error) {
	prefix := g.key(j, "row", list)
	rows := tx.GetRange(tupleChildren(prefix), fdb.RangeOptions{Limit: widePageSize}).GetSliceOrPanic()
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
	return len(rows) == widePageSize, nil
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
		list, err := contract.StoredList(r.GetList(), r.GetVersion())
		if err != nil {
			return nil, err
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
		page := cellatomic.RowPage{Limit: limit}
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
