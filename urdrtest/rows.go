package urdrtest

import (
	"bytes"
	"cmp"
	"context"
	"maps"
	"slices"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

// rowKey names the row of a stream in a stored list.
type rowKey struct {
	list string
	ref  store.StreamRef
}

// madeRow is the row of a version of the stream. It has no keys when the stream
// is not in the list.
type madeRow struct {
	*v.RowChange
	version uint64
}

// applyRows replaces what each list has of the streams.
func (c *Cluster) applyRows(r *v.CommitAtomicRequest, outdated []emission.Outdated) {
	for _, row := range r.GetRows() {
		d := r.GetDecisions()[row.GetStreamIndex()]
		c.putRow(rowKey{row.GetList(), cellatomic.Ref(d)}, madeRow{row, cellatomic.VersionAfter(d)})
	}
	for _, o := range outdated {
		c.outdated[rowKey{o.List, cellatomic.Ref(r.GetDecisions()[o.Stream])}] = true
	}
}

func (c *Cluster) putRow(k rowKey, row madeRow) {
	if c.rows[k].version < row.version {
		c.rows[k] = row
	}
}

// checkReads tells whether the rows that a command was decided on are the ones
// that there are.
func (c *Cluster) checkReads(reads []*v.RowsRead) error {
	for _, r := range reads {
		for k := range c.outdated {
			if k.list == r.GetList() {
				return cellatomic.RowsOutdated()
			}
		}
		var rows []*v.ListedRow
		for k, row := range c.rows {
			if key := cellatomic.RowKey(row.RowChange, r.GetIndex()); k.list == r.GetList() && key != nil && key.GetValue() == r.GetValue() {
				rows = append(rows, v.ListedRow_builder{StreamId: k.ref.ID, Data: row.GetData()}.Build())
			}
		}
		if !bytes.Equal(cellatomic.RowsDigest(rows), r.GetDigest()) {
			return cellatomic.RowsChanged()
		}
	}
	return nil
}

func (tx *emissionTx) StoreRows(typ string, rows []*v.StreamRow, fill bool) error {
	for _, r := range rows {
		ref := store.StreamRef{Type: typ, ID: r.GetStreamId()}
		k, now := rowKey{r.GetRow().GetList(), ref}, uint64(len(tx.c.streams[ref]))
		tx.rows = append(tx.rows, func() {
			switch {
			case now == 0 || tx.c.deleted[ref]:
				delete(tx.c.rows, k)
				delete(tx.c.outdated, k)
			case r.GetVersion() <= now:
				tx.c.putRow(k, madeRow{r.GetRow(), r.GetVersion()})
				if r.GetVersion() == now {
					delete(tx.c.outdated, k)
				} else if fill {
					tx.c.outdated[k] = true
				}
			}
		})
	}
	return nil
}

func (tx *emissionTx) Differ(typ string, rows []*v.StreamRow) (found emission.Difference, err error) {
	for _, r := range rows {
		ref := store.StreamRef{Type: typ, ID: r.GetStreamId()}
		k := rowKey{r.GetRow().GetList(), ref}
		switch now := uint64(len(tx.c.streams[ref])); {
		case now == 0 || tx.c.deleted[ref]:
		case now != r.GetVersion():
			found.Moved = append(found.Moved, ref.ID)
		case tx.c.outdated[k]:
			found.Outdated++
		case !cellatomic.SameRow(tx.c.rows[k].RowChange, r.GetRow()):
			found.Different = append(found.Different, ref.ID)
		}
	}
	return found, nil
}

func (e emissions) DropRows(ctx context.Context, list string) (bool, error) {
	return false, e.Update(ctx, func(emission.Tx) error {
		e.c.dropRows(func(k rowKey) bool { return k.list == list })
		return nil
	})
}

// ListRows returns a page of a list.
func (c *Cluster) ListRows(ctx context.Context, r *v.ListRowsRequest) (*v.ListRowsResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	limit, err := cellatomic.CheckList(r)
	if err != nil {
		return nil, err
	}
	contract, err := c.contract()
	if err != nil {
		return nil, err
	}
	typ, list, err := contract.List(r.GetList(), r.GetVersion())
	if err != nil {
		return nil, err
	}
	compare := func(a, b *v.ListedRow) int {
		n := cmp.Or(cmp.Compare(a.GetSort(), b.GetSort()), cmp.Compare(a.GetStreamId(), b.GetStreamId()))
		if r.GetDescending() {
			return -n
		}
		return n
	}
	after := v.ListedRow_builder{Sort: r.GetAfter().GetSort(), StreamId: r.GetAfter().GetStreamId()}.Build()
	var rows []*v.ListedRow
	for k, change := range c.rows {
		key := cellatomic.RowKey(change.RowChange, r.GetIndex())
		if k.list != list || key == nil || key.GetValue() != r.GetValue() {
			continue
		}
		row := v.ListedRow_builder{Sort: key.GetSort(), StreamId: k.ref.ID, Data: change.GetData()}.Build()
		if !r.HasAfter() || compare(row, after) > 0 {
			rows = append(rows, row)
		}
	}
	slices.SortFunc(rows, compare)
	page := cellatomic.RowPage{Limit: limit}
	var outdated []string
	for k := range c.outdated {
		if k.list == list {
			outdated = append(outdated, k.ref.ID)
		}
	}
	slices.Sort(outdated)
	if n := len(outdated); n > 0 {
		page.Out.SetLastOutdated(outdated[n-1])
	}
	for _, id := range outdated {
		if id <= r.GetOutdatedAfter() {
			continue
		}
		ref := store.StreamRef{Type: typ, ID: id}
		version := uint64(len(c.streams[ref]))
		if c.deleted[ref] {
			version = 0
		}
		if !page.AddOutdated(id, version) {
			break
		}
	}
	if page.Out.GetMoreOutdated() && !r.GetSettled() || r.GetOutdatedAfter() != "" {
		return &page.Out, nil
	}
	for _, row := range rows {
		if !page.Add(row.GetSort(), row.GetStreamId(), slices.Clone(row.GetData())) {
			break
		}
	}
	return &page.Out, nil
}

func (c *Cluster) dropRows(of func(rowKey) bool) {
	maps.DeleteFunc(c.rows, func(k rowKey, _ madeRow) bool { return of(k) })
	maps.DeleteFunc(c.outdated, func(k rowKey, _ bool) bool { return of(k) })
}
