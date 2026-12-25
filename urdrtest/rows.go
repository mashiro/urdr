package urdrtest

import (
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

// applyRows replaces what each list has of the streams.
func (c *Cluster) applyRows(r *v.CommitAtomicRequest, outdated []emission.Outdated) {
	for _, row := range r.GetRows() {
		c.putRow(rowKey{row.GetList(), cellatomic.Ref(r.GetDecisions()[row.GetStreamIndex()])}, row)
	}
	for _, o := range outdated {
		c.outdated[rowKey{o.List, cellatomic.Ref(r.GetDecisions()[o.Stream])}] = true
	}
}

func (c *Cluster) putRow(k rowKey, row *v.RowChange) {
	delete(c.outdated, k)
	if len(row.GetKeys()) == 0 {
		delete(c.rows, k)
	} else {
		c.rows[k] = row
	}
}

func (tx *emissionTx) StoreRows(typ string, rows []*v.StreamRow, mark bool) error {
	for _, r := range rows {
		ref := store.StreamRef{Type: typ, ID: r.GetStreamId()}
		k, now := rowKey{r.GetRow().GetList(), ref}, uint64(len(tx.c.streams[ref]))
		switch {
		case now == 0 || tx.c.deleted[ref]:
			tx.rows = append(tx.rows, func() { tx.c.putRow(k, new(v.RowChange)) })
		case now == r.GetVersion():
			tx.rows = append(tx.rows, func() { tx.c.putRow(k, r.GetRow()) })
		case mark:
			tx.rows = append(tx.rows, func() { tx.c.outdated[k] = true })
		}
	}
	return nil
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
		key := cellatomic.RowKey(change, r.GetIndex())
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
	for _, id := range outdated {
		ref := store.StreamRef{Type: typ, ID: id}
		version := uint64(len(c.streams[ref]))
		if c.deleted[ref] {
			version = 0
		}
		if !page.AddOutdated(id, version) {
			return &page.Out, nil
		}
	}
	for _, row := range rows {
		if !page.Add(row.GetSort(), row.GetStreamId(), slices.Clone(row.GetData())) {
			break
		}
	}
	return &page.Out, nil
}

func (c *Cluster) dropRows(of func(rowKey) bool) {
	maps.DeleteFunc(c.rows, func(k rowKey, _ *v.RowChange) bool { return of(k) })
	maps.DeleteFunc(c.outdated, func(k rowKey, _ bool) bool { return of(k) })
}
