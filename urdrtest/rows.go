package urdrtest

import (
	"cmp"
	"context"
	"maps"
	"slices"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

// rowKey names the row of a stream in a stored list.
type rowKey struct {
	list string
	ref  store.StreamRef
}

// applyRows replaces what each list has of the streams.
func (c *Cluster) applyRows(r *v.CommitAtomicRequest) {
	for _, row := range r.GetRows() {
		k := rowKey{row.GetList(), cellatomic.Ref(r.GetDecisions()[row.GetStreamIndex()])}
		if len(row.GetKeys()) == 0 {
			delete(c.rows, k)
		} else {
			c.rows[k] = row
		}
	}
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
	list, err := contract.StoredList(r.GetList(), r.GetVersion())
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
	for _, row := range rows {
		if !page.Add(row.GetSort(), row.GetStreamId(), slices.Clone(row.GetData())) {
			break
		}
	}
	return &page.Out, nil
}

func (c *Cluster) dropRows(of func(rowKey) bool) {
	maps.DeleteFunc(c.rows, func(k rowKey, _ *v.RowChange) bool { return of(k) })
}
