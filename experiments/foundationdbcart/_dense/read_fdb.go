//go:build readcontract

package main

import (
	"context"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// readBoth is a private in-process adapter. Keep FDB errors inside run
// for transaction retry. Only decoded page errors belong to the prefix.
func (g *gateway) readBoth(ctx context.Context, r *v.LookupDecisionRequest) (*urdr.DenseRead, error) {
	id := r.GetStreamId()
	if !valid(id) || !valid(r.GetCommandId()) || !valid(r.GetCommand()) || len(r.GetPayload()) > maxValue {
		return nil, invalid()
	}
	route := g.route(id)
	return run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*urdr.DenseRead, error) {
		if err := g.checkOwner(tx, route); err != nil {
			return nil, err
		}
		return firstPage(ctx, func() func() (*v.CommitDecisionResponse, error) {
			prior := tx.Get(g.key("outcome", id, r.GetCommandId()))
			return func() (*v.CommitDecisionResponse, error) {
				return saved(prior.MustGet(), r.GetCommand(), r.GetPayload())
			}
		}, func() func() (uint64, error) {
			head := tx.Get(g.key("head", id))
			return func() (uint64, error) { return number(head.MustGet()) }
		}, func(n uint64) (*v.ReadHistoryResponse, error) {
			return g.denseRange(tx, id, 0, n)
		})
	})
}
