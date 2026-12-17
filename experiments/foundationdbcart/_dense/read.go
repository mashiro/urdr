//go:build readcontract

package main

import (
	"context"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// firstPage runs inside one read transaction. The issue functions return
// waits bound to that attempt. Neither future escapes the callback.
func firstPage(ctx context.Context,
	outcome func() func() (*v.CommitDecisionResponse, error),
	head func() func() (uint64, error),
	history func(uint64) (*v.ReadHistoryResponse, error),
) (*urdr.DenseRead, error) {
	prior, current := outcome(), head()
	out, err := prior()
	if err != nil || out != nil {
		return &urdr.DenseRead{Outcome: out}, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	n, err := current()
	if err != nil {
		return &urdr.DenseRead{PageErr: err}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if n == 0 {
		return &urdr.DenseRead{Page: new(v.ReadHistoryResponse)}, nil
	}
	page, err := history(n)
	return &urdr.DenseRead{Page: page, PageErr: err}, nil
}
