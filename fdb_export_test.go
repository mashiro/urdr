//go:build fdb

package urdr

import (
	"context"

	"google.golang.org/protobuf/proto"
)

// ProposeCell permits speculative execution of the pure cart binding.
func ProposeCell[S any, C proto.Message](ctx context.Context, c *Command[S, C]) context.Context {
	return context.WithValue(ctx, proposalCommand{}, c)
}
