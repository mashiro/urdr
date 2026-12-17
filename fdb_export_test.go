//go:build fdb

package urdr

import (
	"context"

	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"google.golang.org/protobuf/proto"
)

// ConnectCell exposes the in-process transport only to native integration tests.
func ConnectCell(rpc urdrv1connect.ClusterServiceClient) *App {
	return newApp(nil, nil, func(a *App) { a.remote = &remoteClient{ClusterServiceClient: rpc} })
}

// ProposeCell permits speculative execution of the pure cart binding.
func ProposeCell[S any, C proto.Message](ctx context.Context, c *Command[S, C]) context.Context {
	return context.WithValue(ctx, proposalCommand{}, c)
}
