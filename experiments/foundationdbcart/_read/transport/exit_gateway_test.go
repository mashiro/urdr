package main

import (
	"context"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

type exitGateway struct {
	urdrv1connect.ClusterServiceHandler
	token string
	exit  func(int)
}

func (g exitGateway) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	out, err := g.ClusterServiceHandler.CommitDecision(ctx, r)
	// Connect cannot encode a response until this handler returns.
	if err == nil && r.GetCommandId() == "app/1" && !out.GetReplayed() && out.GetVersion() == 1 && out.GetToken() == g.token && len(out.GetRejection()) == 0 {
		g.exit(42)
	}
	return out, err
}
