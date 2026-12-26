// Package cluster exposes a storage client over Connect.
package cluster

import (
	"context"
	"errors"
	"net/http"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/cellepoch"
	"github.com/mashiro/urdr/internal/cellstate"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Handler serves the storage RPCs and readiness probe used by urdr.Connect.
// Call c.Migrate before making the handler available to clients.
func Handler(c urdr.Cell) http.Handler {
	source := cellepoch.SourceKey(c.PositionInfo().GetSource())
	srv := connect.NewServer(cellepoch.Check(c, source))
	urdrv1connect.RegisterCellAtomicServiceHandler(srv, atomicService{c})
	urdrv1connect.RegisterCellEmissionServiceHandler(srv, c)
	urdrv1connect.RegisterCellStateServiceHandler(srv, c)
	urdrv1connect.RegisterCellInspectServiceHandler(srv, c)
	urdrv1connect.RegisterCellSubscribersServiceHandler(srv, c)
	urdrv1connect.RegisterClusterServiceHandler(srv, storageService{c})
	urdrv1connect.RegisterCellInfoServiceHandler(srv, infoService{c})
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv)
	mux.HandleFunc("GET /readyz", cellepoch.Ready(c, source))
	return mux
}

type storageService struct{ urdr.Cell }

// Ack restores the grant ID sent separately for prefix acknowledgements.
func (s storageService) Ack(ctx context.Context, req *v.AckRequest) (*v.AckResponse, error) {
	if id := req.GetPrefixGrantId(); id != "" {
		if req.GetGrantId() != "" || req.GetThroughPosition() == "" && len(req.GetPark()) == 0 && !req.HasBlocked() {
			return nil, connect.NewError(connect.CodeInvalidArgument, "invalid partial acknowledgement")
		}
		req = proto.CloneOf(req)
		req.SetGrantId(id)
		req.SetPrefixGrantId("")
	}
	return s.Cell.Ack(ctx, req)
}

// CommitDecision restores the command ID sent separately for a prepared
// request or an effect.
func (s storageService) CommitDecision(ctx context.Context, req *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	req, err := receivedGuarded(req)
	if err != nil {
		return nil, err
	}
	return s.Cell.CommitDecision(ctx, req)
}

type atomicService struct{ urdr.CellAtomic }

// CommitAtomic is as storageService.CommitDecision.
func (s atomicService) CommitAtomic(ctx context.Context, req *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	for i, d := range req.GetDecisions() {
		restored, err := receivedGuarded(d)
		if err != nil {
			return nil, err
		}
		if restored != d {
			req = proto.CloneOf(req)
			req.GetDecisions()[i] = restored
		}
	}
	return s.CellAtomic.CommitAtomic(ctx, req)
}

func receivedGuarded(req *v.CommitDecisionRequest) (*v.CommitDecisionRequest, error) {
	id := req.GetGuardedCommandId()
	if id == "" {
		return req, nil
	}
	if req.GetCommandId() != "" || !req.GetPrepared() && !req.HasEffect() {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid guarded decision")
	}
	req = proto.CloneOf(req)
	req.SetCommandId(id)
	req.SetGuardedCommandId("")
	return req, nil
}

type infoService struct{ cell urdr.Cell }

func (s infoService) DescribeCell(context.Context, *v.DescribeCellRequest) (*v.DescribeCellResponse, error) {
	return v.DescribeCellResponse_builder{Positions: s.cell.PositionInfo(), SupportsAckPrefix: true, SupportsParkedStreams: true}.Build(), nil
}

func (s infoService) ReadSubscriberProgress(ctx context.Context, req *v.ReadSubscriberProgressRequest) (*v.ReadSubscriberProgressResponse, error) {
	ps, err := s.cell.SubscriberProgress(ctx, req.GetSubscribers())
	if err != nil {
		return nil, err
	}
	out := make([]*v.SubscriberProgress, len(ps))
	for i, p := range ps {
		pr := v.Progress_builder{Name: p.Name, TotalEvents: p.TotalEvents, Behind: p.Behind, Lag: durationpb.New(p.Lag), Parked: uint32(p.Parked), Stopped: p.Stopped, Failing: p.Failing, Paused: p.Paused, HandlerVersion: p.HandlerVersion}.Build()
		cellstate.Standing(p.Outstanding).Describe(pr)
		if !p.Since.IsZero() {
			pr.SetSince(timestamppb.New(p.Since))
		}
		if !p.UpdatedAt.IsZero() {
			pr.SetUpdatedAt(timestamppb.New(p.UpdatedAt))
		}
		item := v.SubscriberProgress_builder{Source: p.Source, Progress: pr}.Build()
		if p.Err != nil {
			item.SetErrorCode(uint32(connect.CodeOf(p.Err)))
			var ce *connect.Error
			if errors.As(p.Err, &ce) {
				pr.SetError(ce.Message())
			} else {
				pr.SetError(p.Err.Error())
			}
		}
		out[i] = item
	}
	return v.ReadSubscriberProgressResponse_builder{Subscribers: out}.Build(), nil
}
