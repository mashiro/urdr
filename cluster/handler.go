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
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Handler serves the storage RPCs and readiness probe used by urdr.Connect.
// Call c.Migrate before making the handler available to clients.
func Handler(c urdr.Cell) http.Handler {
	srv := connect.NewServer()
	urdrv1connect.RegisterCellAtomicServiceHandler(srv, c)
	urdrv1connect.RegisterCellStateServiceHandler(srv, c)
	urdrv1connect.RegisterCellInspectServiceHandler(srv, c)
	urdrv1connect.RegisterCellSubscribersServiceHandler(srv, c)
	urdrv1connect.RegisterClusterServiceHandler(srv, c)
	urdrv1connect.RegisterCellInfoServiceHandler(srv, infoService{c})
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv)
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := c.Check(r.Context()); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})
	return mux
}

type infoService struct{ cell urdr.Cell }

func (s infoService) DescribeCell(context.Context, *v.DescribeCellRequest) (*v.DescribeCellResponse, error) {
	return v.DescribeCellResponse_builder{StreamTypes: s.cell.StreamTypes(), Positions: s.cell.PositionInfo()}.Build(), nil
}

func (s infoService) ReadSubscriberProgress(ctx context.Context, req *v.ReadSubscriberProgressRequest) (*v.ReadSubscriberProgressResponse, error) {
	ps, err := s.cell.SubscriberProgress(ctx, req.GetSubscribers())
	if err != nil {
		return nil, err
	}
	out := make([]*v.SubscriberProgress, len(ps))
	for i, p := range ps {
		pr := v.Progress_builder{Name: p.Name, TotalEvents: p.TotalEvents, Behind: p.Behind, Lag: durationpb.New(p.Lag), Skipped: uint32(p.Skipped), Stopped: p.Stopped, Failing: p.Failing, Paused: p.Paused}.Build()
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
