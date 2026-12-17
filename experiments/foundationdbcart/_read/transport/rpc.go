package main

import (
	"context"
	"errors"
	"net/http"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/experiments/foundationdbcart/_read/rpc"
	"github.com/mashiro/urdr/experiments/foundationdbcart/_read/rpc/rpcconnect"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

type reader func(context.Context, *v.LookupDecisionRequest) (*urdr.DenseRead, error)

// ReadBoth runs only at the Gateway. The callback owns its read transaction.
func (read reader) ReadBoth(ctx context.Context, req *v.LookupDecisionRequest) (*rpc.ReadBothResponse, error) {
	if !valid(req.GetStreamId()) || !valid(req.GetCommandId()) || !valid(req.GetCommand()) || len(req.GetPayload()) > maxValue {
		return nil, invalid()
	}
	r, err := read(ctx, req)
	if err != nil {
		return nil, err
	}
	out := new(rpc.ReadBothResponse)
	switch {
	case r.Outcome != nil:
		out.SetOutcome(r.Outcome)
	case r.PageErr != nil:
		e, ok := errors.AsType[*connect.Error](r.PageErr)
		if !ok {
			e = connect.NewError(connect.CodeUnknown, "history unavailable")
		}
		failure := rpc.PageFailure_builder{Code: int32(e.Code()), Message: e.Message()}.Build()
		for _, d := range e.Details() {
			failure.SetDetails(append(failure.GetDetails(), connectproto.ErrorDetailToAny(d)))
		}
		out.SetFailure(failure)
	case r.Page != nil:
		out.SetPage(r.Page)
	default:
		return nil, connect.NewError(connect.CodeInternal, "missing read result")
	}
	return out, nil
}

func registerCombined(s *connect.Server, read reader) {
	rpcconnect.RegisterReadServiceHandler(s, read)
}

func combinedClient(client *http.Client, endpoint string) func(context.Context, *v.LookupDecisionRequest) (*urdr.DenseRead, error) {
	service := rpcconnect.NewReadServiceClient(connect.NewClient(connecthttp.NewTransport(client, endpoint)))
	return func(ctx context.Context, req *v.LookupDecisionRequest) (*urdr.DenseRead, error) {
		res, err := service.ReadBoth(ctx, req)
		if err != nil {
			return nil, err
		}
		switch res.WhichResult() {
		case rpc.ReadBothResponse_Outcome_case:
			return &urdr.DenseRead{Outcome: res.GetOutcome()}, nil
		case rpc.ReadBothResponse_Page_case:
			return &urdr.DenseRead{Page: res.GetPage()}, nil
		case rpc.ReadBothResponse_Failure_case:
			f := res.GetFailure()
			e := connect.NewError(connect.Code(f.GetCode()), f.GetMessage())
			for _, d := range f.GetDetails() {
				detail, err := connectproto.NewErrorDetail(d)
				if err != nil {
					return nil, err
				}
				e = e.WithDetail(detail)
			}
			return &urdr.DenseRead{PageErr: e}, nil
		default:
			return nil, connect.NewError(connect.CodeDataLoss, "missing read result")
		}
	}
}
