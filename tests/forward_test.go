package urdr_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/v1/urdrtestv1connect"
	"google.golang.org/protobuf/proto"
)

type forwardingAccount struct {
	urdrtestv1connect.UnimplementedAccountServiceHandler
	get urdr.Handler[*testv1.GetAccountRequest, *testv1.GetAccountResponse]
}

func (s forwardingAccount) GetAccount(ctx context.Context, q *testv1.GetAccountRequest) (*testv1.GetAccountResponse, error) {
	return s.get(ctx, q)
}
func accountEndpoint(t *testing.T, get urdr.Handler[*testv1.GetAccountRequest, *testv1.GetAccountResponse]) urdrtestv1connect.AccountServiceClient {
	t.Helper()
	server := connect.NewServer()
	urdrtestv1connect.RegisterAccountServiceHandler(server, forwardingAccount{get: get})
	mux := http.NewServeMux()
	connecthttp.Mount(mux, server)
	httpServer := httptest.NewServer(mux)
	t.Cleanup(httpServer.Close)
	return urdrtestv1connect.NewAccountServiceClient(connect.NewClient(connecthttp.NewTransport(httpServer.Client(), httpServer.URL)))
}
func TestForwardPreservesTrustedRPCVerdictsAcrossHTTP(t *testing.T) {
	t.Parallel()
	detailMessage := testv1.DepositRequest_builder{AccountId: "missing"}.Build()
	detail, err := connectproto.NewErrorDetail(detailMessage)
	if err != nil {
		t.Fatal(err)
	}
	origin := accountEndpoint(t, func(_ context.Context, q *testv1.GetAccountRequest) (*testv1.GetAccountResponse, error) {
		if q.GetAccountId() == "found" {
			return testv1.GetAccountResponse_builder{Balance: 42}.Build(), nil
		}
		return nil, connect.NewError(connect.CodeNotFound, "account is missing").WithDetail(detail)
	})
	// Connect hides a remote verdict unless the application explicitly adopts it.
	hidden := accountEndpoint(t, origin.GetAccount)
	_, err = hidden.GetAccount(t.Context(), getAccountReq("missing"))
	wantCode(t, err, connect.CodeInternal)
	exposed := accountEndpoint(t, urdr.Forward(origin.GetAccount))
	result, err := exposed.GetAccount(t.Context(), getAccountReq("found"))
	if err != nil || result.GetBalance() != 42 {
		t.Fatalf("result=%v err=%v", result, err)
	}
	_, err = exposed.GetAccount(t.Context(), getAccountReq("missing"))
	wantCode(t, err, connect.CodeNotFound)
	var verdict *connect.Error
	if !errors.As(err, &verdict) || verdict.Message() != "account is missing" || len(verdict.Details()) != 1 {
		t.Fatalf("verdict=%v", err)
	}
	got, err := connectproto.UnmarshalErrorDetail(verdict.Details()[0])
	if err != nil || !proto.Equal(got, detailMessage) {
		t.Fatalf("detail=%v err=%v", got, err)
	}
}
func TestForwardKeepsLocalCausesAndDoesNotRetry(t *testing.T) {
	local := errors.New("network failed")
	calls := 0
	handler := urdr.Forward(func(context.Context, *testv1.GetAccountRequest) (*testv1.GetAccountResponse, error) {
		calls++
		return nil, local
	})
	_, err := handler(t.Context(), getAccountReq("x"))
	if err != local || calls != 1 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}
