package urdr_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/v1/urdrtestv1connect"
)

func TestHTTPStatusIsConnectsStatus(t *testing.T) {
	t.Parallel()
	// A Connect server answering GetAccount with the error the request
	// names, to compare HTTPStatus with.
	errs := map[string]error{
		"nil":                   nil,
		"plain":                 errors.New("the disk is on fire"),
		"canceled":              context.Canceled,
		"deadline":              fmt.Errorf("query: %w", context.DeadlineExceeded),
		"os deadline":           os.ErrDeadlineExceeded,
		"remote":                connect.NewError(connect.CodeNotFound, "not here").WithRemote(),
		"code over its context": connect.NewError(connect.CodeUnavailable, "the database is away").WithCause(context.Canceled),
		"unknown code":          connect.NewError(connect.Code(99), "failed"),
		"typed nil":             (*connect.Error)(nil),
		"nil before canceled":   errors.Join((*connect.Error)(nil), context.Canceled),
	}
	for code := connect.CodeCanceled; code <= connect.CodeUnauthenticated; code++ {
		errs[code.String()] = connect.NewError(code, "failed")
		errs["wrapped "+code.String()] = fmt.Errorf("wrapped: %w", connect.NewError(code, "failed"))
	}
	rpcs := accountRPCs{get: func(_ context.Context, r *testv1.GetAccountRequest) (*testv1.GetAccountResponse, error) {
		if err := errs[r.GetAccountId()]; err != nil {
			return nil, err
		}
		return &testv1.GetAccountResponse{}, nil
	}}
	srv := connect.NewServer()
	urdrtestv1connect.RegisterAccountServiceHandler(srv, rpcs)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	for name, err := range errs {
		body, _ := protojson.Marshal(getAccountReq(name))
		res, postErr := http.Post(ts.URL+"/urdrtest.v1.AccountService/GetAccount", "application/json", bytes.NewReader(body))
		if postErr != nil {
			t.Fatal(postErr)
		}
		_ = res.Body.Close()
		if got := urdr.HTTPStatus(err); got != res.StatusCode {
			t.Errorf("HTTPStatus(%s: %v) = %d, Connect answers %d", name, err, got, res.StatusCode)
		}
	}
	// The protocol's table (https://connectrpc.com/docs/protocol/#error-codes),
	// for a few codes, in case the server above changes.
	for code, want := range map[connect.Code]int{
		connect.CodeCanceled: 499, connect.CodeFailedPrecondition: 400, connect.CodeNotFound: 404,
		connect.CodeAborted: 409, connect.CodeUnavailable: 503, connect.CodeInternal: 500,
	} {
		if got := urdr.HTTPStatus(connect.NewError(code, "failed")); got != want {
			t.Errorf("HTTPStatus(%v) = %d, want %d", code, got, want)
		}
	}
}

// accountRPCs is AccountService from the fixture's commands and query.
type accountRPCs struct {
	open     urdr.Handler[*testv1.OpenRequest, *testv1.OpenResponse]
	deposit  urdr.Handler[*testv1.DepositRequest, *testv1.DepositResponse]
	withdraw urdr.Handler[*testv1.WithdrawRequest, *testv1.WithdrawResponse]
	get      urdr.Handler[*testv1.GetAccountRequest, *testv1.GetAccountResponse]
}

func (s accountRPCs) Open(ctx context.Context, r *testv1.OpenRequest) (*testv1.OpenResponse, error) {
	return s.open(ctx, r)
}

func (s accountRPCs) Deposit(ctx context.Context, r *testv1.DepositRequest) (*testv1.DepositResponse, error) {
	return s.deposit(ctx, r)
}

func (s accountRPCs) Withdraw(ctx context.Context, r *testv1.WithdrawRequest) (*testv1.WithdrawResponse, error) {
	return s.withdraw(ctx, r)
}

func (s accountRPCs) GetAccount(ctx context.Context, r *testv1.GetAccountRequest) (*testv1.GetAccountResponse, error) {
	return s.get(ctx, r)
}

func (accountRPCs) Transfer(context.Context, *testv1.TransferRequest) (*testv1.TransferResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, "not served here")
}

func (accountRPCs) ListLedger(context.Context, *testv1.ListLedgerRequest) (*testv1.ListLedgerResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, "not served here")
}

// serveJSON is a plain HTTP handler, as another web framework's would be,
// that decodes the request body as the message's JSON, calls urdr and
// answers with HTTPStatus.
func serveJSON[Q, R proto.Message](newReq func() Q, call urdr.Handler[Q, R]) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		req := newReq()
		if err := protojson.Unmarshal(body, req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		res, err := call(r.Context(), req)
		if err != nil {
			http.Error(w, err.Error(), urdr.HTTPStatus(err))
			return
		}
		out, err := protojson.Marshal(res)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(out)
	})
}

func TestHTTPStatusOfAPlainHandlerIsWhatConnectServingAnswers(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	var self urdrtestv1connect.AccountServiceClient // the Connect server below, as another service
	rpcs := accountRPCs{
		open: urdr.Respond(f.open, func(res urdr.Result[Account]) *testv1.OpenResponse {
			return testv1.OpenResponse_builder{AccountId: res.ID, Version: res.Version}.Build()
		}),
		deposit: urdr.Respond(f.deposit, func(res urdr.Result[Account]) *testv1.DepositResponse {
			return testv1.DepositResponse_builder{Version: res.Version}.Build()
		}),
		// Withdraw stands for a call that fails with another service's
		// error: a remote NotFound.
		withdraw: func(ctx context.Context, _ *testv1.WithdrawRequest) (*testv1.WithdrawResponse, error) {
			_, err := self.GetAccount(ctx, getAccountReq("missing"))
			if ce, ok := errors.AsType[*connect.Error](err); !ok || ce.Code() != connect.CodeNotFound || !ce.IsRemote() {
				t.Errorf("GetAccount of a missing account: %v, want a remote NotFound", err)
			}
			return nil, err
		},
		get: testv1.NewAccountServiceGetAccountQuery(f.accounts, Account.Get),
	}
	connectSrv := httptest.NewServer(f.app.Handler(urdrtestv1connect.ServeAccountService(rpcs)))
	t.Cleanup(connectSrv.Close)
	self = urdrtestv1connect.NewAccountServiceClient(connect.NewClient(connecthttp.NewTransport(connectSrv.Client(), connectSrv.URL)))

	mux := http.NewServeMux()
	mux.Handle("POST /Open", serveJSON(func() *testv1.OpenRequest { return &testv1.OpenRequest{} }, rpcs.open))
	mux.Handle("POST /Deposit", serveJSON(func() *testv1.DepositRequest { return &testv1.DepositRequest{} }, rpcs.deposit))
	mux.Handle("POST /Withdraw", serveJSON(func() *testv1.WithdrawRequest { return &testv1.WithdrawRequest{} }, rpcs.withdraw))
	mux.Handle("POST /GetAccount", serveJSON(func() *testv1.GetAccountRequest { return &testv1.GetAccountRequest{} }, rpcs.get))
	plainSrv := httptest.NewServer(mux)
	t.Cleanup(plainSrv.Close)

	post := func(url, body string) (int, string) {
		t.Helper()
		res, err := http.Post(url, "application/json", bytes.NewBufferString(body))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = res.Body.Close() }()
		b, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		return res.StatusCode, string(b)
	}
	// Each request runs twice, plainly and over Connect, on accounts of
	// their own ("p…" and "c…"), so that both see the same state.
	for _, c := range []struct {
		method, body string
		want         int
	}{
		{"Open", `{"accountId":"%s1","email":"a@example.com"}`, 200},
		{"Open", `{"accountId":"%s1","email":"a@example.com"}`, 400}, // already open: FailedPrecondition
		{"Deposit", `{"accountId":"%s1","amount":0}`, 400},           // InvalidArgument
		{"Deposit", `{"accountId":"%s1","amount":5}`, 200},
		{"GetAccount", `{"accountId":"%s1"}`, 200},
		{"GetAccount", `{"accountId":"%s2"}`, 404},
		{"Withdraw", `{"accountId":"%s1","amount":1}`, 500}, // another service's NotFound
	} {
		plain, plainBody := post(plainSrv.URL+"/"+c.method, fmt.Sprintf(c.body, "p"))
		overConnect, connectBody := post(connectSrv.URL+"/urdrtest.v1.AccountService/"+c.method, fmt.Sprintf(c.body, "c"))
		if plain != c.want || overConnect != c.want {
			t.Errorf("%s %s: plain %d %s, over Connect %d %s; want %d", c.method, c.body, plain, plainBody, overConnect, connectBody, c.want)
		}
	}
}
