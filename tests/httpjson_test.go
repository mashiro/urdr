package urdr_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/httpjson"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/v1/urdrtestv1connect"
)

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

func (accountRPCs) ListAccounts(context.Context, *testv1.ListAccountsRequest) (*testv1.ListAccountsResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, "not served here")
}

func TestHTTPJSONAnswersCommandsAndQueriesAsConnectServingDoes(t *testing.T) {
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
	mux.HandleFunc("POST /Open", func(w http.ResponseWriter, r *http.Request) { httpjson.Handle(w, r, rpcs.open) })
	mux.HandleFunc("POST /Deposit", func(w http.ResponseWriter, r *http.Request) { httpjson.Handle(w, r, rpcs.deposit) })
	mux.HandleFunc("POST /Withdraw", func(w http.ResponseWriter, r *http.Request) { httpjson.Handle(w, r, rpcs.withdraw) })
	mux.HandleFunc("POST /GetAccount", func(w http.ResponseWriter, r *http.Request) { httpjson.Handle(w, r, rpcs.get) })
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
	// Each request runs twice, through httpjson and over Connect, on accounts of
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
			t.Errorf("%s %s: through httpjson %d %s, over Connect %d %s; want %d", c.method, c.body, plain, plainBody, overConnect, connectBody, c.want)
		}
		// The bodies are the same but for the accounts' names. An error
		// detail has them in its encoded value too, and shows them in debug.
		plainBody = strings.NewReplacer("p1", "c1", "p2", "c2").Replace(plainBody)
		plainBody, connectBody = detailValue.ReplaceAllString(plainBody, ""), detailValue.ReplaceAllString(connectBody, "")
		if !jsonEqual(t, plainBody, connectBody) {
			t.Errorf("%s %s: through httpjson %s, over Connect %s", c.method, c.body, plainBody, connectBody)
		}
	}
}

var detailValue = regexp.MustCompile(`"value":"[^"]*",`)

// jsonEqual reports whether two JSON texts hold the same value.
func jsonEqual(t *testing.T, a, b string) bool {
	t.Helper()
	var va, vb any
	if err := json.Unmarshal([]byte(a), &va); err != nil {
		t.Fatalf("%q: %v", a, err)
	}
	if err := json.Unmarshal([]byte(b), &vb); err != nil {
		t.Fatalf("%q: %v", b, err)
	}
	return reflect.DeepEqual(va, vb)
}
