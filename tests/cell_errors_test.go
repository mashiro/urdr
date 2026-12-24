package urdr_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/protobuf/proto"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/v1/urdrtestv1connect"
)

func pairExpectedRace(t *testing.T, cell urdr.Cell) {
	ctx := t.Context()
	app := urdr.New(cell)
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	deposit := testv1.NewAccountServiceDepositCommand(accounts, Account.Deposit)
	bind := func(app *urdr.App, load func()) *urdr.Command[urdr.Both[Account, Account], *testv1.TransferRequest] {
		s := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		return urdr.NewCommand2With(s, (*testv1.TransferRequest).GetFromId, s, (*testv1.TransferRequest).GetToId,
			func(context.Context, *testv1.TransferRequest) (struct{}, error) { load(); return struct{}{}, nil },
			func(s urdr.Both[Account, Account], ctx context.Context, m *testv1.TransferRequest, _ struct{}) ([]*testv1.AccountEvent, []*testv1.AccountEvent, error) {
				return transfer(s, ctx, m)
			},
			urdr.WithCommandID((*testv1.TransferRequest).GetCommandId, (*testv1.TransferRequest).SetCommandId), urdr.WithTargetRules[*testv1.TransferRequest]("test"),
			urdr.WithExpectedVersion(func(*testv1.TransferRequest) uint64 { return 1 }))
	}
	if _, err := deposit.Execute(ctx, depositReq("a", 10)); err != nil {
		t.Fatal(err)
	}
	waiting, release := make(chan struct{}), make(chan struct{})
	slow := bind(urdr.New(cell), func() {
		close(waiting)
		select {
		case <-release:
		case <-ctx.Done():
		}
	})
	fast := bind(urdr.New(cell), func() {})
	errs := make(chan error, 1)
	go func() {
		_, err := slow.Execute(ctx, withID(transferReq("a", "b", 4), "move"))
		errs <- err
	}()
	select {
	case <-waiting:
	case err := <-errs:
		t.Fatal(err)
	}
	if _, err := fast.Execute(ctx, withID(transferReq("a", "b", 4), "move")); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-errs; err != nil {
		t.Errorf("same request, same id: code=%v err=%v, want the saved success", connect.CodeOf(err), err)
	}
	if _, err := fast.Execute(ctx, withID(transferReq("a", "b", 4), "move")); err != nil {
		t.Errorf("later replay: %v", err)
	}
}

type cellErrorServer struct {
	urdrtestv1connect.UnimplementedAccountServiceHandler
	open *urdr.Command[Account, *testv1.OpenRequest]
}

func (s cellErrorServer) Open(ctx context.Context, r *testv1.OpenRequest) (*testv1.OpenResponse, error) {
	_, err := s.open.Execute(ctx, r)
	return &testv1.OpenResponse{}, err
}

func TestCellCommandErrors(t *testing.T) {
	for _, over := range []string{"direct", "http"} {
		t.Run(over, func(t *testing.T) {
			ctx := t.Context()
			_, open := testStore(t)
			var cell urdr.Cell = detailedCell{open()}
			if err := cell.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			if over == "http" {
				srv := httptest.NewServer(cluster.Handler(cell))
				defer srv.Close()
				c, err := urdr.Connect(ctx, srv.URL, srv.Client())
				if err != nil {
					t.Fatal(err)
				}
				cell = c
			}
			pairExpectedRace(t, cell)
			app := urdr.New(cell)
			accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
			emails := urdr.NewUnique(app, "email")
			urdr.ClaimUnique(emails, accounts, func(e urdr.Envelope[*testv1.AccountEvent], tx *urdr.UniqueTx) {
				if o := e.Event.GetOpened(); o != nil {
					tx.Claim(o.GetEmail())
				}
			})
			impl := cellErrorServer{open: testv1.NewAccountServiceOpenCommand(accounts, Account.OpenAccount)}
			front := httptest.NewServer(app.Handler(urdr.Service(urdrtestv1connect.RegisterAccountServiceHandler, urdrtestv1connect.AccountServiceHandler(impl)), urdr.WithoutValidation()))
			defer front.Close()
			client := urdrtestv1connect.NewAccountServiceClient(connect.NewClient(connecthttp.NewTransport(front.Client(), front.URL)))
			openReq := func(id, email, key string) *testv1.OpenRequest {
				r := testv1.OpenRequest_builder{AccountId: id, Email: email}.Build()
				r.SetCommandId(key)
				return r
			}
			call := func(name string, want connect.Code, r *testv1.OpenRequest) {
				_, err := client.Open(ctx, r)
				if connect.CodeOf(err) != want && (want != 0 || err != nil) {
					t.Errorf("%s: got %v (%v), want %v", name, connect.CodeOf(err), err, want)
				}
			}
			_, err := client.Open(ctx, openReq("detail", "a@x", "k"))
			var verdict *connect.Error
			if !errors.As(err, &verdict) || verdict.Code() != connect.CodePermissionDenied || verdict.Message() != "restricted" || len(verdict.Details()) != 1 {
				t.Errorf("lost verdict: %v", err)
			} else if got, e := connectproto.UnmarshalErrorDetail(verdict.Details()[0]); e != nil || !proto.Equal(got, getAccountReq("detail")) {
				t.Errorf("detail: %v %v", got, e)
			}
			call("open", 0, openReq("1", "a@x", "k1"))
			call("decision rejected", connect.CodeFailedPrecondition, openReq("1", "a@x", "k2"))
			call("id reused", connect.CodeInvalidArgument, openReq("1", "b@x", "k1"))
			call("unique taken", connect.CodeAlreadyExists, openReq("2", "a@x", "k3"))
			if err := accounts.Delete(ctx, "1"); err != nil {
				t.Fatal(err)
			}
			call("deleted stream", connect.CodeFailedPrecondition, openReq("1", "c@x", "k4"))
		})
	}
}

type detailedCell struct{ urdr.Cell }

func (c detailedCell) LookupDecision(ctx context.Context, r *v.LookupDecisionRequest) (*v.LookupDecisionResponse, error) {
	if r.GetStreamId() == "detail" {
		d, err := connectproto.NewErrorDetail(getAccountReq("detail"))
		if err != nil {
			return nil, err
		}
		return nil, connect.NewError(connect.CodePermissionDenied, "restricted").WithDetail(d)
	}
	return c.Cell.LookupDecision(ctx, r)
}
