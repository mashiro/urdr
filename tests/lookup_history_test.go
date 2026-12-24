package urdr_test

import (
	"context"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

type lookupHistory struct {
	urdr.Cell
	page            *v1.ReadHistoryResponse
	started, resume chan struct{}
	reads, commits  atomic.Int32
}

func (s *lookupHistory) LookupDecision(ctx context.Context, req *v1.LookupDecisionRequest) (*v1.LookupDecisionResponse, error) {
	if !req.HasHistoryAfterVersion() || req.GetHistoryAfterVersion() != 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, "expected cold prefix")
	}
	close(s.started)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.resume:
	}
	return v1.LookupDecisionResponse_builder{History: s.page}.Build(), nil
}

func (*lookupHistory) Identity(context.Context, *v1.IdentityRequest) (*v1.IdentityResponse, error) {
	return v1.IdentityResponse_builder{Source: "s", Epoch: "e"}.Build(), nil
}

func (s *lookupHistory) ReadHistory(_ context.Context, r *v1.ReadHistoryRequest) (*v1.ReadHistoryResponse, error) {
	s.reads.Add(1)
	if r.GetAfterVersion() == 0 {
		return s.page, nil
	}
	return v1.ReadHistoryResponse_builder{ThroughVersion: 1}.Build(), nil
}

func (s *lookupHistory) CommitDecision(_ context.Context, r *v1.CommitDecisionRequest) (*v1.CommitDecisionResponse, error) {
	s.commits.Add(1)
	return v1.CommitDecisionResponse_builder{Version: r.GetExpectedVersion() + 1, Token: "ok"}.Build(), nil
}

func TestLookupPageAfterConcurrentCacheFill(t *testing.T) {
	t.Parallel()
	data, err := proto.Marshal(testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 7}.Build()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	event := v1.DecidedEvent_builder{EventCase: "deposited", Data: data}.Build()
	record := v1.ClusterRecord_builder{StreamType: "account", StreamId: "11", Version: 1, Event: event}.Build()
	page := v1.ReadHistoryResponse_builder{ThroughVersion: 1, Records: []*v1.ClusterRecord{record}}.Build()
	for _, fill := range []bool{false, true} {
		s := &lookupHistory{Cell: urdrtest.NewCluster(), page: page, started: make(chan struct{}), resume: make(chan struct{})}
		srv := httptest.NewServer(cluster.Handler(s))
		defer srv.Close()
		app := connectedApp(t, srv)
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		cmd := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit, urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId), urdr.WithTargetRules[*testv1.DepositRequest]("test"))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			got, err := cmd.Execute(ctx, withID(depositReq("11", 3), "next"))
			if err == nil && (got.Version != 2 || got.State.Balance != 10) {
				t.Errorf("wrong state: %v", got)
			}
			done <- err
		}()
		select {
		case <-s.started:
		case err := <-done:
			t.Fatal("lookup skipped", err)
		}
		var want int32
		if fill {
			// Advance the local immutable prefix while the lookup is in flight.
			if _, _, err := accounts.StateAt(ctx, "11", 0); err != nil {
				t.Fatal(err)
			}
			want = 2 // The independent fill and a fresh tail read after version one.
		}
		close(s.resume)
		if err := <-done; err != nil || s.reads.Load() != want || s.commits.Load() != 1 {
			t.Fatal(fill, err, s.reads.Load(), s.commits.Load())
		}
	}
}

func TestExplicitProposal(t *testing.T) {
	t.Parallel()
	s := &lookupHistory{started: make(chan struct{}), resume: make(chan struct{})}
	close(s.resume)
	app := urdr.New(s)
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	cmd := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit, urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId), urdr.WithTargetRules[*testv1.DepositRequest]("test"))
	got, err := cmd.ExecuteSpeculative(t.Context(), withID(depositReq("11", 3), "first"))
	if err != nil || got.Version != 1 || got.State.Balance != 3 || s.commits.Load() != 1 || s.reads.Load() != 0 {
		t.Fatal(got, err, s.commits.Load(), s.reads.Load())
	}
	select {
	case <-s.started:
		t.Fatal("unexpected lookup")
	default:
	}
}

func (*lookupHistory) Check(context.Context) error { return nil }

func TestSpeculativeFailureRefreshesState(t *testing.T) {
	t.Parallel()
	data, err := proto.Marshal(testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 7}.Build()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	event := v1.DecidedEvent_builder{EventCase: "deposited", Data: data}.Build()
	record := v1.ClusterRecord_builder{StreamType: "account", StreamId: "11", Version: 1, Event: event}.Build()
	s := &lookupHistory{Cell: urdrtest.NewCluster(), page: v1.ReadHistoryResponse_builder{ThroughVersion: 1, Records: []*v1.ClusterRecord{record}}.Build(), started: make(chan struct{}), resume: make(chan struct{})}
	close(s.resume)
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](urdr.New(s), "account")
	decide := func(a Account, ctx context.Context, r *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
		if a.Balance == 0 {
			return nil, connect.NewError(connect.CodeInternal, "missing prefix")
		}
		return a.Deposit(ctx, r)
	}
	cmd := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, decide, urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId), urdr.WithTargetRules[*testv1.DepositRequest]("test"))
	got, err := cmd.ExecuteSpeculative(t.Context(), withID(depositReq("11", 3), "next"))
	if err != nil || got.State.Balance != 10 || s.commits.Load() != 1 {
		t.Fatal(got, err)
	}
}
