package urdr_test

import (
	"context"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// sentKind is what a handler learns about a send, whether it is of a command or
// of a request to another application.
type sentKind struct {
	operation, id string
	rejected      bool
}

type kindHandler func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) (sentKind, error)

func byCommand[S any](res urdr.Result[S], rejected *connect.Error, err error) (sentKind, error) {
	if rejected != nil {
		// The Result of the command's own rejection is empty.
		d, _ := urdr.DecisionOf(rejected)
		return sentKind{d.GetOperation(), d.GetStreamId(), true}, err
	}
	return sentKind{res.Decision.GetOperation(), res.ID, false}, err
}

func byRequest(d *v.Decision, err error) (sentKind, error) {
	return sentKind{d.GetOperation(), d.GetStreamId(), d.GetOutcome() == v.Decision_OUTCOME_REJECTED}, err
}

// TestAnEffectIsACommandOrARequest changes a send between a command of the App
// and a request to another application, in either direction and back. The first
// release to begin has the effect, and every other one gets its decision.
func TestAnEffectIsACommandOrARequest(t *testing.T) {
	t.Parallel()
	const open, deposit, withdraw = "urdrtest.v1.OpenRequest", "urdrtest.v1.DepositRequest", "urdrtest.v1.WithdrawRequest"
	command := func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) (sentKind, error) {
		return byCommand(r.open.Send(ctx, a, "credit", openReq("copy", "copy@example.com")))
	}
	refusedCommand := func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) (sentKind, error) {
		return byCommand(r.withdraw.Send(ctx, a, "credit", testv1.WithdrawRequest_builder{AccountId: "copy", Amount: 1}.Build()))
	}
	itemCommand := func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) (sentKind, error) {
		return byCommand(r.open.SendItem(ctx, a, "credit", "", openReq("copy", "copy@example.com")))
	}
	noStream := func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) (sentKind, error) {
		return byCommand(r.open.Send(ctx, a, "credit", openReq("", "copy@example.com")))
	}
	pair := func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) (sentKind, error) {
		return byCommand(r.transfer.Send(ctx, a, "credit", transferReq("source", "copy", 1)))
	}
	request := func(amount int64) kindHandler {
		return func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) (sentKind, error) {
			return byRequest(r.bank.Send(ctx, a, "credit", depositReq("target", amount)))
		}
	}
	itemRequest := func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) (sentKind, error) {
		return byRequest(r.bank.SendItem(ctx, a, "credit", "", depositReq("target", 7)))
	}
	for name, c := range map[string]struct {
		first kindHandler
		then  []kindHandler
		want  sentKind
	}{
		"a command, then a request":            {command, []kindHandler{request(7)}, sentKind{open, "copy", false}},
		"a command, a request and back":        {command, []kindHandler{request(7), command}, sentKind{open, "copy", false}},
		"a rejected command, then a request":   {refusedCommand, []kindHandler{request(7)}, sentKind{withdraw, "copy", true}},
		"a command for an item":                {itemCommand, []kindHandler{itemRequest}, sentKind{open, "copy", false}},
		"a request, then a command":            {request(7), []kindHandler{command}, sentKind{deposit, "target", false}},
		"a request, a command and back":        {request(7), []kindHandler{command, request(7)}, sentKind{deposit, "target", false}},
		"a rejected request, then a command":   {request(-1), []kindHandler{command}, sentKind{deposit, "target", true}},
		"a request for an item":                {itemRequest, []kindHandler{itemCommand}, sentKind{deposit, "target", false}},
		"a request, then one without a stream": {request(7), []kindHandler{noStream}, sentKind{deposit, "target", false}},
		"a request, then two streams":          {request(7), []kindHandler{pair}, sentKind{deposit, "target", false}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			s := &remoteSends{source: newFixture(t), bank: newFixture(t), vault: newFixture(t)}
			s.bank.migrate(t)
			s.vault.migrate(t)
			s.direct, s.toVault = depositEndpoint(t, s.bank), depositEndpoint(t, s.vault)
			s.source.migrate(t)
			// Each release but the last stops before the event is done.
			handlers := append([]kindHandler{c.first}, c.then...)
			for i, handle := range handlers {
				last := i == len(handlers)-1
				type answered struct {
					sentKind
					err error
				}
				got := make(chan answered, 8)
				r, action := s.release(t, func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) error {
					res, err := handle(ctx, r, a)
					got <- answered{res, err}
					if err == nil && !last {
						<-ctx.Done()
						return ctx.Err()
					}
					return err
				}, s.direct)
				if i == 0 {
					r.migrate(t)
					cmd, err := r.deposit.Execute(ctx, depositReq("source", 7))
					if err != nil {
						t.Fatal(err)
					}
					s.event = cmd.Token
				}
				stop := run(t, r.app)
				select {
				case out := <-got:
					if out.err != nil || out.sentKind != c.want {
						t.Errorf("release %d got %+v, %v, want %+v", i, out.sentKind, out.err, c.want)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if last {
					if err := action.Await(ctx, s.event); err != nil {
						t.Fatal(err, action.Err())
					}
				}
				stop()
			}
			opened := uint64(0)
			if c.want.operation == open {
				opened = 1
			}
			h, err := s.source.cell.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "account", StreamId: "copy"}.Build())
			if err != nil || h.GetThroughVersion() != opened {
				t.Errorf("the source opened the copy %d times, %v, want %d", h.GetThroughVersion(), err, opened)
			}
			want := int64(0)
			if c.want == (sentKind{deposit, "target", false}) {
				want = 7
			}
			if got := accountBalance(t, s.bank.cell, "target"); got != want {
				t.Errorf("the bank has %d, want %d", got, want)
			}
		})
	}
}

// unreachable is a destination that is down.
type unreachable struct {
	urdrv1connect.CommandServiceClient
}

func (unreachable) PrepareCommand(context.Context, *v.PrepareCommandRequest) (*v.PrepareCommandResponse, error) {
	return nil, connect.NewError(connect.CodeUnavailable, "down")
}

// TestADecidedEffectNeedsNoDestination changes a command to a request whose
// destination is down. The effect has its decision already.
func TestADecidedEffectNeedsNoDestination(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	s := &remoteSends{source: newFixture(t), bank: newFixture(t), vault: newFixture(t)}
	s.vault.migrate(t)
	s.toVault = depositEndpoint(t, s.vault)
	sent := make(chan error, 8)
	former, _ := s.release(t, func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) error {
		_, _, err := r.open.Send(ctx, a, "credit", openReq("copy", "copy@example.com"))
		sent <- err
		<-ctx.Done()
		return ctx.Err()
	}, unreachable{})
	former.migrate(t)
	cmd, err := former.deposit.Execute(ctx, depositReq("source", 7))
	if err != nil {
		t.Fatal(err)
	}
	stop := run(t, former.app)
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
	stop()
	got := make(chan *v.Decision, 8)
	next, action := s.release(t, func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) error {
		d, err := r.bank.Send(ctx, a, "credit", depositReq("target", 7))
		if err == nil {
			got <- d
		}
		return err
	}, unreachable{})
	urdrtest.Run(t, next.app)
	if err := action.Await(ctx, cmd.Token); err != nil {
		t.Fatal(err, action.Err())
	}
	if d := <-got; d.GetOperation() != "urdrtest.v1.OpenRequest" || d.GetStreamId() != "copy" || d.GetOutcome() != v.Decision_OUTCOME_ACCEPTED {
		t.Errorf("the send got %v", d)
	}
}

// TestOneHandlerSendsOneEffect sends a command and a request under one name in
// one run. The second would silently get the decision about the first.
func TestOneHandlerSendsOneEffect(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	s := &remoteSends{source: newFixture(t), bank: newFixture(t), vault: newFixture(t)}
	s.bank.migrate(t)
	s.vault.migrate(t)
	s.direct, s.toVault = depositEndpoint(t, s.bank), depositEndpoint(t, s.vault)
	second := make(chan error, 8)
	r, action := s.release(t, func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) error {
		if _, _, err := r.open.Send(ctx, a, "credit", openReq("copy", "copy@example.com")); err != nil {
			return err
		}
		_, err := r.bank.Send(ctx, a, "credit", depositReq("target", 7))
		second <- err
		return nil
	}, s.direct)
	r.migrate(t)
	cmd, err := r.deposit.Execute(ctx, depositReq("source", 7))
	if err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, r.app)
	if err := action.Await(ctx, cmd.Token); err != nil {
		t.Fatal(err, action.Err())
	}
	if err := <-second; connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("a second send under one name = %v, want FailedPrecondition", err)
	}
}
