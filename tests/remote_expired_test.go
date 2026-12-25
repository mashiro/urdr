package urdr_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// movedDestination is a destination that a test replaces, and records what
// reaches it.
type movedDestination struct {
	*deployedCommands
	log  sync.Mutex
	sent []*testv1.DepositRequest
	// next answers instead of the destination, once.
	next func(context.Context, *testv1.DepositRequest) (*testv1.DepositResponse, error)
}

func (d *movedDestination) ExecuteCommand(ctx context.Context, q *urdrv1.ExecuteCommandRequest) (*urdrv1.ExecuteCommandResponse, error) {
	r := new(testv1.DepositRequest)
	if err := proto.Unmarshal(q.GetRequest(), r); err != nil {
		return nil, err
	}
	d.log.Lock()
	d.sent = append(d.sent, r)
	next := d.next
	d.next = nil
	d.log.Unlock()
	if next != nil {
		_, err := next(ctx, r)
		return nil, err
	}
	return d.deployedCommands.ExecuteCommand(ctx, q)
}

// TestAnUnsettledSendKeepsItsRequest has destinations that refuse a request
// whose outcome is unknown. The destination is then restored, and a request
// that was prepared again would run.
func TestAnUnsettledSendKeepsItsRequest(t *testing.T) {
	t.Parallel()
	for name, first := range map[string]error{
		"lost":            errNoResponse,
		"id reused":       refusal(urdr.ReasonCommandIDReused),
		"undecided":       refusal(urdr.ReasonResendUndecided),
		"short retention": refusal(urdr.ReasonRetentionTooShort),
		"expired early":   refusal(urdr.ReasonResendExpired),
		"rules":           refusal(urdr.ReasonTargetRulesChanged),
		"unknown":         refusal(urdr.ReasonOutcomeUnknown),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			source, base := newFixture(t), newFixture(t)
			base.migrate(t)
			restored := &restoredCell{Cell: base.cell}
			f := newFixtureFor(base.db, func() urdr.Cell { return restored })
			destination := &movedDestination{deployedCommands: &deployedCommands{CommandServiceClient: depositCommands(f)}}
			remote := testv1.NewAccountServiceDepositRemote(destination)
			destination.next = func(ctx context.Context, r *testv1.DepositRequest) (*testv1.DepositResponse, error) {
				// An earlier process sent it, or another request in its place.
				if _, err := f.deposit.Execute(ctx, depositReqWithID(r, 5)); err != nil {
					t.Error(err)
				}
				restored.forget = r.GetCommandId()
				return nil, first
			}
			sent := make(chan error)
			urdr.On(urdr.NewAction(source.app, "sender", urdr.WithMaxBackoff(20*time.Millisecond)), source.accounts, (*testv1.AccountEvent).GetDeposited, "copy", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
				_, err := remote.Send(ctx, a, "copy", depositReq("x", 1))
				select {
				case sent <- err:
				case <-ctx.Done():
				}
				return err
			})
			source.migrate(t)
			urdrtest.Run(t, source.app)
			if _, err := source.deposit.Execute(ctx, depositReq("a", 1)); err != nil {
				t.Fatal(err)
			}
			if err := <-sent; err == nil {
				t.Fatal("a send without an outcome succeeded")
			}
			restored.restore("next")
			destination.deploy(depositCommands(newFixtureFor(base.db, func() urdr.Cell { return restored })))
			for n := range 4 {
				// The next attempt can have begun before the restore.
				if err := <-sent; n > 0 && urdr.ReasonOf(err) != urdr.ReasonOutcomeUnknown {
					t.Errorf("after the restore: %v, want %s", err, urdr.ReasonOutcomeUnknown)
				}
			}
			wantEvents(t, base, 1, "sending again")
			destination.log.Lock()
			defer destination.log.Unlock()
			if slices.ContainsFunc(destination.sent, func(r *testv1.DepositRequest) bool { return !proto.Equal(r, destination.sent[0]) }) {
				t.Error("the request changed")
			}
		})
	}
}

// depositReqWithID is a request without a Resend under the command ID of r.
func depositReqWithID(r *testv1.DepositRequest, amount int64) *testv1.DepositRequest {
	r = proto.CloneOf(r)
	r.ClearResend()
	r.SetAmount(amount)
	return r
}

// refusal is an error with a reason as a client gets it.
func refusal(reason urdr.Reason) error {
	code := connect.CodeFailedPrecondition
	if reason == urdr.ReasonCommandIDReused {
		code = connect.CodeInvalidArgument
	}
	return cellatomic.WithReason(connect.NewError(code, "refused"), string(reason)).WithRemote()
}
