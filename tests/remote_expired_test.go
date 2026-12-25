package urdr_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// heldDelivery returns a delivery whose reactor is busy with it until the test
// ends.
func heldDelivery(t *testing.T) urdr.Delivery[*testv1.AccountEvent] {
	t.Helper()
	source := newFixture(t)
	delivered := make(chan urdr.Delivery[*testv1.AccountEvent], 1)
	urdr.Observe(urdr.NewReactor(source.app, "sender"), source.accounts, func(ctx context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
		select {
		case delivered <- d:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	})
	source.migrate(t)
	urdrtest.Run(t, source.app)
	if _, err := source.deposit.Execute(t.Context(), depositReq("a", 1)); err != nil {
		t.Fatal(err)
	}
	return <-delivered
}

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

// retentionCell says that it keeps outcomes for another time than it does.
type retentionCell struct {
	urdr.Cell
	// retention is negative for forever.
	retention atomic.Int64
}

func (c *retentionCell) Identity(ctx context.Context, r *urdrv1.IdentityRequest) (*urdrv1.IdentityResponse, error) {
	id, err := c.Cell.Identity(ctx, r)
	kept := time.Duration(c.retention.Load())
	if err != nil || kept == 0 {
		return id, err
	}
	id = proto.CloneOf(id)
	id.ClearOutcomeRetention()
	id.ClearDecideBefore()
	if kept > 0 {
		id.SetOutcomeRetention(durationpb.New(kept))
		id.SetDecideBefore(timestamppb.New(time.Now().Add(kept)))
	}
	return id, nil
}

// TestExpiredSendsLeaveRoomForOthers sends more old events than a RemoteCommand
// keeps requests for.
func TestExpiredSendsLeaveRoomForOthers(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	destination := newRetainingFixture(t, time.Hour)
	destination.migrate(t)
	remote := testv1.NewAccountServiceDepositRemote(depositCommands(destination), urdr.WithRemoteRetention(time.Minute))
	now := heldDelivery(t)
	old := now
	old.RecordedAt = old.RecordedAt.Add(-time.Hour)
	var wg sync.WaitGroup
	var others atomic.Int32
	effects := make(chan string)
	for range 16 {
		wg.Go(func() {
			for effect := range effects {
				if _, _, err := remote.SendDelivery(ctx, old, effect, depositReq("x", 1)); urdr.ReasonOf(err) != urdr.ReasonResendExpired {
					others.Add(1)
				}
			}
		})
	}
	for n := range 1001 {
		effects <- fmt.Sprint(n)
	}
	close(effects)
	wg.Wait()
	if n := others.Load(); n > 0 {
		t.Errorf("%d old events did not fail with %s", n, urdr.ReasonResendExpired)
	}
	if _, rejected, err := remote.SendDelivery(ctx, now, "now", depositReq("x", 1)); err != nil || rejected != nil {
		t.Errorf("an event of now: %v, %v", rejected, err)
	}
	wantEvents(t, destination, 1, "one event of now")
}

// TestAnExpiredSendIsNeverRunAgain loses the response of a request that the
// destination decided and then forgot. The destination then changes in every
// way that lets another request run, while the event is sent again.
func TestAnExpiredSendIsNeverRunAgain(t *testing.T) {
	t.Parallel()
	const forever = -1
	for name, change := range map[string]struct {
		retention time.Duration
		epoch     string
		rules     string
	}{
		"nothing":          {},
		"longer retention": {retention: 1000 * time.Hour},
		"no retention":     {retention: forever},
		"epoch":            {epoch: "next"},
		"rules":            {rules: "next"},
		"everything":       {retention: forever, epoch: "next", rules: "next"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			base := newRetainingFixture(t, time.Hour)
			base.migrate(t)
			kept := &retentionCell{Cell: base.cell}
			restored := &restoredCell{Cell: kept}
			serve := func(rules string, stream func(*testv1.DepositRequest) string) *urdr.CommandService {
				accounts := testv1.NewAccountStream[Account](urdr.New(restored))
				return depositCommands(&fixture{deposit: urdr.NewCommand(accounts, stream, Account.Deposit,
					urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId),
					urdr.WithTargetRules[*testv1.DepositRequest](rules), urdr.WithAuthorization(urdr.AllowEveryone[*testv1.DepositRequest]))})
			}
			first := serve("test", (*testv1.DepositRequest).GetAccountId)
			destination := &movedDestination{deployedCommands: &deployedCommands{CommandServiceClient: first}}
			remote := testv1.NewAccountServiceDepositRemote(destination, urdr.WithRemoteRetention(time.Minute))
			event := heldDelivery(t)
			event.RecordedAt = time.Now().Add(-10 * time.Minute)
			send := func() error {
				_, rejected, err := remote.SendDelivery(ctx, event, "copy", depositReq("x", 1))
				if rejected != nil {
					t.Errorf("rejected: %v", rejected)
				}
				return err
			}

			// The first attempt was in time, ten minutes ago.
			destination.next = func(ctx context.Context, r *testv1.DepositRequest) (*testv1.DepositResponse, error) {
				r = proto.CloneOf(r)
				r.GetResend().SetDecideBefore(timestamppb.New(time.Now().Add(time.Minute)))
				if _, err := testv1.NewAccountServiceDepositClient(first).Execute(ctx, r); err != nil {
					t.Error(err)
				}
				restored.forget = r.GetCommandId()
				return nil, errNoResponse
			}
			if err := send(); err == nil {
				t.Fatal("a send without a response succeeded")
			}
			wantEvents(t, base, 1, "the first attempt")
			wantReason(t, send(), urdr.ReasonResendExpired)

			kept.retention.Store(int64(change.retention))
			if change.epoch != "" {
				restored.restore(change.epoch)
			}
			if change.rules != "" {
				destination.deploy(serve(change.rules, func(r *testv1.DepositRequest) string { return "moved-" + r.GetAccountId() }))
			} else {
				destination.deploy(serve("test", (*testv1.DepositRequest).GetAccountId))
			}
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					for range 3 {
						if err := send(); err == nil {
							t.Error("an old event was sent")
						}
					}
				})
			}
			wg.Wait()
			wantReason(t, send(), urdr.ReasonResendExpired)
			wantEvents(t, base, 1, "sending again")
			// The change is one that a new event notices.
			event.RecordedAt = time.Now()
			if _, _, err := remote.SendDelivery(ctx, event, "another", depositReq("x", 1)); err != nil {
				t.Errorf("an event of now: %v", err)
			}
		})
	}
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
		for _, retention := range []time.Duration{0, time.Minute} {
			t.Run(fmt.Sprint(name, "/", retention), func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				base := newFixture(t)
				base.migrate(t)
				restored := &restoredCell{Cell: base.cell}
				f := newFixtureFor(base.db, func() urdr.Cell { return restored })
				destination := &movedDestination{deployedCommands: &deployedCommands{CommandServiceClient: depositCommands(f)}}
				var opts []urdr.RemoteOption
				if retention > 0 {
					opts = append(opts, urdr.WithRemoteRetention(retention))
				}
				remote := testv1.NewAccountServiceDepositRemote(destination, opts...)
				event := heldDelivery(t)
				event.RecordedAt = time.Now()
				destination.next = func(ctx context.Context, r *testv1.DepositRequest) (*testv1.DepositResponse, error) {
					// An earlier process sent it, or another request in its place.
					if _, err := f.deposit.Execute(ctx, depositReqWithID(r, 5)); err != nil {
						t.Error(err)
					}
					restored.forget = r.GetCommandId()
					return nil, first
				}
				if _, _, err := remote.SendDelivery(ctx, event, "copy", depositReq("x", 1)); err == nil {
					t.Fatal("a send without an outcome succeeded")
				}
				restored.restore("next")
				next := newFixtureFor(base.db, func() urdr.Cell { return restored })
				destination.deploy(depositCommands(next))
				for range 3 {
					if _, _, err := remote.SendDelivery(ctx, event, "copy", depositReq("x", 1)); urdr.ReasonOf(err) != urdr.ReasonOutcomeUnknown {
						t.Errorf("after the restore: %v, want %s", err, urdr.ReasonOutcomeUnknown)
					}
				}
				wantEvents(t, base, 1, "sending again")
				if slices.ContainsFunc(destination.sent[1:], func(r *testv1.DepositRequest) bool { return !proto.Equal(r, destination.sent[0]) }) {
					t.Error("the request changed")
				}
			})
		}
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
