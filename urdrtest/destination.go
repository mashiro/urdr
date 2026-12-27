package urdrtest

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/internal/engine"
)

// Destination makes handle a CommandService that answers a urdr.CommandClient
// or a urdr.RemoteCommand as an application's command does, for a test without
// that application. Pass it to a generated constructor:
//
//	remote := cartv1.NewCartServiceAddItemRemote(app, urdrtest.Destination(handle))
//
// handle runs once for each command ID, and its response or rejection is
// remembered in memory and sent with its Decision. An error whose code is not a
// decision (see Rejecting) is not remembered, so a request sent again runs
// handle again.
//
// The request that handle gets has no Resend. Destination panics when the
// messages lack a urdr.v1.Resend or a urdr.v1.Decision.
func Destination[C, R proto.Message](handle func(context.Context, C) (R, error)) urdrv1connect.CommandServiceClient {
	var request C
	var response R
	in, out := request.ProtoReflect().Descriptor(), response.ProtoReflect().Descriptor()
	if !decision.HasResend(in) || !decision.HasDecision(out) {
		panic(fmt.Sprintf("urdrtest: Destination needs a urdr.v1.Resend in %s and a urdr.v1.Decision in %s", in.FullName(), out.FullName()))
	}
	return &destination[C, R]{
		handle:   handle,
		contract: v.CommandContract_builder{Source: "destination-" + rand.Text()[:8], Epoch: rand.Text(), Operation: string(in.FullName()), TargetRules: "test"}.Build(),
		answers:  map[string]destinationAnswer[C, R]{},
	}
}

type destination[C, R proto.Message] struct {
	handle   func(context.Context, C) (R, error)
	contract *v.CommandContract

	mu      sync.Mutex
	answers map[string]destinationAnswer[C, R]
}

type destinationAnswer[C, R proto.Message] struct {
	request  C
	response R
	rejected *connect.Error
	decision *v.Decision
}

func (d *destination[C, R]) PrepareCommand(context.Context, *v.PrepareCommandRequest) (*v.PrepareCommandResponse, error) {
	return v.PrepareCommandResponse_builder{Contract: d.contract}.Build(), nil
}

func (d *destination[C, R]) ExecuteCommand(ctx context.Context, q *v.ExecuteCommandRequest) (*v.ExecuteCommandResponse, error) {
	var none C
	req := none.ProtoReflect().New().Interface().(C)
	if err := proto.Unmarshal(q.GetRequest(), req); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	res, err := d.call(ctx, req)
	if err != nil {
		return nil, err
	}
	data, err := proto.Marshal(res)
	if err != nil {
		return nil, err
	}
	return v.ExecuteCommandResponse_builder{Response: data}.Build(), nil
}

func (d *destination[C, R]) LookupCommand(_ context.Context, q *v.LookupCommandRequest) (*v.LookupCommandResponse, error) {
	var none C
	req := none.ProtoReflect().New().Interface().(C)
	if err := proto.Unmarshal(q.GetRequest(), req); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	a, ok, err := d.recorded(req)
	if err != nil {
		return nil, err
	}
	if ok {
		return v.LookupCommandResponse_builder{Decision: a.decision}.Build(), nil
	}
	r := decision.Resend(req)
	return v.LookupCommandResponse_builder{Undecided: v.UndecidedCommand_builder{
		Source: r.GetSource(), Epoch: r.GetEpoch(), Operation: r.GetOperation(), CommandId: r.GetCommandId(),
	}.Build()}.Build(), nil
}

// recorded returns the answer to an earlier attempt of the request.
func (d *destination[C, R]) recorded(req C) (a destinationAnswer[C, R], ok bool, err error) {
	r := decision.Resend(req)
	if r.GetSource() != d.contract.GetSource() || r.GetEpoch() != d.contract.GetEpoch() {
		return a, false, connect.NewError(connect.CodeFailedPrecondition, "the request was not prepared for this destination")
	}
	a, ok = d.answers[r.GetCommandId()]
	if ok && !proto.Equal(a.request, withoutResend(req)) {
		return a, false, cellatomic.ReusedID()
	}
	return a, ok, nil
}

func (d *destination[C, R]) call(ctx context.Context, req C) (R, error) {
	var none R
	d.mu.Lock()
	defer d.mu.Unlock()
	a, ok, err := d.recorded(req)
	if err != nil {
		return none, err
	}
	if !ok {
		a.request = withoutResend(req)
		a.response, err = d.handle(ctx, proto.CloneOf(a.request))
		outcome := v.Decision_OUTCOME_ACCEPTED
		if err != nil {
			if !errors.As(err, &a.rejected) || !engine.IsDecision(a.rejected.Code()) {
				return none, err
			}
			outcome = v.Decision_OUTCOME_REJECTED
		}
		r := decision.Resend(req)
		a.decision = v.Decision_builder{
			Source: r.GetSource(), Epoch: r.GetEpoch(), StreamType: "test", StreamId: "test", CommandId: r.GetCommandId(),
			Operation: d.contract.GetOperation(), InputDigest: r.GetInputDigest(), Outcome: outcome, Versions: []uint64{1},
		}.Build()
		d.answers[r.GetCommandId()] = a
	}
	if a.rejected != nil {
		return none, decision.Recorded(a.rejected, a.decision)
	}
	res := proto.CloneOf(a.response)
	decision.Set(res, a.decision)
	return res, nil
}

func withoutResend[C proto.Message](req C) C {
	plain := proto.CloneOf(req)
	decision.ClearResend(plain)
	return plain
}
