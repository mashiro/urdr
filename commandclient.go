package urdr

import (
	"context"
	"errors"
	"fmt"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/decision"
)

// CommandClient calls one command RPC so that a request can be sent again
// without running it twice or on other streams. The generated
// New<Service><RPC>Client makes one from the Connect client's method and the
// client of the server's urdr.v1.CommandService.
//
// Preparing a request asks the CommandService which database, epoch and
// target rules the request is for. That takes one more round trip for every
// new request. The answer is not kept for later ones, because a request that
// was prepared under rules that have ended can never run. The CommandService
// decides nothing, and a server without it answers Unimplemented, so nothing
// is sent to a server that would not keep to what was prepared.
//
// To send a request again in a later call or another process, save what
// Prepare returns before the first Execute.
type CommandClient[C, R proto.Message] struct {
	procedure    string
	operation    string
	call         func(context.Context, C) (R, error)
	commands     urdrv1connect.CommandServiceClient
	commandID    func(C) string
	setCommandID func(C, string)
}

// NewCommandClient wraps a typed RPC method, the CommandService of the same
// server and the accessors of the request's command ID. procedure is the
// RPC's path, such as /cart.v1.CartService/AddItem. The request must have a
// field for a urdr.v1.Resend and the response one for a urdr.v1.Decision. In
// the server's process, commands is NewCommandService(app).
func NewCommandClient[C, R proto.Message](procedure string, call func(context.Context, C) (R, error), commands urdrv1connect.CommandServiceClient, commandID func(C) string, setCommandID func(C, string)) *CommandClient[C, R] {
	if procedure == "" || call == nil || commands == nil || commandID == nil || setCommandID == nil {
		panic("urdr: a command client needs a procedure, its method, a command service and the accessors of its command id")
	}
	var request C
	var response R
	in, out := request.ProtoReflect().Descriptor(), response.ProtoReflect().Descriptor()
	if !decision.HasResend(in) || !decision.HasDecision(out) {
		panic(fmt.Sprintf("urdr: a command client needs a urdr.v1.Resend in %s and a urdr.v1.Decision in %s", in.FullName(), out.FullName()))
	}
	return &CommandClient[C, R]{procedure: procedure, operation: string(in.FullName()), call: call, commands: commands, commandID: commandID, setCommandID: setCommandID}
}

// Prepare returns a copy of request to pass to Execute as often as needed. It
// has a command ID, a new one if request has none, and its Resend holds what
// the server must agree on. It sends nothing to be decided. It returns a
// request that is prepared already as it is, whatever the server says now.
func (c *CommandClient[C, R]) Prepare(ctx context.Context, request C) (C, error) {
	request, _, err := c.prepare(ctx, request)
	return request, err
}

// prepare also returns the server's contract for a request that was not
// prepared before.
func (c *CommandClient[C, R]) prepare(ctx context.Context, request C) (C, *v.CommandContract, error) {
	var zero C
	if fixed, err := isPrepared(request); err != nil {
		return zero, nil, err
	} else if fixed {
		return proto.CloneOf(request), nil, nil
	}
	request = withCommandID(request, c.commandID, c.setCommandID)
	data, err := proto.Marshal(request)
	if err != nil {
		return zero, nil, err
	}
	answer, err := c.commands.PrepareCommand(ctx, v.PrepareCommandRequest_builder{Procedure: c.procedure, Operation: c.operation, Request: data}.Build())
	if err != nil {
		return zero, nil, c.unanswered(err)
	}
	contract := answer.GetContract()
	if contract.GetSource() == "" || contract.GetEpoch() == "" || contract.GetTargetRules() == "" || contract.GetOperation() != c.operation {
		return zero, nil, connect.Errorf(connect.CodeFailedPrecondition, "the server's contract is not for %s; the command was not sent", c.operation)
	}
	request, err = prepared(request, c.commandID, contract, c.setCommandID)
	return request, contract, err
}

// unanswered explains the error of a question.
func (c *CommandClient[C, R]) unanswered(err error) error {
	err = decision.Undecided(err)
	if connect.CodeOf(err) == connect.CodeUnimplemented {
		return connect.Errorf(connect.CodeUnimplemented, "the server does not serve urdr.v1.CommandService for %s, so the command was not sent", c.operation).WithCause(err)
	}
	return err
}

// Execute sends the request, and prepares it first if it is not. Without an
// error the server accepted the command. DecisionOf tells whether an error is
// the recorded rejection. After any other error, send the same prepared
// request again, or look it up.
func (c *CommandClient[C, R]) Execute(ctx context.Context, request C) (R, error) {
	var zero R
	request, err := c.Prepare(ctx, request)
	if err != nil {
		return zero, err
	}
	response, err := c.call(ctx, request)
	if err != nil {
		return zero, answered(request, err)
	}
	d := decision.In(response)
	if !decision.Matches(d, decision.Resend(request)) || d.GetOutcome() != v.Decision_OUTCOME_ACCEPTED {
		return zero, connect.Errorf(connect.CodeUnknown, "the response of %s has no decision of this request; the outcome is unknown", c.operation)
	}
	return response, nil
}

// Lookup returns the recorded decision of a prepared request, or nil when the
// server confirms that there is none. It asks the CommandService and never
// sends the command. It takes the same permission. A missing decision is the
// error ReasonOutcomeUnknown for a request from before a restore of the
// server's database, and ReasonResendExpired once the server may have
// forgotten it.
func (c *CommandClient[C, R]) Lookup(ctx context.Context, request C) (*v.Decision, error) {
	if fixed, err := isPrepared(request); err != nil {
		return nil, err
	} else if !fixed {
		return nil, connect.NewError(connect.CodeInvalidArgument, "only a prepared request can be looked up")
	}
	data, err := proto.Marshal(request)
	if err != nil {
		return nil, err
	}
	answer, err := c.commands.LookupCommand(ctx, v.LookupCommandRequest_builder{Procedure: c.procedure, Operation: c.operation, Request: data}.Build())
	if err != nil {
		return nil, c.unanswered(err)
	}
	r := decision.Resend(request)
	if d := answer.GetDecision(); decision.Matches(d, r) {
		return d, nil
	}
	if u := answer.GetUndecided(); u.GetSource() == r.GetSource() && u.GetEpoch() == r.GetEpoch() && u.GetOperation() == r.GetOperation() && u.GetCommandId() == r.GetCommandId() {
		return nil, nil
	}
	return nil, connect.Errorf(connect.CodeUnknown, "the server did not answer for this %s; the outcome is unknown", c.operation)
}

// answered marks an error as a recorded rejection only if the server's record
// is of this request.
func answered(request proto.Message, err error) error {
	ce := new(connect.Error)
	d := decision.Claimed(err)
	if errors.As(err, &ce) && decision.Matches(d, decision.Resend(request)) && d.GetOutcome() == v.Decision_OUTCOME_REJECTED {
		return decision.Recorded(ce, d)
	}
	return decision.Undecided(err)
}
