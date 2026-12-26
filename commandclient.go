package urdr

import (
	"context"
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/decision"
)

// CommandClient calls one command RPC so that a request can be sent again
// without running it twice or on other streams. The generated
// New<Service><RPC>Client makes one from the client of the server's
// urdr.v1.CommandService.
//
// It never sends a prepared request to the command's own RPC, which an older
// server has too and would run without looking at what was prepared. A server
// without the CommandService answers Unimplemented and decides nothing. Every
// call then looks for another server for up to three seconds.
//
// A request is prepared for the server's contract: the database, its epoch, how
// the server chooses streams and how long it remembers outcomes. By default
// the client asks for it before each new request, which takes one more round
// trip. With WithContract it asks once, such as when the process starts.
//
// To send a request again in a later call or another process, save what
// Prepare or PrepareFixed returns before the first Execute.
type CommandClient[C, R proto.Message] struct {
	procedure    string
	operation    string
	commands     urdrv1connect.CommandServiceClient
	commandID    func(C) string
	setCommandID func(C, string)
	fixed        *v.CommandContract
}

// NewCommandClient wraps the CommandService of a server for one RPC, and the
// accessors of the request's command ID. procedure is the RPC's path, such as
// /cart.v1.CartService/AddItem. The request must have a field for a
// urdr.v1.Resend and the response one for a urdr.v1.Decision. In the server's
// process, commands is a CommandService.
func NewCommandClient[C, R proto.Message](procedure string, commands urdrv1connect.CommandServiceClient, commandID func(C) string, setCommandID func(C, string)) *CommandClient[C, R] {
	if procedure == "" || commands == nil || commandID == nil || setCommandID == nil {
		panic("urdr: a command client needs a procedure, a command service and the accessors of its command id")
	}
	var request C
	var response R
	in, out := request.ProtoReflect().Descriptor(), response.ProtoReflect().Descriptor()
	if !decision.HasResend(in) || !decision.HasDecision(out) {
		panic(fmt.Sprintf("urdr: a command client needs a urdr.v1.Resend in %s and a urdr.v1.Decision in %s", in.FullName(), out.FullName()))
	}
	return &CommandClient[C, R]{procedure: procedure, operation: string(in.FullName()), commands: commands, commandID: commandID, setCommandID: setCommandID}
}

// Contract asks the server for the contract that requests are prepared for now.
// It is the same for every request of the RPC. The caller must be allowed to
// run request, which is not sent to be decided.
func (c *CommandClient[C, R]) Contract(ctx context.Context, request C) (*v.CommandContract, error) {
	request = withCommandID(request, c.commandID, c.setCommandID)
	decision.ClearResend(request)
	data, err := proto.Marshal(request)
	if err != nil {
		return nil, err
	}
	answer, err := served(ctx, func() (*v.PrepareCommandResponse, error) {
		return c.commands.PrepareCommand(ctx, v.PrepareCommandRequest_builder{Procedure: c.procedure, Operation: c.operation, Request: data}.Build())
	})
	if err != nil {
		return nil, c.unserved(decision.Undecided(err))
	}
	if err := c.checkContract(answer.GetContract()); err != nil {
		return nil, err
	}
	return answer.GetContract(), nil
}

func (c *CommandClient[C, R]) checkContract(contract *v.CommandContract) error {
	if contract.GetSource() == "" || contract.GetEpoch() == "" || contract.GetTargetRules() == "" || contract.GetOperation() != c.operation {
		return connect.Errorf(connect.CodeFailedPrecondition, "the contract is not for %s; no command was sent", c.operation)
	}
	return nil
}

// WithContract returns a client that prepares every request for this contract
// (Contract) without asking the server. Execute then takes one round trip for a
// new request.
//
// The client never asks for another contract. After a restore of the server's
// database, a change of its target rules, or a shorter retention of its
// outcomes (ReasonRetentionTooShort), the server refuses all requests of the
// client, also new ones, until the application makes a client with the new
// contract. That is meant: only the application knows which of its requests
// were sent before, and those must keep their contract. Waiting does not help
// new requests, whose time to be decided starts when they are made.
func (c *CommandClient[C, R]) WithContract(contract *v.CommandContract) (*CommandClient[C, R], error) {
	if err := c.checkContract(contract); err != nil {
		return nil, err
	}
	fixed := *c
	fixed.fixed = proto.CloneOf(contract)
	return &fixed, nil
}

// Prepare returns a copy of request to pass to Execute as often as needed. It
// has a command ID, a new one if request has none, and its Resend holds what
// the server must agree on. Prepare always asks the server for its contract,
// also with WithContract, and sends nothing to be decided. It returns a
// request that is prepared already as it is, whatever the server says now.
func (c *CommandClient[C, R]) Prepare(ctx context.Context, request C) (C, error) {
	var zero C
	if fixed, err := isPrepared(request); err != nil {
		return zero, err
	} else if fixed {
		return proto.CloneOf(request), nil
	}
	request = withCommandID(request, c.commandID, c.setCommandID)
	contract, err := c.Contract(ctx, request)
	if err != nil {
		return zero, err
	}
	return prepared(request, c.commandID, contract, c.setCommandID)
}

// PrepareFixed is Prepare for the contract of WithContract. It asks no server.
// Without such a contract it is FailedPrecondition.
func (c *CommandClient[C, R]) PrepareFixed(request C) (C, error) {
	var zero C
	if fixed, err := isPrepared(request); err != nil {
		return zero, err
	} else if fixed {
		return proto.CloneOf(request), nil
	}
	if c.fixed == nil {
		return zero, connect.NewError(connect.CodeFailedPrecondition, "the command client has no fixed contract (WithContract)")
	}
	return prepared(withCommandID(request, c.commandID, c.setCommandID), c.commandID, contractFrom(c.fixed, time.Now()), c.setCommandID)
}

// contractFrom returns a fixed contract for a request that is made now. A
// server that forgets outcomes decides it only for as long as it remembers
// them. It refuses a request from a clock that is too far ahead.
func contractFrom(fixed *v.CommandContract, now time.Time) *v.CommandContract {
	contract := proto.CloneOf(fixed)
	contract.ClearDecideBefore()
	if kept := contract.GetOutcomeRetention(); kept != nil {
		contract.SetDecideBefore(timestamppb.New(now.Add(kept.AsDuration())))
	}
	return contract
}

// A client looks for a server that serves the command for up to servedWithin, at
// first after servedPause.
const (
	servedWithin   = 3 * time.Second
	servedPause    = 5 * time.Millisecond
	servedMaxPause = 50 * time.Millisecond
)

// served repeats a call until it reaches a server that serves the command with
// the CommandService. During a deployment, others run beside it. They decide
// nothing.
func served[T any](ctx context.Context, call func() (T, error)) (T, error) {
	start, pause := time.Now(), servedPause
	for {
		out, err := call()
		if !isUnserved(err) || time.Since(start)+pause > servedWithin {
			return out, err
		}
		select {
		case <-ctx.Done():
			return out, err
		case <-time.After(pause):
		}
		pause = min(2*pause, servedMaxPause)
	}
}

func isUnserved(err error) bool {
	return connect.CodeOf(err) == connect.CodeUnimplemented && !decision.Rejected(err)
}

// unserved explains that a server has no CommandService.
func (c *CommandClient[C, R]) unserved(err error) error {
	if isUnserved(err) {
		return connect.Errorf(connect.CodeUnimplemented, "the server does not serve %s with urdr.v1.CommandService", c.procedure).WithCause(err)
	}
	return err
}

// Execute sends the request, and prepares it first if it is not: for the
// contract of WithContract, or else after asking the server. Without an
// error, the server accepted the command and the response carries its Decision.
// An error is a recorded rejection only if DecisionOf says so. After any other
// error, pass the same prepared request again. ReasonOf tells some of them
// apart.
func (c *CommandClient[C, R]) Execute(ctx context.Context, request C) (R, error) {
	var zero R
	var err error
	if c.fixed != nil {
		request, err = c.PrepareFixed(request)
	} else {
		request, err = c.Prepare(ctx, request)
	}
	if err != nil {
		return zero, err
	}
	return c.send(ctx, request)
}

// send executes a prepared request.
func (c *CommandClient[C, R]) send(ctx context.Context, request C) (R, error) {
	var zero R
	response, err := served(ctx, func() (R, error) {
		response, err := executePrepared[C, R](ctx, c.commands, c.procedure, request)
		if err != nil {
			err = answered(request, err)
		}
		return response, err
	})
	if err != nil {
		return zero, c.unserved(err)
	}
	if !accepts(response, request) {
		return zero, connect.Errorf(connect.CodeUnknown, "the server answered %s without its decision; the outcome is unknown", c.operation)
	}
	return response, nil
}

// Lookup returns the recorded decision of a prepared request, or nil when the
// server confirms that there is none. It never sends the command. It takes the
// same permission. A missing decision is the error ReasonOutcomeUnknown for a
// request from before a restore of the server's database, and
// ReasonResendUndecided or then ReasonResendExpired once the server may have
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
	answer, err := served(ctx, func() (*v.LookupCommandResponse, error) {
		return c.commands.LookupCommand(ctx, v.LookupCommandRequest_builder{Procedure: c.procedure, Operation: c.operation, Request: data}.Build())
	})
	if err != nil {
		return nil, c.unserved(decision.Undecided(err))
	}
	r := decision.Resend(request)
	if d := answer.GetDecision(); decision.Matches(d, r) {
		return d, nil
	}
	if answer.HasUndecided() && proto.Equal(answer.GetUndecided(), undecidedCommand(r)) {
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
