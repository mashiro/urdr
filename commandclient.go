package urdr

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/decision"
)

// CommandClient calls one command RPC so that a request can be sent again
// without running it twice or on other streams. The generated
// New<Service><RPC>Client makes one from the Connect client's method.
//
// The first request of a client asks the server which database, epoch and
// target rules a request is for. That takes one more round trip, and the
// server checks the caller's permission for it. Later requests reuse the
// answer.
//
// To send a request again in a later call or another process, save what
// Prepare returns before the first Execute.
type CommandClient[C, R proto.Message] struct {
	call         func(context.Context, C) (R, error)
	operation    string
	commandID    func(C) string
	setCommandID func(C, string)
	contract     atomic.Pointer[v.CommandContract]
}

// NewCommandClient wraps a typed RPC method and the accessors of its command
// ID. The request must have a field for a urdr.v1.Resend and the response one
// for a urdr.v1.Decision. The server must be a urdr application of this
// contract: another one would run the client's first question as a command.
func NewCommandClient[C, R proto.Message](call func(context.Context, C) (R, error), commandID func(C) string, setCommandID func(C, string)) *CommandClient[C, R] {
	if call == nil || commandID == nil || setCommandID == nil {
		panic("urdr: a command client needs a method and the accessors of its command id")
	}
	var request C
	var response R
	in, out := request.ProtoReflect().Descriptor(), response.ProtoReflect().Descriptor()
	if !decision.HasResend(in) || !decision.HasDecision(out) {
		panic(fmt.Sprintf("urdr: a command client needs a urdr.v1.Resend in %s and a urdr.v1.Decision in %s", in.FullName(), out.FullName()))
	}
	return &CommandClient[C, R]{call: call, operation: string(in.FullName()), commandID: commandID, setCommandID: setCommandID}
}

// Prepare returns a copy of request to pass to Execute as often as needed. It
// has a command ID, a new one if request has none, and its Resend holds what
// the server must agree on. It returns a request that is prepared already as
// it is.
func (c *CommandClient[C, R]) Prepare(ctx context.Context, request C) (C, error) {
	if decision.Resend(request).GetSource() != "" {
		return proto.CloneOf(request), nil
	}
	contract, err := c.learn(ctx, request)
	if err != nil {
		var zero C
		return zero, err
	}
	return prepared(request, contract, c.commandID, c.setCommandID)
}

// learn returns the server's contract, asking for it when it is not known.
func (c *CommandClient[C, R]) learn(ctx context.Context, request C) (*v.CommandContract, error) {
	if known := c.contract.Load(); known != nil {
		return known, nil
	}
	ask := proto.CloneOf(request)
	if c.commandID(ask) == "" {
		c.setCommandID(ask, NewID())
	}
	decision.SetResend(ask, new(v.Resend))
	_, err := c.call(ctx, ask)
	if err == nil {
		return nil, connect.Errorf(connect.CodeUnknown, "the server ran %s without knowing its resend; the outcome is unknown", c.operation)
	}
	contract := decision.Contract(err)
	if contract == nil {
		return nil, decision.Undecided(err)
	}
	if contract.GetSource() == "" || contract.GetEpoch() == "" || contract.GetTargetRules() == "" || contract.GetOperation() != c.operation {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "the server's contract is not for %s", c.operation).WithCause(err)
	}
	c.contract.Store(contract)
	return contract, nil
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
		return zero, c.answered(request, err)
	}
	d := decision.In(response)
	if !decision.Matches(d, decision.Resend(request)) || d.GetOutcome() != v.Decision_OUTCOME_ACCEPTED {
		return zero, connect.Errorf(connect.CodeUnknown, "the response of %s has no decision of this request; the outcome is unknown", c.operation)
	}
	return response, nil
}

// Lookup returns the recorded decision of a prepared request without sending
// the command, or nil when there is none. It takes the same permission. For a
// request from before a restore of the server's database, a missing decision
// is the error ReasonOutcomeUnknown.
func (c *CommandClient[C, R]) Lookup(ctx context.Context, request C) (*v.Decision, error) {
	ask, err := lookupOf(request)
	if err != nil {
		return nil, err
	}
	response, err := c.call(ctx, ask)
	if err != nil {
		return nil, decision.Undecided(c.answered(request, err))
	}
	d := decision.In(response)
	if d != nil && !decision.Matches(d, decision.Resend(request)) {
		return nil, connect.Errorf(connect.CodeUnknown, "the server answered with the decision of another request than this %s", c.operation)
	}
	return d, nil
}

// answered marks an error as a recorded rejection only if the server's record
// is of this request.
func (c *CommandClient[C, R]) answered(request C, err error) error {
	changed := []Reason{ReasonSourceMismatch, ReasonTargetRulesChanged, ReasonOutcomeUnknown, ReasonOutcomeOfOtherEpoch}
	if slices.Contains(changed, ReasonOf(err)) {
		// Later requests ask again. This one keeps what it was prepared for.
		c.contract.Store(nil)
	}
	ce := new(connect.Error)
	d := decision.Claimed(err)
	if errors.As(err, &ce) && decision.Matches(d, decision.Resend(request)) && d.GetOutcome() == v.Decision_OUTCOME_REJECTED {
		return decision.Recorded(ce, d)
	}
	return decision.Undecided(err)
}
