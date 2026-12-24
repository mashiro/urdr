package urdr

import (
	"context"
	"strings"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// Reason tells apart the errors of urdr that share a Connect code. It crosses
// an RPC. None of these errors is a decision (DecisionOf).
type Reason string

const (
	// ReasonCommandIDReused is of a command ID that belongs to another
	// command on the stream.
	ReasonCommandIDReused Reason = cellatomic.IDReusedReason
	// ReasonSourceMismatch is of a request that was prepared for another
	// application's database.
	ReasonSourceMismatch Reason = cellatomic.SourceMismatchReason
	// ReasonTargetRulesChanged is of a request that was prepared when the
	// server chose the streams of a request differently (WithTargetRules).
	// The server did not decide it, but an earlier attempt may have been.
	ReasonTargetRulesChanged Reason = cellatomic.TargetRulesReason
	// ReasonOutcomeUnknown is of a request from before a restore that has no
	// outcome. The restore may have removed it. Compare the business data
	// before you issue the request as a new one.
	ReasonOutcomeUnknown Reason = cellatomic.OutcomeUnknownReason
	// ReasonOutcomeOfOtherEpoch is of a request whose outcome was committed
	// in another epoch than the one it was prepared in.
	ReasonOutcomeOfOtherEpoch Reason = cellatomic.OtherEpochReason
	// ReasonStreamDeleted is of a command on a deleted stream. Command.Lookup
	// still finds the decision of an earlier one.
	ReasonStreamDeleted Reason = cellatomic.StreamDeletedReason
	// ReasonOverloaded is of a command that found too many others waiting for
	// its stream in this process (WithMaxQueued). Try it again later.
	ReasonOverloaded Reason = cellatomic.OverloadedReason
)

// ReasonOf returns the reason that urdr gave err, or "".
func ReasonOf(err error) Reason { return Reason(cellatomic.ReasonOf(err)) }

// DecisionOf returns the committed decision that err reports: the rejection
// that a command recorded. It is false for any other error, whatever its code
// is. The command may then have been accepted, rejected or never decided. Send
// it again with the same command ID, or look it up (Command.Lookup).
//
// An error of an RPC proves a decision only when it comes from a
// CommandClient, which compares it with the request.
func DecisionOf(err error) (*v.Decision, bool) { return decision.Of(err) }

// WithTargetRules names how the command derives its streams from a request.
// Change the name whenever a request that was already sent could now reach
// another stream. A request that was prepared under another name is refused
// instead of being decided on another stream. The generated bindings name the
// request's stream fields, and the stream types and WithNewID count too, so
// only a command with a function of its own needs this option.
func WithTargetRules[C proto.Message](rules string) CommandOption[C] {
	if rules == "" {
		panic("urdr: WithTargetRules needs a name")
	}
	return func(o *CommandOptions[C]) { o.targetRules = append(o.targetRules, rules) }
}

// targetRules describes how the streams of a command follow from its request.
func targetRules(types []string, newID [2]func() string, named []string) string {
	var b strings.Builder
	b.WriteString("1")
	for i, typ := range types {
		b.WriteString("/" + typ)
		if newID[i] != nil {
			b.WriteString("+new")
		}
	}
	for _, rules := range named {
		b.WriteString("/" + rules)
	}
	return b.String()
}

// attempt is what one run of a command holds fixed.
type attempt struct {
	refs []store.StreamRef
	key  string
	hash []byte
	// id is the Cell's identity when the run started. The run commits in that
	// epoch or not at all.
	id *v.IdentityResponse
	// epoch is the epoch of the request's first attempt, or "" when the
	// request does not say.
	epoch string
	// queryOnly is set for a request of an earlier epoch, and lookup for one
	// that asks only for its Decision.
	queryOnly, lookup bool
	// uncertain is set when a commit of this run may have gone through.
	uncertain bool
}

func (a attempt) ephemeral() bool { return len(a.hash) == 0 }

// identity returns the Cell's source and epoch, as this App last read them.
func (a *App) identity(ctx context.Context) (*v.IdentityResponse, error) {
	if id := a.cellIdentity.Load(); id != nil {
		return id, nil
	}
	return a.readIdentity(ctx)
}

func (a *App) readIdentity(ctx context.Context) (*v.IdentityResponse, error) {
	for n := 1; ; n++ {
		id, err := a.cell.Identity(ctx, &v.IdentityRequest{})
		if err == nil {
			a.cellIdentity.Store(id)
			return id, nil
		}
		if connect.CodeOf(err) != connect.CodeUnavailable || n >= a.engine.MaxAttempts || !remoteRetry(ctx, n) {
			if _, ok := engine.ContextCode(err); ok {
				err = queryFailure(err)
			}
			return nil, err
		}
	}
}

func refusal(code connect.Code, reason Reason, format string, args ...any) *connect.Error {
	return cellatomic.WithReason(connect.Errorf(code, format, args...), string(reason))
}

func outcomeUnknown() error {
	return refusal(connect.CodeFailedPrecondition, ReasonOutcomeUnknown, "the outcome of the command is unknown because the database was restored since its first attempt")
}

// begin fixes the run of a command, and compares the request with its Resend.
func (c *Command[S, C]) begin(ctx context.Context, cmd C, refs []store.StreamRef, key string, hash []byte) (attempt, error) {
	run := attempt{refs: refs, key: key, hash: hash}
	var err error
	if run.id, err = c.app.identity(ctx); err != nil {
		return run, err
	}
	r := decision.Resend(cmd)
	if r == nil {
		return run, nil
	}
	if c.commandID == nil || c.commandID(cmd) == "" || key != appKey(c.commandID(cmd)) {
		return run, connect.NewError(connect.CodeInvalidArgument, "a resend belongs to a request with a command id")
	}
	if r.GetSource() == "" || r.GetEpoch() == "" || r.GetOperation() == "" || r.GetTargetRules() == "" || r.GetCommandId() == "" {
		return run, c.contractError(run.id)
	}
	if r.GetOperation() != c.name || r.GetCommandId() != c.commandID(cmd) || len(r.GetInputDigest()) > 0 && string(r.GetInputDigest()) != string(hash) {
		return run, connect.NewError(connect.CodeInvalidArgument, "the resend belongs to another request, or this server does not know all of its fields")
	}
	if r.GetSource() != run.id.GetSource() {
		return run, refusal(connect.CodeFailedPrecondition, ReasonSourceMismatch, "the request was prepared for another application")
	}
	if r.GetTargetRules() != c.rules {
		return run, refusal(connect.CodeFailedPrecondition, ReasonTargetRulesChanged, "the request was prepared for the target rules %q and this server has %q", r.GetTargetRules(), c.rules)
	}
	run.epoch, run.lookup = r.GetEpoch(), r.GetLookupOnly()
	if run.epoch != run.id.GetEpoch() {
		// This App may not know yet that the database was restored.
		if run.id, err = c.app.readIdentity(ctx); err != nil {
			return run, err
		}
		run.queryOnly = run.epoch != run.id.GetEpoch()
	}
	return run, nil
}

func (c *Command[S, C]) contract(id *v.IdentityResponse) *v.CommandContract {
	return v.CommandContract_builder{
		Source: id.GetSource(), Epoch: id.GetEpoch(), Operation: c.name, TargetRules: c.rules, OutcomeRetention: id.GetOutcomeRetention(),
	}.Build()
}

// contractError answers a request that asks what to put in its Resend.
func (c *Command[S, C]) contractError(id *v.IdentityResponse) error {
	err := cellatomic.WithReason(connect.NewError(connect.CodeFailedPrecondition, "fill in the request's resend from this error's contract"), cellatomic.ContractReason)
	return decision.WithContract(err, c.contract(id))
}

// find looks up the recorded outcome of a run, or returns nil.
func (c *Command[S, C]) find(ctx context.Context, run attempt) (*v.CommitAtomicResponse, error) {
	for n := 1; ; n++ {
		out, err := c.findOnce(ctx, run)
		if connect.CodeOf(err) != connect.CodeUnavailable || n >= c.app.engine.MaxAttempts || !remoteRetry(ctx, n) {
			return out, c.cellError(err)
		}
	}
}

func (c *Command[S, C]) findOnce(ctx context.Context, run attempt) (*v.CommitAtomicResponse, error) {
	if len(run.refs) == 2 {
		found, err := c.app.cell.LookupAtomic(ctx, v.LookupAtomicRequest_builder{
			First: c.lookupRequest(run), SecondStreamType: run.refs[1].Type, SecondStreamId: run.refs[1].ID,
		}.Build())
		return found.GetOutcome(), err
	}
	found, err := c.app.cell.LookupDecision(ctx, c.lookupRequest(run))
	return cellatomic.Single(found.GetOutcome()), err
}

func (c *Command[S, C]) lookupRequest(run attempt) *v.LookupDecisionRequest {
	return v.LookupDecisionRequest_builder{
		StreamType: run.refs[0].Type, StreamId: run.refs[0].ID, Command: c.name, CommandId: run.key,
		Payload: run.hash, EphemeralOutcome: run.ephemeral(), Source: run.id.GetSource(), Epoch: run.epoch,
	}.Build()
}

// cellError explains an error of the Cell about a command.
func (c *Command[S, C]) cellError(err error) error {
	switch cellatomic.ReasonOf(err) {
	case cellatomic.EpochEndedReason:
		c.app.cellIdentity.Store(nil)
		return outcomeUnknown()
	case cellatomic.IDReusedReason, cellatomic.StreamDeletedReason:
		return decision.Refused(engine.Rejection(err))
	default:
		return err
	}
}

// query answers a run that must not decide.
func (c *Command[S, C]) query(ctx context.Context, run attempt, observation *commandTrace) (Result[S], error) {
	out, err := c.find(ctx, run)
	if err != nil {
		return Result[S]{}, err
	}
	if out == nil {
		if run.queryOnly {
			return Result[S]{}, outcomeUnknown()
		}
		observation.missing = true
		return Result[S]{}, nil
	}
	if !run.lookup {
		var empty S
		return c.remoteResult(ctx, run, out, empty, 0, observation)
	}
	if err := run.adopts(out.GetEpoch()); err != nil {
		return Result[S]{}, err
	}
	observation.replayed, observation.version = true, out.GetVersions()[0]
	var none S
	res := result(run.refs, out.GetVersions(), "", none)
	res.Decision = c.decision(run, out)
	return res, nil
}

// recovered ends a run whose commit was refused because the database was
// restored. Only an outcome of an earlier commit can answer it.
func (c *Command[S, C]) recovered(ctx context.Context, run attempt, observation *commandTrace) (Result[S], error) {
	c.app.cellIdentity.Store(nil)
	if run.epoch == "" && !run.uncertain {
		// Nothing was committed, and the request names no epoch.
		return Result[S]{}, connect.NewError(connect.CodeUnavailable, "the database was restored; send the command again")
	}
	if run.epoch == "" {
		run.epoch = run.id.GetEpoch()
	}
	run.queryOnly = true
	return c.query(ctx, run, observation)
}

// adopts refuses the outcome of another epoch than the request's first one.
func (a attempt) adopts(epoch string) error {
	if a.epoch != "" && epoch != a.epoch {
		return refusal(connect.CodeFailedPrecondition, ReasonOutcomeOfOtherEpoch, "the command was decided in another epoch of the database than the request names")
	}
	return nil
}

// decision describes the outcome that the Cell recorded for a run.
func (c *Command[S, C]) decision(run attempt, out *v.CommitAtomicResponse) *v.Decision {
	outcome := v.Decision_OUTCOME_ACCEPTED
	if len(out.GetRejection()) > 0 {
		outcome = v.Decision_OUTCOME_REJECTED
	}
	d := v.Decision_builder{
		Source: run.id.GetSource(), Epoch: out.GetEpoch(), StreamType: run.refs[0].Type, StreamId: run.refs[0].ID,
		Operation: c.name, InputDigest: run.hash, Outcome: outcome, Versions: out.GetVersions(),
	}
	if !run.ephemeral() {
		d.CommandId = strings.TrimPrefix(run.key, appKey(""))
	}
	return d.Build()
}

// Prepare returns a copy of cmd to save before it is first sent, and to pass
// to Execute as often as needed. It has a command ID, a new one if cmd has
// none, and its Resend names the database, its epoch and how the command
// chooses its streams now. Execute then never decides the request twice, on
// other streams or again after a restore. It returns a request that is
// prepared already as it is.
func (c *Command[S, C]) Prepare(ctx context.Context, cmd C) (C, error) {
	var zero C
	if c.commandID == nil || !decision.HasResend(cmd.ProtoReflect().Descriptor()) {
		return zero, connect.Errorf(connect.CodeUnimplemented, "%s needs a command id and a urdr.v1.Resend field to be prepared", c.name)
	}
	if decision.Resend(cmd).GetSource() != "" {
		return proto.CloneOf(cmd), nil
	}
	id, err := c.app.identity(ctx)
	if err != nil {
		return zero, err
	}
	return prepared(cmd, c.contract(id), c.commandID, c.setCommandID)
}

// prepared returns a copy of the request with a command ID, and a Resend under
// the contract.
func prepared[C proto.Message](request C, contract *v.CommandContract, commandID func(C) string, setCommandID func(C, string)) (C, error) {
	request = proto.CloneOf(request)
	if commandID(request) == "" {
		setCommandID(request, NewID())
	}
	digest, err := decision.Digest(request, setCommandID)
	if err != nil {
		return request, err
	}
	decision.SetResend(request, v.Resend_builder{
		Source: contract.GetSource(), Epoch: contract.GetEpoch(), Operation: contract.GetOperation(), TargetRules: contract.GetTargetRules(),
		CommandId: commandID(request), InputDigest: digest,
	}.Build())
	return request, nil
}

// Lookup returns the recorded decision of a prepared request (Prepare) without
// deciding it, or nil when there is none. The caller must be allowed to run
// the command. It also finds the decision of a command whose stream was
// deleted since. For a request from before a restore, a missing decision is
// the error ReasonOutcomeUnknown.
func (c *Command[S, C]) Lookup(ctx context.Context, cmd C) (*v.Decision, error) {
	ask, err := lookupOf(cmd)
	if err != nil {
		return nil, err
	}
	res, err := c.Execute(ctx, ask)
	return res.Decision, err
}

// lookupOf returns a prepared request that asks only for its Decision.
func lookupOf[C proto.Message](request C) (C, error) {
	r := decision.Resend(request)
	if r.GetSource() == "" {
		return request, connect.NewError(connect.CodeInvalidArgument, "only a prepared request can be looked up")
	}
	request, r = proto.CloneOf(request), proto.CloneOf(r)
	r.SetLookupOnly(true)
	decision.SetResend(request, r)
	return request, nil
}

// unprepared refuses a request with a Resend where urdr gives the command its
// ID, such as in a reaction.
func unprepared(cmd proto.Message) error {
	if decision.Resend(cmd) != nil {
		return connect.NewError(connect.CodeInvalidArgument, "a prepared request is for Execute, not for a command that urdr names")
	}
	return nil
}

// vetted keeps the Decision that a served error carries only if this process
// confirmed it. An application may return an error that it got elsewhere.
func vetted(next connect.ServerFunc) connect.ServerFunc {
	return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
		return decision.Vetted(next(ctx, spec, stream))
	}
}
