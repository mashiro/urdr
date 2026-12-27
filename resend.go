package urdr

import (
	"context"
	"strings"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// Reason tells apart the errors of urdr that share a Connect code. It crosses
// an RPC. None of these errors is a decision (DecisionOf).
type Reason string

const (
	// ReasonCommandIDReused is of a command ID that belongs to another
	// command on the stream. Something was decided under the ID. That may have
	// been this request with another input, so do not send it under a new ID
	// before you know what it was.
	ReasonCommandIDReused Reason = cellatomic.IDReusedReason
	// ReasonSourceMismatch is of a request that was prepared for another
	// application's database, or of a server whose Cell was replaced by that
	// of another application. Such a server refuses every command until it is
	// restarted.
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
	// ReasonResendExpired is of a prepared request without an outcome that no
	// server of the application decides any more, because they forget outcomes
	// and may have forgotten this one. Compare the business data before you
	// issue the request as a new one.
	ReasonResendExpired Reason = cellatomic.ResendExpiredReason
	// ReasonResendUndecided is of a prepared request without an outcome whose
	// time ended just now by the clock of this server and maybe not yet by
	// another one, or that an earlier attempt may still be deciding. It does not
	// say that no earlier attempt was decided. Send the same request again
	// later, and do not issue it as a new one.
	ReasonResendUndecided Reason = cellatomic.ResendUndecidedReason
	// ReasonRequestChanged is of a prepared request that is not the same any
	// more when it reaches the command, for example because an interceptor
	// filled in a field. It was not decided. Derive such values in the
	// command from its context, or set them before the request is prepared.
	ReasonRequestChanged Reason = cellatomic.RequestChangedReason
	// ReasonStreamDeleted is of a command on a deleted stream. Command.Lookup
	// still finds the decision of an earlier one.
	ReasonStreamDeleted Reason = cellatomic.StreamDeletedReason
	// ReasonOverloaded is of a command that found too many others waiting for
	// its stream in this process (WithMaxQueued). Try it again later.
	ReasonOverloaded Reason = cellatomic.OverloadedReason
	// ReasonEventUnknown is of a command that this release did not decide, because
	// it does not know a stored event that the decision depends on. A later release
	// has stored it (Ignorable). Send the same request to a process of that release,
	// as the generated client does. If the request has a command ID, an earlier
	// attempt may have been decided, and that process then answers with its outcome.
	ReasonEventUnknown Reason = cellatomic.EventUnknownReason
	// ReasonEventKnownNowhere is ReasonEventUnknown when no process runs that knows the
	// event, such as after a return to the former release. Do not look for another
	// process. Send the same request again once a release runs that has the event.
	ReasonEventKnownNowhere Reason = cellatomic.EventKnownNowhereReason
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
// only a command with a function of its own needs this option. Binding such a
// command panics without it when its request has a urdr.v1.Resend, and it
// cannot be scheduled.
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
	// queryOnly is set for a request of an earlier epoch.
	queryOnly bool
	// reconcileErased is exclusive to Lookup, which never replays a response.
	reconcileErased bool
	// prepared is set for a request with a Resend, and decideBefore is the
	// time in it.
	prepared     bool
	decideBefore *timestamppb.Timestamp
	// firing is set for the command of a committed firing.
	firing bool
	// effect is set for a command that an Action sends. key is then the ID of the
	// effect, whose outcome can be of another command.
	effect *v.EffectSource
	// uncertain is set when a commit of this run may have gone through.
	uncertain bool
}

// maybeDecided is for a command without an ID after a commit that may have gone
// through. Some errors say that a process did not decide the command and that it can
// be sent again. It could then be decided twice.
func maybeDecided(err error) error {
	if !isEventUnknown(err) && !emission.IsRefused(err) && !cellatomic.HasReason(err, cellatomic.OverloadedReason) {
		return err
	}
	return connect.Errorf(connect.CodeUnknown, "the outcome of the command is unknown: an earlier attempt may have been committed, and the next one failed: %v", err)
}

func (a attempt) ephemeral() bool { return len(a.hash) == 0 }

// identity returns the Cell's source and epoch, as this App last read them.
func (a *App) identity(ctx context.Context) (*v.IdentityResponse, error) {
	if id := a.cellIdentity.Load(); id != nil {
		return id, nil
	}
	return a.readIdentity(ctx)
}

// readIdentity asks the Cell again. A restore starts another epoch of the same
// source. Another source is another application's log, which this App never
// moves to.
func (a *App) readIdentity(ctx context.Context) (*v.IdentityResponse, error) {
	for n := 1; ; n++ {
		id, err := a.cell.Identity(ctx, &v.IdentityRequest{})
		if err == nil {
			if err := a.sameSource(id.GetSource()); err != nil {
				return nil, err
			}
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

// sameSource checks the source the App opened.
func (a *App) sameSource(source string) error {
	if a.source == source {
		return nil
	}
	return replacedCell()
}

func replacedCell() error {
	return refusal(connect.CodeFailedPrecondition, ReasonSourceMismatch, "the server's Cell now holds the log of another application; check which Cell the process connects to and restart it")
}

func refusal(code connect.Code, reason Reason, format string, args ...any) *connect.Error {
	return cellatomic.WithReason(connect.Errorf(code, format, args...), string(reason))
}

func outcomeUnknown() error {
	return refusal(connect.CodeFailedPrecondition, ReasonOutcomeUnknown, "the outcome of the command is unknown because the database was restored since its first attempt")
}

// begin fixes the run of a command, and compares the request with its Resend.
func (c *Command[S, C]) begin(ctx context.Context, cmd C, run attempt) (attempt, error) {
	var err error
	if run.id, err = c.app.identity(ctx); err != nil {
		return run, err
	}
	r := decision.Resend(cmd)
	if err := c.carried(ctx, r); err != nil {
		return run, err
	}
	if r == nil {
		return run, nil
	}
	if c.commandID == nil || c.commandID(cmd) == "" || run.key != appKey(c.commandID(cmd)) {
		return run, connect.NewError(connect.CodeInvalidArgument, "a resend belongs to a request with a command id")
	}
	if err := complete(r); err != nil {
		return run, err
	}
	if r.GetOperation() != c.name || r.GetCommandId() != c.commandID(cmd) || len(r.GetInputDigest()) > 0 && string(r.GetInputDigest()) != string(run.hash) {
		return run, requestChanged(c.name)
	}
	if r.GetSource() != run.id.GetSource() {
		return run, refusal(connect.CodeFailedPrecondition, ReasonSourceMismatch, "the request was prepared for another application")
	}
	if r.GetTargetRules() != c.rules {
		return run, refusal(connect.CodeFailedPrecondition, ReasonTargetRulesChanged, "the request was prepared for the target rules %q and this server has %q", r.GetTargetRules(), c.rules)
	}
	run.epoch, run.prepared, run.decideBefore = r.GetEpoch(), true, r.GetDecideBefore()
	if run.epoch != run.id.GetEpoch() {
		// This App may not know yet that the database was restored.
		if run.id, err = c.app.readIdentity(ctx); err != nil {
			return run, err
		}
		run.queryOnly = run.epoch != run.id.GetEpoch()
	}
	return run, nil
}

// carried compares the Resend with how the request reached the process. A
// request that the CommandService executes must reach its command as it was
// prepared, so its handler cannot execute another request of the same kind. In
// a call of the command's own RPC, a prepared request is either one that the
// handler prepared, or came with the call. plainCall refuses the latter, so
// without it nothing tells them apart.
func (c *Command[S, C]) carried(ctx context.Context, r *v.Resend) error {
	if sent, ok := ctx.Value(executingKey{}).(*v.Resend); ok {
		if sent.GetOperation() == c.name && !proto.Equal(sent, r) {
			return requestChanged(c.name)
		}
		return nil
	}
	if r == nil {
		return nil
	}
	info, ok := connect.CallInfoForServerContext(ctx)
	if !ok {
		return nil
	}
	if in := inputOf(info.Spec); in != nil && string(in.FullName()) == c.name && !guarded(ctx, info) {
		return connect.Errorf(connect.CodeInvalidArgument, "a prepared %s in a call of %s: it goes to urdr.v1.CommandService.ExecuteCommand, with the generated client. If the handler prepared it, the server needs CommandService.Interceptor", c.name, info.Spec.Procedure)
	}
	return nil
}

func inputOf(spec connect.Spec) protoreflect.MessageDescriptor {
	if method, ok := spec.Schema.(protoreflect.MethodDescriptor); ok {
		return method.Input()
	}
	return nil
}

func requestChanged(operation string) error {
	return refusal(connect.CodeInvalidArgument, ReasonRequestChanged,
		"%s is not the request that was prepared: an interceptor or its handler changed it, dropped its resend or executed another request of this kind, or this server does not know all of its fields", operation)
}

func (c *Command[S, C]) contract(id *v.IdentityResponse) *v.CommandContract {
	return v.CommandContract_builder{
		Source: id.GetSource(), Epoch: id.GetEpoch(), Operation: c.name, TargetRules: c.rules, OutcomeRetention: id.GetOutcomeRetention(), DecideBefore: id.GetDecideBefore(),
	}.Build()
}

// complete refuses a Resend that does not fix everything, or that asks for
// something that this server does not know.
func complete(r *v.Resend) error {
	if r.GetSource() == "" || r.GetEpoch() == "" || r.GetOperation() == "" || r.GetTargetRules() == "" || r.GetCommandId() == "" {
		return connect.NewError(connect.CodeInvalidArgument, "the request has an incomplete resend; prepare it with urdr.v1.CommandService")
	}
	if len(r.ProtoReflect().GetUnknown()) > 0 {
		return connect.NewError(connect.CodeInvalidArgument, "the request has a resend with fields that this server does not know")
	}
	return nil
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
		if err == nil {
			err = run.answered(found.HasOutcome(), found.GetUndecidedCommandId())
		}
		return found.GetOutcome(), err
	}
	found, err := c.app.cell.LookupDecision(ctx, c.lookupRequest(run))
	if err == nil {
		err = run.answered(found.HasOutcome(), found.GetUndecidedCommandId())
	}
	return cellatomic.Single(found.GetOutcome()), err
}

// answered refuses the answer of a Cell that has no outcome of a prepared
// request and does not say that it checked it. Such a Cell server may have
// forgotten the outcome, or another one may be deciding the request.
func (a attempt) answered(found bool, undecided string) error {
	if !a.prepared || found || undecided == a.key {
		return nil
	}
	return connect.NewError(connect.CodeUnavailable, "the Cell server does not check prepared requests, so the outcome is unknown; update it")
}

func (c *Command[S, C]) lookupRequest(run attempt) *v.LookupDecisionRequest {
	return v.LookupDecisionRequest_builder{
		StreamType: run.refs[0].Type, StreamId: run.refs[0].ID, Command: c.name, CommandId: run.key,
		ReconcileErased: run.reconcileErased, Payload: run.hash, EphemeralOutcome: run.ephemeral(), Source: run.id.GetSource(), Epoch: run.epoch, DecideBefore: run.decideBefore, Prepared: run.prepared, Effect: run.effect,
	}.Build()
}

// cellError explains an error of the Cell about a command.
func (c *Command[S, C]) cellError(err error) error {
	switch cellatomic.ReasonOf(err) {
	case cellatomic.EpochEndedReason:
		c.app.cellIdentity.Store(nil)
		return outcomeUnknown()
	case cellatomic.SourceMismatchReason:
		return replacedCell()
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
		return Result[S]{}, outcomeUnknown()
	}
	var empty S
	return c.remoteResult(ctx, run, out, empty, 0, observation)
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
	return c.proof(run, out.GetEpoch(), out.GetVersions(), len(out.GetRejection()) > 0)
}

func (c *Command[S, C]) proof(run attempt, epoch string, versions []uint64, rejected bool) *v.Decision {
	outcome := v.Decision_OUTCOME_ACCEPTED
	if rejected {
		outcome = v.Decision_OUTCOME_REJECTED
	}
	d := v.Decision_builder{
		Source: run.id.GetSource(), Epoch: epoch, StreamType: run.refs[0].Type, StreamId: run.refs[0].ID,
		Operation: c.name, InputDigest: run.hash, Outcome: outcome, Versions: versions,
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
	if err := c.preparable(); err != nil {
		return zero, err
	}
	if fixed, err := isPrepared(cmd); err != nil || fixed {
		return proto.CloneOf(cmd), err
	}
	id, err := c.app.readIdentity(ctx)
	if err != nil {
		return zero, err
	}
	return prepared(withCommandID(cmd, c.commandID, c.setCommandID), c.commandID, c.contract(id), c.setCommandID)
}

func (c *Command[S, C]) preparable() error {
	var zero C
	if c.commandID == nil || !decision.HasResend(zero.ProtoReflect().Descriptor()) {
		return connect.Errorf(connect.CodeUnimplemented, "%s needs a command id and a urdr.v1.Resend field to be prepared", c.name)
	}
	return nil
}

// isPrepared reports whether a request has its Resend. One with a part of it
// may have been sent, so it is not prepared again.
func isPrepared(request proto.Message) (bool, error) {
	r := decision.Resend(request)
	if r == nil {
		return false, nil
	}
	return true, complete(r)
}

// withCommandID returns a copy of the request with a command ID.
func withCommandID[C proto.Message](request C, commandID func(C) string, setCommandID func(C, string)) C {
	request = proto.CloneOf(request)
	if commandID(request) == "" {
		setCommandID(request, NewID())
	}
	return request
}

// prepared fills in the Resend of a request that has a command ID.
func prepared[C proto.Message](request C, commandID func(C) string, contract *v.CommandContract, setCommandID func(C, string)) (C, error) {
	digest, err := decision.Digest(request, setCommandID)
	if err != nil {
		return request, err
	}
	decision.SetResend(request, v.Resend_builder{
		Source: contract.GetSource(), Epoch: contract.GetEpoch(), Operation: contract.GetOperation(), TargetRules: contract.GetTargetRules(),
		CommandId: commandID(request), InputDigest: digest, DecideBefore: contract.GetDecideBefore(),
	}.Build())
	return request, nil
}

// Lookup returns the recorded decision of a prepared request (Prepare) without
// deciding it, or nil when there is none. The caller must be allowed to run
// the command. It also finds the decision of a command whose stream was
// deleted since. A missing decision is the error ReasonOutcomeUnknown for a
// request from before a restore, and ReasonResendUndecided or then
// ReasonResendExpired once the server may have forgotten it.
func (c *Command[S, C]) Lookup(ctx context.Context, cmd C) (found *v.Decision, err error) {
	if fixed, err := isPrepared(cmd); err != nil {
		return nil, err
	} else if !fixed {
		return nil, connect.NewError(connect.CodeInvalidArgument, "only a prepared request can be looked up")
	}
	err = c.ask(ctx, cmd, func(ctx context.Context, refs []store.StreamRef, key string, observation *commandTrace) error {
		hash, err := c.requestHash(cmd, key)
		if err != nil {
			return err
		}
		run, err := c.begin(ctx, cmd, attempt{refs: refs, key: key, hash: hash})
		if err != nil {
			return err
		}
		run.reconcileErased = true
		out, err := c.find(ctx, run)
		if p := cellatomic.ErasedProof(err); p != nil && len(p.GetVersions()) == len(run.refs) {
			if err := run.adopts(p.GetEpoch()); err != nil {
				return err
			}
			observation.replayed, observation.version = true, p.GetVersions()[0]
			found = c.proof(run, p.GetEpoch(), p.GetVersions(), p.GetRejected())
			return nil
		}
		if err != nil {
			return err
		}
		if out == nil {
			observation.missing = true
			if run.queryOnly {
				return outcomeUnknown()
			}
			return nil
		}
		if err := run.adopts(out.GetEpoch()); err != nil {
			return err
		}
		observation.replayed, observation.version = true, out.GetVersions()[0]
		found = c.decision(run, out)
		return nil
	})
	return found, err
}

// contractOf returns what the Resend of a new request must hold.
func (c *Command[S, C]) contractOf(ctx context.Context, cmd C) (contract *v.CommandContract, err error) {
	if err := c.preparable(); err != nil {
		return nil, err
	}
	err = c.ask(ctx, cmd, func(ctx context.Context, _ []store.StreamRef, _ string, observation *commandTrace) error {
		observation.preparing = true
		id, err := c.app.readIdentity(ctx)
		if err == nil {
			contract = c.contract(id)
		}
		return err
	})
	return contract, err
}

// ask answers a question about a command, for a caller that may run it. It
// never decides the command.
func (c *Command[S, C]) ask(ctx context.Context, cmd C, answer func(ctx context.Context, refs []store.StreamRef, key string, observation *commandTrace) error) (err error) {
	if c.commandID == nil || c.commandID(cmd) == "" {
		return connect.NewError(connect.CodeInvalidArgument, "the request needs a command id")
	}
	key := appKey(c.commandID(cmd))
	refs, err := c.named(cmd, key)
	if err != nil {
		return err
	}
	ctx = deciding(ctx, refs)
	ctx, observation := c.app.telemetry.startCommand(ctx, c.name, refs[0])
	defer func() {
		if _, ok := engine.ContextCode(err); ok {
			err = queryFailure(err)
		}
		observation.end(ctx, err)
	}()
	if err := c.authorized(ctx, cmd); err != nil {
		observation.denied = true
		return err
	}
	if len(refs) == 2 && refs[0] == refs[1] {
		return connect.Errorf(connect.CodeInvalidArgument, "the command names %s twice", refs[0])
	}
	return answer(ctx, refs, key, &observation)
}

// unprepared refuses a request with a Resend where urdr gives the command its
// ID, such as in an Action.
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
