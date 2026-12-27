package urdr

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/internal/operator"
)

type deliveryGrantKey struct{}

// deliveryGrant is the current grant of the delivery that a handler runs in.
// The Cell checks it with what the handler records.
type deliveryGrant struct {
	owner             *reactor
	cell              Cell
	subscriber, epoch string
	id                func() string
	steps             sync.Map // step key to position, for cleanup after an Ack
}

// Each invocation must resolve its own sends before it acknowledges the
// event. Even an accidental nil return cannot discard a lost reply.
type actionSends struct {
	grant   *deliveryGrant
	mu      sync.Mutex
	closed  bool
	pending map[string]error
}

func (s *actionSends) begin(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return connect.NewError(connect.CodeFailedPrecondition, "the Action already returned")
	}
	if err, ok := s.pending[key]; ok && err == nil {
		return connect.NewError(connect.CodeAborted, "this effect is already running")
	}
	if s.pending == nil {
		s.pending = make(map[string]error)
	}
	s.pending[key] = nil
	return nil
}

func (s *actionSends) finish(key string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err == nil {
		delete(s.pending, key)
	} else {
		s.pending[key] = err
	}
}

func (s *actionSends) close(err error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	if err != nil {
		return err
	}
	for _, problem := range s.pending {
		if problem != nil {
			return problem
		}
		return connect.NewError(connect.CodeAborted, "the Action returned during a send")
	}
	return nil
}

// unreadStep reports whether a step failed because another release recorded it
// with another type, and the handler has not read it otherwise.
func (s *actionSends) unreadStep() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, err := range s.pending {
		if cellstate.IsStepType(err) {
			return true
		}
	}
	return false
}

// beginSend admits one send of an effect in a run of the handler. A second one
// would silently get the decision about the first. Call done with the result,
// and after an error the handler can send again.
func (a ActionContext) beginSend(id, effect, destination string) (done func(error), err error) {
	if !a.c.once(id) {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "effect %q sends a second command, to %q, for one event: name each effect, or use SendItem", effect, destination)
	}
	if err := a.sends.begin(id); err != nil {
		a.c.forget(id)
		return nil, err
	}
	return func(err error) {
		if err != nil {
			a.c.forget(id)
		}
		a.sends.finish(id, err)
	}, nil
}

// Send records a prepared request under a.Effect(name) before sending it.
// It returns the destination's decision, including a recorded rejection. On
// error, return the error from the Action so a later delivery can reconcile
// that same request. Only use a destination that enforces the prepared
// command's identity and deadline.
//
// The first recorded request is the one of the effect. A release that sends
// another one, or to another destination, gets the decision about the first. The
// same holds if a release has sent a command of this App under the name
// (Command.Send): Decision.Operation tells what was decided. A
// handler that leaves the send out has urdr finish it, as long as the App has the
// RemoteCommand.
func (c *RemoteCommand[C, R]) Send(ctx context.Context, a ActionContext, name string, req C) (*v.Decision, error) {
	return c.sendEffect(ctx, a, name, nil, req)
}

// SendItem is Send under a.ItemEffect(name, item). An empty item
// and a send without an item have different keys.
func (c *RemoteCommand[C, R]) SendItem(ctx context.Context, a ActionContext, name, item string, req C) (*v.Decision, error) {
	return c.sendEffect(ctx, a, name, &item, req)
}

func (g *deliveryGrant) record(ctx context.Context, send *v.EffectSend, after uint64, d *v.Decision) (*v.RecordEffectResponse, error) {
	result, err := g.cell.RecordEffect(ctx, v.RecordEffectRequest_builder{Subscriber: g.subscriber, GrantId: g.id(), SourceEpoch: g.epoch, Send: send, After: after, Decision: d}.Build())
	if err != nil {
		return nil, undecided(err)
	}
	if result.HasDecided() {
		if after != 0 || d != nil || result.HasRecord() || result.GetStarted() || len(result.GetDecided().GetAdopted().GetStreams()) == 0 {
			return nil, connect.NewError(connect.CodeDataLoss, "the Cell returned a different effect")
		}
		return result, nil
	}
	r := result.GetRecord()
	if !cellatomic.SameSend(r.GetSend(), send) || r.GetAttempt() == 0 ||
		result.GetStarted() && (d != nil || r.HasDecision() || r.GetAttempt() != after+1) ||
		d != nil && !proto.Equal(d, r.GetDecision()) || r.HasDecision() && !decision.Matches(r.GetDecision(), send.GetResend()) {
		return nil, connect.NewError(connect.CodeDataLoss, "the Cell returned a different effect")
	}
	if g.owner != nil && g.owner.workLedger != nil {
		if err := g.owner.saveWork(ctx, cellstate.EffectKey(send), nil, r); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func readEffect(ctx context.Context, cell Cell, s *v.EffectSend) (*v.EffectRecord, error) {
	j, err := cell.ShardOf(s.GetPosition())
	if err != nil {
		return nil, err
	}
	return effectAt(ctx, cell, j, cellstate.EffectKey(s))
}

func effectAt(ctx context.Context, cell Cell, j int, key string) (*v.EffectRecord, error) {
	out, err := cell.GetState(ctx, v.GetStateRequest_builder{Shard: int32(j), Keys: []string{key}}.Build())
	if err != nil {
		return nil, undecided(err)
	}
	return effectIn(out, key)
}

// effectIn returns the record that a read of the key found, or nil.
func effectIn(out *v.GetStateResponse, key string) (*v.EffectRecord, error) {
	if len(out.GetEntries()) != 1 || out.GetEntries()[0].GetKey() != key {
		return nil, connect.NewError(connect.CodeDataLoss, "missing effect entry")
	}
	return cellstate.ReadEffect(out.GetEntries()[0])
}

func invalidPrepared() error {
	return connect.NewError(connect.CodeDataLoss, "invalid prepared command in effect record")
}

func (c *RemoteCommand[C, R]) sendEffect(ctx context.Context, a ActionContext, name string, item *string, req C) (result *v.Decision, err error) {
	if a.c != nil && a.c.effects != nil {
		return c.testSend(ctx, a, name, item, req)
	}
	if a.sends == nil || ctx.Value(deliveryGrantKey{}) != a.sends.grant {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "a tracked send needs its Action's delivery context")
	}
	if err := cmp.Or(outsideSteps(ctx, "RemoteCommand.Send"), c.of(a.c.app)); err != nil {
		return nil, err
	}
	if !cellatomic.ValidName(name) || !req.ProtoReflect().IsValid() {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid effect name or command")
	}
	stored := a.names.effect(name)
	send := v.EffectSend_builder{Position: a.position, ProcessingId: a.processingID, Name: stored, Destination: c.name, Procedure: c.client.procedure}.Build()
	id := a.effectKey(stored, item)
	if item != nil {
		send.SetItem([]byte(*item))
	}
	done, err := a.beginSend(id, name, c.name)
	if err != nil {
		return nil, err
	}
	defer func() { done(err) }()
	g := a.sends.grant
	plain := proto.CloneOf(req)
	decision.ClearResend(plain)
	c.client.setCommandID(plain, id)
	existing, err := readEffect(ctx, g.cell, send)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		// The request that was recorded first can be decided at any time. So it
		// is the one of the effect, whatever this release sends.
		saved := existing.GetSend()
		elsewhere := remoteKey(saved) != remoteKey(send)
		if elsewhere || !c.asked(saved, plain) {
			slog.WarnContext(ctx, "urdr: a send goes on with the request that an earlier run began for the effect", "action", g.subscriber, "effect", a.names.both(stored), "destination", saved.GetDestination(), "command", saved.GetResend().GetOperation(), "position", a.position)
		}
		d, err := g.finish(ctx, saved)
		if err != nil && elsewhere {
			err = otherDestination{err}
		}
		return d, err
	}
	if err := c.prepare(ctx, send, plain); err != nil {
		// The destination may be down, and this release need not ask it at all.
		if d := g.decidedBefore(ctx, id, send); d != nil {
			return d, nil
		}
		return nil, err
	}
	d, err := g.finish(ctx, send)
	if err == nil && decision.Matches(d, send.GetResend()) {
		a.c.starts(name)
	}
	return d, err
}

// decidedBefore returns the decision about a command that was sent for the effect,
// or nil if there is none or it is not known.
func (g *deliveryGrant) decidedBefore(ctx context.Context, id string, send *v.EffectSend) *v.Decision {
	// The Cell wants names, but finds the outcome by the effect.
	out, err := g.cell.LookupDecision(ctx, v.LookupDecisionRequest_builder{StreamType: "effect", StreamId: id, Command: send.GetDestination(), CommandId: cellatomic.EffectPrefix + id,
		Payload: []byte("any"), Effect: v.EffectSource_builder{Position: send.GetPosition(), ProcessingId: send.GetProcessingId()}.Build()}.Build())
	if err != nil || !out.GetOutcome().HasAdopted() {
		return nil
	}
	d, err := g.adopt(ctx, send, cellatomic.Single(out.GetOutcome()))
	if err != nil {
		return nil
	}
	return d
}

// adopt returns the decision about a command of the App that was sent for the
// effect, by an earlier run or by another release. The send must not happen.
func (g *deliveryGrant) adopt(ctx context.Context, send *v.EffectSend, out *v.CommitAtomicResponse) (*v.Decision, error) {
	id, err := g.owner.app.identity(ctx)
	if err != nil {
		return nil, undecided(err)
	}
	a := out.GetAdopted()
	outcome, versions := v.Decision_OUTCOME_ACCEPTED, make([]uint64, len(a.GetStreams()))
	if len(out.GetRejection()) > 0 {
		outcome = v.Decision_OUTCOME_REJECTED
	}
	for i, s := range a.GetStreams() {
		versions[i] = s.GetVersion()
	}
	first := a.GetStreams()[0]
	slog.WarnContext(ctx, "urdr: a send to another application got the outcome of a command that was sent for the effect before", "action", g.subscriber, "effect", g.owner.app.effectName(send), "decided", a.GetCommand(), "position", send.GetPosition())
	return v.Decision_builder{Source: id.GetSource(), Epoch: out.GetEpoch(), StreamType: first.GetStreamType(), StreamId: first.GetStreamId(),
		CommandId: cellatomic.EffectPrefix + cellstate.EffectKey(send)[len(cellstate.EffectPrefix):], Operation: a.GetCommand(), Outcome: outcome, Versions: versions}.Build(), nil
}

// prepare completes the send with the request. An old event may be sent for the
// first time today. The durable attempt fixes one deadline for all retries, even
// after the sender restarts.
func (c *RemoteCommand[C, R]) prepare(ctx context.Context, send *v.EffectSend, plain C) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	var request C
	var err error
	if c.contract == nil {
		request, err = c.client.Prepare(ctx, plain)
	} else {
		request, err = c.client.PrepareFixed(plain)
	}
	if err != nil {
		return err
	}
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(request)
	if err != nil {
		return err
	}
	send.SetRequest(data)
	send.SetResend(decision.Resend(request))
	return nil
}

// saved returns the request of a recorded send without a decision.
func (c *RemoteCommand[C, R]) saved(send *v.EffectSend) (C, error) {
	var command C
	request := command.ProtoReflect().New().Interface().(C)
	if proto.Unmarshal(send.GetRequest(), request) != nil || !proto.Equal(send.GetResend(), decision.Resend(request)) {
		return request, invalidPrepared()
	}
	return request, nil
}

// asked reports whether the recorded send is of the request. The record of a
// decided one has only the digest.
func (c *RemoteCommand[C, R]) asked(send *v.EffectSend, plain C) bool {
	digest, err := decision.Digest(plain, c.client.setCommandID)
	return err == nil && send.GetResend().GetOperation() == string(plain.ProtoReflect().Descriptor().FullName()) && bytes.Equal(digest, send.GetResend().GetInputDigest())
}

// remoteID is what a recorded send says about its destination.
type remoteID struct{ name, procedure string }

func remoteKey(s *v.EffectSend) remoteID { return remoteID{s.GetDestination(), s.GetProcedure()} }

// registeredRemote is a RemoteCommand of an App.
type registeredRemote interface {
	// deliver gets the decision about a recorded send that has the attempt.
	// started tells that this attempt is new and belongs to the caller.
	deliver(ctx context.Context, g *deliveryGrant, send *v.EffectSend, attempt uint64, started bool) (*v.Decision, error)
}

// of refuses a send of another App's Action. That App would not know the
// destination after a restart.
func (c *RemoteCommand[C, R]) of(app *App) error {
	if c.app != app {
		return connect.Errorf(connect.CodeFailedPrecondition, "the RemoteCommand %q belongs to another App than the Action", c.name)
	}
	return nil
}

// finish returns the decision about a send whose request is fixed. It asks for
// the first attempt even on replay. This checks current ownership before using
// stored evidence or querying the original destination.
func (g *deliveryGrant) finish(ctx context.Context, send *v.EffectSend) (*v.Decision, error) {
	out, err := g.record(ctx, send, 0, nil)
	if err != nil {
		return nil, err
	}
	if out.HasDecided() {
		return g.adopt(ctx, send, out.GetDecided())
	}
	if rec := out.GetRecord(); rec.HasDecision() {
		return rec.GetDecision(), nil
	}
	remote := g.owner.app.remotes[remoteKey(send)]
	if remote == nil {
		slog.WarnContext(ctx, "urdr: an event waits because this release does not have the destination of a send that an earlier one began; keep its RemoteCommand in the App", "action", g.subscriber, "effect", g.owner.app.effectName(send), "destination", send.GetDestination(), "procedure", send.GetProcedure(), "position", send.GetPosition())
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "an earlier release began the effect %q at the destination %q (%s), which this one does not have: keep its RemoteCommand in the App", g.owner.app.effectName(send), send.GetDestination(), send.GetProcedure())
	}
	return remote.deliver(ctx, g, send, out.GetRecord().GetAttempt(), out.GetStarted())
}

func (c *RemoteCommand[C, R]) deliver(ctx context.Context, g *deliveryGrant, send *v.EffectSend, attempt uint64, started bool) (*v.Decision, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	request, err := c.saved(send)
	if err != nil {
		return nil, err
	}
	var d *v.Decision
	if !started {
		d, err = c.client.Lookup(ctx, request)
		if err != nil {
			return nil, err
		}
		if d == nil {
			// A negative lookup does not rule out a delayed send. The destination
			// must still deduplicate this exact command, including its deadline.
			out, err := g.record(ctx, send, attempt, nil)
			if err != nil {
				return nil, err
			}
			rec := out.GetRecord()
			if rec.HasDecision() {
				return rec.GetDecision(), nil
			}
			if !out.GetStarted() {
				return nil, connect.NewError(connect.CodeAborted, "another worker started the next attempt")
			}
			attempt = rec.GetAttempt()
		}
	}
	if d == nil {
		d, err = c.execute(ctx, g.owner.app.effectName(send), request)
		if err != nil {
			return nil, err
		}
	} else if !decision.Matches(d, send.GetResend()) {
		return nil, connect.NewError(connect.CodeUnknown, "the effect has no confirmed outcome")
	}
	confirmed, err := g.record(ctx, send, attempt, d)
	if err != nil {
		return nil, err
	}
	return confirmed.GetRecord().GetDecision(), nil
}

// finishSends finishes the sends of the event that earlier runs began and that
// its handlers did not make now. They have all succeeded, but the event is done
// only when its sends have a decision. started are the effects that this run
// sent for the first time.
func (r *reactor) finishSends(ctx context.Context, position string, shard int, started []string) error {
	g, _ := ctx.Value(deliveryGrantKey{}).(*deliveryGrant)
	if g == nil {
		return nil
	}
	keys, err := cellstate.UndecidedSends(ctx, g.cell, shard, r.name, position)
	if err != nil {
		return undecided(err)
	}
	for _, key := range keys {
		// A record can be 1 MiB, so read them one after another.
		record, err := effectAt(ctx, g.cell, shard, key)
		if err != nil {
			return err
		}
		if record == nil {
			return connect.NewError(connect.CodeDataLoss, "missing record of an open send")
		}
		send := record.GetSend()
		about := []any{"action", r.name, "effect", r.app.effectName(send), "destination", send.GetDestination(), "command", send.GetResend().GetOperation(), "position", position}
		if len(started) > 0 {
			slog.WarnContext(ctx, "urdr: a handler sent new effects and left out one that an earlier run began; if it was renamed without WithStoredEffect, it happens twice", append(about, "new_effects", started)...)
		}
		d, err := g.finish(ctx, send)
		if err != nil {
			return otherDestination{fmt.Errorf("finish the effect %q, which an earlier run began and the handler does not send now: %w", r.app.effectName(send), err)}
		}
		if d.GetOutcome() == v.Decision_OUTCOME_REJECTED {
			slog.WarnContext(ctx, "urdr: a destination rejected a send that no handler makes any more", about...)
		} else {
			slog.InfoContext(ctx, "urdr: finished a send that no handler makes any more", about...)
		}
	}
	return nil
}

// testSend sends without a record, in a test without a Cell (urdrtest.React).
func (c *RemoteCommand[C, R]) testSend(ctx context.Context, a ActionContext, name string, item *string, req C) (_ *v.Decision, err error) {
	if err := cmp.Or(outsideSteps(ctx, "RemoteCommand.Send"), c.of(a.c.app)); err != nil {
		return nil, err
	}
	if !cellatomic.ValidName(name) || !req.ProtoReflect().IsValid() {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid effect name or command")
	}
	plain := proto.CloneOf(req)
	decision.ClearResend(plain)
	id := a.effectKey(a.names.effect(name), item)
	done, err := a.beginSend(id, name, c.name)
	if err != nil {
		return nil, err
	}
	defer func() { done(err) }()
	c.client.setCommandID(plain, id)
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	request, err := c.client.Prepare(ctx, plain)
	if err != nil {
		return nil, err
	}
	return c.execute(ctx, name, request)
}

// execute asks the destination to run the request, and returns its decision.
func (c *RemoteCommand[C, R]) execute(ctx context.Context, name string, request C) (*v.Decision, error) {
	res, err := c.client.Execute(ctx, request)
	d, decided := decision.Of(err)
	switch {
	case decided:
		// The Decision does not have the reason, and only this answer has it.
		slog.InfoContext(ctx, "urdr: a destination rejected a send", "destination", c.name, "effect", name, "err", err)
	case err != nil:
		return nil, err
	default:
		d = decision.In(res)
	}
	if !decision.Matches(d, decision.Resend(request)) {
		return nil, connect.NewError(connect.CodeUnknown, "the effect has no confirmed outcome")
	}
	return d, nil
}

// SendAccepted is Send for a handler that expects the destination to accept the
// request. It returns a rejection as an error, on which the event waits for an
// operator or an optional handler skips it, as for Command.SendAccepted. The
// error does not have the reason, because the recorded Decision has none: the
// destination knows it, and the log of the worker that got the answer.
func (c *RemoteCommand[C, R]) SendAccepted(ctx context.Context, a ActionContext, name string, req C) error {
	d, err := c.Send(ctx, a, name, req)
	if err == nil && d.GetOutcome() == v.Decision_OUTCOME_REJECTED {
		if want := string(req.ProtoReflect().Descriptor().FullName()); d.GetOperation() != want {
			return Skip(fmt.Errorf("urdr: %s effect %s did not send %s, because %s was rejected for it before (use a new effect name to have it decided)", c.name, name, want, d.GetOperation()))
		}
		return Skip(fmt.Errorf("urdr: %s effect %s was rejected", c.name, name))
	}
	return err
}

// CheckRemotes implements operator.App.
func (a appOperator) CheckRemotes(ctx context.Context) error {
	open := map[string]int{}
	for cursor := ""; ; {
		page, err := cellstate.PendingSends(ctx, a.cell, v.ListPendingSendsRequest_builder{Cursor: cursor, Limit: 100}.Build())
		if err != nil {
			return undecided(err)
		}
		for _, s := range page.GetSends() {
			if a.remotes[remoteID{s.GetDestination(), s.GetProcedure()}] == nil {
				open[fmt.Sprintf("%q to %q (%s)", s.GetSubscriber(), s.GetDestination(), s.GetProcedure())]++
			}
		}
		if cursor = page.GetNextCursor(); cursor == "" {
			break
		}
	}
	if len(open) == 0 {
		return nil
	}
	var waiting []string
	for _, to := range slices.Sorted(maps.Keys(open)) {
		waiting = append(waiting, fmt.Sprintf("%d of %s", open[to], to))
	}
	return connect.Errorf(connect.CodeFailedPrecondition, "this release has no RemoteCommand for sends without a decision: %s", strings.Join(waiting, ", "))
}

// ReconcileSend implements operator.Remote.
func (c remoteOperator[C, R]) ReconcileSend(ctx context.Context, action operator.Group, send *v.PendingSend) (*v.Decision, error) {
	r := action.(*reactor)
	if r.name != send.GetSubscriber() || c.name != send.GetDestination() {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "this is a send of %q to %q", send.GetSubscriber(), send.GetDestination())
	}
	cell := r.app.cell
	epoch := cell.Epoch()
	j, err := cell.ShardOf(send.GetPosition())
	if err != nil {
		return nil, err
	}
	key := cellstate.EffectPrefix + send.GetKey()
	// A pause and a handover freeze each advance the generation.
	state, err := cell.GetState(ctx, v.GetStateRequest_builder{Shard: int32(j), Keys: []string{key}, Subscriber: r.name}.Build())
	if err != nil {
		return nil, undecided(err)
	}
	record, err := effectIn(state, key)
	if err != nil {
		return nil, err
	}
	saved := record.GetSend()
	if saved == nil {
		return nil, connect.NewError(connect.CodeNotFound, "the Cell has no record of this send")
	}
	if saved.GetDestination() != c.name || saved.GetProcedure() != c.client.procedure {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "the send has a different destination or procedure")
	}
	// A standby release can have the same name but a different work ledger.
	// Check ownership after reading the generation that fences reconciliation.
	groups, err := cellstate.Contracts(ctx, cell, []string{r.name})
	if err != nil {
		return nil, err
	}
	if groups[0] == nil || cellstate.ContractID(groups[0]) != cellstate.ContractID(r.contract) {
		return nil, cellstate.ProtectedGroup()
	}
	if record.HasDecision() {
		if err := r.saveWork(ctx, key, nil, record); err != nil {
			return nil, err
		}
		return record.GetDecision(), nil
	}
	if record.GetAttempt() != send.GetAttempt() {
		return nil, connect.NewError(connect.CodeAborted, "the effect attempt changed; list the pending sends again")
	}
	d, err := c.lookupWork(ctx, saved)
	if err != nil {
		return nil, err
	}
	out, err := cell.ReconcileEffect(ctx, v.ReconcileEffectRequest_builder{
		Subscriber: r.name, SourceEpoch: epoch, Generation: state.GetGeneration(),
		Send: saved, Attempt: record.GetAttempt(), Decision: d, Actor: ActorFrom(ctx),
	}.Build())
	if err != nil {
		return nil, undecided(err)
	}
	if got := out.GetRecord(); !cellatomic.SameSend(got.GetSend(), saved) || !proto.Equal(got.GetDecision(), d) {
		return nil, connect.NewError(connect.CodeDataLoss, "the Cell returned a different effect")
	}
	if err := r.saveWork(ctx, key, nil, out.GetRecord()); err != nil {
		return nil, err
	}
	return d, nil
}

func (c *RemoteCommand[C, R]) lookupWork(ctx context.Context, saved *v.EffectSend) (*v.Decision, error) {
	request, err := c.saved(saved)
	if err != nil {
		return nil, err
	}
	asked, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	d, err := c.client.Lookup(asked, request)
	if err != nil {
		if c.archive == nil || !over(request, err) || !cellatomic.ValidName(ActorFrom(ctx)) {
			return nil, err
		}
		// Expiry only closes the window for new decisions. The evidence
		// still has to be the destination's decision for this exact input.
		r := saved.GetResend()
		archived, lookupErr := c.archive(asked, proto.CloneOf(r))
		if lookupErr != nil {
			return nil, lookupErr
		}
		if archived == nil {
			return nil, err
		}
		if !decision.Matches(archived, r) || len(r.GetInputDigest()) == 0 {
			return nil, connect.NewError(connect.CodeDataLoss, "the archived decision does not match the pending send")
		}
		return proto.CloneOf(archived), nil
	}
	if d == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "the destination has not decided this command; a delayed request can still arrive")
	}
	return d, nil
}
