package urdr

import (
	"context"
	"fmt"
	"log/slog"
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
	// fixed are the effects that belong to fixed sends of the event.
	fixed map[string]bool
}

func (s *actionSends) begin(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return connect.NewError(connect.CodeFailedPrecondition, "the Action already returned")
	}
	if s.fixed[key] {
		return connect.NewError(connect.CodeFailedPrecondition, "a fixed send has this effect name")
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

// Send records a prepared request under a.Effect(name) before sending it.
// It returns the destination's decision, including a recorded rejection. On
// error, return the error from the Action so a later delivery can reconcile
// that same request. Only use a destination that enforces the prepared
// command's identity and deadline. Keep its logical name and authorization
// scope fixed for the lifetime of this processing ID.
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
	r := result.GetRecord()
	if !proto.Equal(r.GetSend(), send) || r.GetAttempt() == 0 ||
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
	key := cellstate.EffectKey(s)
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
	if err := outsideSteps(ctx, "RemoteCommand.Send"); err != nil {
		return nil, err
	}
	if !cellatomic.ValidName(name) || !req.ProtoReflect().IsValid() {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid effect name or command")
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	send := v.EffectSend_builder{Position: a.position, ProcessingId: a.processingID, Name: name, Destination: c.name, Procedure: c.client.procedure}.Build()
	id := a.Effect(name)
	if item != nil {
		send.SetItem([]byte(*item))
		id = a.ItemEffect(name, *item)
	}
	if err := a.sends.begin(id); err != nil {
		return nil, err
	}
	defer func() { a.sends.finish(id, err) }()
	g := a.sends.grant
	plain := proto.CloneOf(req)
	decision.ClearResend(plain)
	c.client.setCommandID(plain, id)
	existing, err := readEffect(ctx, g.cell, send)
	if err != nil {
		return nil, err
	}
	var request C
	if existing == nil {
		// An old event may be sent for the first time today. The durable attempt
		// fixes one deadline for all retries, even after the sender restarts.
		if c.contract == nil {
			request, err = c.client.Prepare(ctx, plain)
		} else {
			request, err = c.client.PrepareFixed(plain)
		}
		if err != nil {
			return nil, err
		}
		data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(request)
		if err != nil {
			return nil, err
		}
		send.SetRequest(data)
		send.SetResend(decision.Resend(request))
	} else {
		saved := existing.GetSend()
		request = plain.ProtoReflect().New().Interface().(C)
		if proto.Unmarshal(saved.GetRequest(), request) != nil || !proto.Equal(saved.GetResend(), decision.Resend(request)) {
			return nil, invalidPrepared()
		}
		send.SetResend(saved.GetResend())
		send.SetRequest(saved.GetRequest())
		if !proto.Equal(send, saved) || !sends(request, plain) {
			return nil, connect.NewError(connect.CodeFailedPrecondition, "the effect has a different destination or request")
		}
	}
	// Ask for the first attempt even on replay. This checks current ownership
	// before using stored evidence or querying the original destination.
	out, err := g.record(ctx, send, 0, nil)
	if err != nil {
		return nil, err
	}
	rec := out.GetRecord()
	if rec.HasDecision() {
		return rec.GetDecision(), nil
	}
	var d *v.Decision
	if !out.GetStarted() {
		d, err = c.client.Lookup(ctx, request)
		if err != nil {
			return nil, err
		}
		if d == nil {
			// A negative lookup does not rule out a delayed send. The destination
			// must still deduplicate this exact command, including its deadline.
			out, err = g.record(ctx, send, rec.GetAttempt(), nil)
			if err != nil {
				return nil, err
			}
			rec = out.GetRecord()
			if rec.HasDecision() {
				return rec.GetDecision(), nil
			}
			if !out.GetStarted() {
				return nil, connect.NewError(connect.CodeAborted, "another worker started the next attempt")
			}
		}
	}
	if d == nil {
		d, err = c.execute(ctx, name, request)
		if err != nil {
			return nil, err
		}
	} else if !decision.Matches(d, send.GetResend()) {
		return nil, connect.NewError(connect.CodeUnknown, "the effect has no confirmed outcome")
	}
	confirmed, err := g.record(ctx, send, rec.GetAttempt(), d)
	if err != nil {
		return nil, err
	}
	return confirmed.GetRecord().GetDecision(), nil
}

// testSend sends without a record, in a test without a Cell (urdrtest.React).
func (c *RemoteCommand[C, R]) testSend(ctx context.Context, a ActionContext, name string, item *string, req C) (_ *v.Decision, err error) {
	if err := outsideSteps(ctx, "RemoteCommand.Send"); err != nil {
		return nil, err
	}
	if !cellatomic.ValidName(name) || !req.ProtoReflect().IsValid() {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid effect name or command")
	}
	plain := proto.CloneOf(req)
	decision.ClearResend(plain)
	id := a.effectKey(name, item)
	if err := a.sends.begin(id); err != nil {
		return nil, err
	}
	defer func() { a.sends.finish(id, err) }()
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
		return Skip(fmt.Errorf("urdr: %s effect %s was rejected", c.name, name))
	}
	return err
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
	if got := out.GetRecord(); !proto.Equal(got.GetSend(), saved) || !proto.Equal(got.GetDecision(), d) {
		return nil, connect.NewError(connect.CodeDataLoss, "the Cell returned a different effect")
	}
	if err := r.saveWork(ctx, key, nil, out.GetRecord()); err != nil {
		return nil, err
	}
	return d, nil
}

func (c *RemoteCommand[C, R]) lookupWork(ctx context.Context, saved *v.EffectSend) (*v.Decision, error) {
	var command C
	request := command.ProtoReflect().New().Interface().(C)
	if proto.Unmarshal(saved.GetRequest(), request) != nil || !proto.Equal(saved.GetResend(), decision.Resend(request)) {
		return nil, invalidPrepared()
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
