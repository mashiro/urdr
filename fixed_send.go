package urdr

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/celltail"
	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/store"
)

// FixedDestination is a RemoteCommand that a handler of OnSend may use.
type FixedDestination interface{ fixedDestination() *v.FixedDestination }

func (c *RemoteCommand[C, R]) fixedDestination() *v.FixedDestination {
	if c.contract == nil || c.contract.HasOutcomeRetention() || c.retention != 0 {
		panic("urdr: a fixed send to " + c.name + " needs WithRemoteContract and a destination that never forgets an outcome; use SendAction for others")
	}
	return v.FixedDestination_builder{Name: c.name, Procedure: c.client.procedure, Source: c.contract.GetSource(), Epoch: c.contract.GetEpoch(),
		Operation: c.client.operation, TargetRules: c.contract.GetTargetRules()}.Build()
}

// SendPlan is what a handler of OnSend does with an event.
type SendPlan[V proto.Message] struct {
	// To names every destination. It is part of the contract of the Action.
	To []FixedDestination
	// Send makes all fixed sends with SendFixed. The same event has to give the
	// same sends in every process and release, so it may use only the event,
	// the fields of FixedSends and the decisions that SendFixed returns. It has
	// no context, because it must not read anything else. urdr cannot check
	// this. Record a choice that depends on more with ActionStepResult in Then
	// and send it with SendAction.
	Send func(sends *FixedSends, event V) error
	// Then does the rest of the work once every send has a decision. It can be
	// nil. If it fails, its retries use the recorded decisions.
	Then func(ctx context.Context, a ActionContext, sends *FixedSends, event V) error
}

// FixedSends identifies the event of a SendPlan and collects its decisions. Make
// its sends one after another, not in several goroutines.
type FixedSends struct {
	ID      string
	Type    string
	Version uint64
	// RecordedAt is when the event was recorded (Envelope.RecordedAt).
	RecordedAt time.Time

	ctx    context.Context
	action ActionContext
	cell   Cell
	to     []*v.FixedDestination
	// lookup asks for decisions and sends nothing.
	lookup bool
	// probe asks for the decision before attempting the same fixed command.
	probe  bool
	closed bool
	// err is the first send without a decision. The plan must not go on, as its
	// later sends could depend on that decision.
	err  error
	made []*v.FixedSend
	// fresh counts the decisions that the Cell does not have.
	fresh int
}

// Decision returns what the destination decided about the send with this name,
// or nil if the plan made none.
func (s *FixedSends) Decision(name string) *v.Decision { return s.decided(s.action.Effect(name)) }

// ItemDecision is Decision for SendFixedItem.
func (s *FixedSends) ItemDecision(name, item string) *v.Decision {
	return s.decided(s.action.ItemEffect(name, item))
}

// former reports whether a restore kept the event from before it. A worker of
// the lost time can have sent the same commands, and they can still arrive.
func (s *FixedSends) former() (bool, error) {
	at, err := store.ParsePosition(s.action.position)
	return at.Epoch != s.cell.Epoch(), err
}

func (s *FixedSends) decided(id string) *v.Decision {
	for _, m := range s.made {
		if m.GetDecision().GetCommandId() == id {
			return m.GetDecision()
		}
	}
	return nil
}

// OnSend registers a handler whose sends need no record before they are sent.
// A handler that succeeds writes nothing for them on the sender's side. A later
// attempt makes the same commands again from the event, and the destination
// answers each one from its record. If the plan fails after a decision, the
// decision and its request are recorded for the next attempt.
//
// Every destination needs WithRemoteContract and must never forget an outcome.
// The destinations and their contracts are part of the Action's contract, so
// they cannot change under a processing ID. An event that was delivered can only
// be skipped or deleted after its decisions are recorded. See
// Action.ReconcileFixedSends.
//
// An event from before a restore is never sent again, because a worker of the
// lost time can have sent it. Its handler looks the decisions up, and fails
// while the destination has none.
func OnSend[S State[S, E], E, V proto.Message](action *Action, stream *Stream[S, E], get func(E) V, processingID string, plan SendPlan[V], opts ...ActionOption) {
	if plan.Send == nil || len(plan.To) == 0 {
		panic("urdr: OnSend needs a Send function and its destinations")
	}
	var to []*v.FixedDestination
	for _, d := range plan.To {
		to = append(to, d.fixedDestination())
	}
	slices.SortFunc(to, func(a, b *v.FixedDestination) int { return cmp.Compare(a.GetName(), b.GetName()) })
	for i := range to[1:] {
		if to[i].GetName() == to[i+1].GetName() {
			panic("urdr: duplicate destination " + to[i].GetName())
		}
	}
	var h *v.GroupHandler
	h = onAction(action, stream, get, processingID, opts, func(ctx context.Context, a ActionContext, e V) error {
		if a.sends == nil {
			return connect.NewError(connect.CodeFailedPrecondition, "a fixed send needs its Action's delivery context")
		}
		sent := newFixedSends(ctx, a, a.sends.grant.cell, to)
		sent.probe = action.r.destination.probing()
		problem := sent.run(func() error { return plan.Send(sent, e) })
		complete := problem == nil || errors.As(problem, new(skipError))
		if problem == nil && plan.Then != nil {
			a.sends.fixed = map[string]bool{}
			for _, m := range sent.made {
				a.sends.fixed[m.GetDecision().GetCommandId()] = true
			}
			problem = a.sends.close(plan.Then(ctx, a, sent, e))
		}
		// An optional handler that declines its work passes the event.
		if problem != nil && (!h.GetOptionalProcessing() || !errors.As(problem, new(skipError))) {
			sent.keep(complete)
		}
		return problem
	})
	h.SetFixedSends(to)
	r := action.r
	if r.fixed == nil {
		r.fixed = map[string]fixedLookup{}
	}
	r.fixed[processingID] = func(ctx context.Context, rec store.Record) (*FixedSends, error) {
		a := ActionContext{ID: rec.Stream.ID, Type: rec.Stream.Type, Version: rec.Version, RecordedAt: rec.RecordedAt, position: rec.Position, processingID: processingID}
		sent := newFixedSends(ctx, a, r.app.cell, to)
		sent.lookup = true
		event, err := stream.decode(rec)
		if err != nil {
			return sent, err
		}
		e := get(event)
		if !e.ProtoReflect().IsValid() {
			return sent, nil // The handler never got this event.
		}
		err = sent.run(func() error { return plan.Send(sent, e) })
		if errors.As(err, new(skipError)) {
			err = nil
		}
		return sent, err
	}
}

// fixedLookup asks the destinations about all sends of one event. An error means
// that the decisions in the result may not be all.
type fixedLookup func(ctx context.Context, rec store.Record) (*FixedSends, error)

func newFixedSends(ctx context.Context, a ActionContext, cell Cell, to []*v.FixedDestination) *FixedSends {
	return &FixedSends{ID: a.ID, Type: a.Type, Version: a.Version, RecordedAt: a.RecordedAt, ctx: ctx, action: a, cell: cell, to: to}
}

// run ends the plan with its first send that has no decision, also when the
// plan ignored that error.
func (s *FixedSends) run(plan func() error) error {
	err := plan()
	s.closed = true
	return cmp.Or(s.err, err)
}

// keep records the decisions of a failed handler. The next attempt works without
// this record too, so a failure is only logged. It is written even when the
// context has ended, within store.RecordTimeout.
func (s *FixedSends) keep(complete bool) {
	if s.fresh == 0 && !complete {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(s.ctx), store.RecordTimeout)
	defer cancel()
	g := s.action.sends.grant
	r := s.report(complete)
	r.Subscriber, r.SourceEpoch, r.GrantId = g.subscriber, g.epoch, new(g.id())
	if _, err := s.cell.RecordFixedSends(ctx, r.Build()); err != nil {
		slog.WarnContext(ctx, "urdr: recording the decisions of an Action that failed did not succeed; its next attempt asks the destinations again", "action", g.subscriber, "position", s.action.position, "err", err)
	}
}

func (s *FixedSends) report(complete bool) v.RecordFixedSendsRequest_builder {
	return v.RecordFixedSendsRequest_builder{Position: s.action.position, ProcessingId: s.action.processingID, Sends: s.made, Complete: complete}
}

// SendFixed sends a command under a.Effect(name) without a record before it. It
// returns the destination's decision, including a recorded rejection. On any
// error, return it from the plan.
func (c *RemoteCommand[C, R]) SendFixed(s *FixedSends, name string, req C) (*v.Decision, error) {
	return c.sendFixed(s, name, nil, req)
}

// SendFixedItem is SendFixed under a.ItemEffect(name, item). An empty item and a
// send without an item have different keys.
func (c *RemoteCommand[C, R]) SendFixedItem(s *FixedSends, name, item string, req C) (*v.Decision, error) {
	return c.sendFixed(s, name, &item, req)
}

func (c *RemoteCommand[C, R]) sendFixed(s *FixedSends, name string, item *string, req C) (_ *v.Decision, err error) {
	if s.closed {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "a fixed send belongs into SendPlan.Send")
	}
	if s.err != nil {
		return nil, s.err
	}
	defer func() { s.err = err }()
	if !cellatomic.ValidName(name) || !req.ProtoReflect().IsValid() {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid effect name or command")
	}
	if c.contract == nil || !slices.ContainsFunc(s.to, func(d *v.FixedDestination) bool { return proto.Equal(d, c.fixedDestination()) }) {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "SendPlan.To does not name the destination %q", c.name)
	}
	send := v.EffectSend_builder{Position: s.action.position, ProcessingId: s.action.processingID, Name: name, Destination: c.name, Procedure: c.client.procedure}.Build()
	id := s.action.Effect(name)
	if item != nil {
		send.SetItem([]byte(*item))
		id = s.action.ItemEffect(name, *item)
	}
	if s.decided(id) != nil {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "the plan uses the effect %q twice; use SendFixedItem", name)
	}
	ctx, cancel := context.WithTimeout(s.ctx, c.timeout)
	defer cancel()
	plain := proto.CloneOf(req)
	decision.ClearResend(plain)
	c.client.setCommandID(plain, id)
	old, err := readEffect(ctx, s.cell, send)
	if err != nil {
		return nil, err
	}
	if old != nil {
		saved := old.GetSend()
		request := plain.ProtoReflect().New().Interface().(C)
		if proto.Unmarshal(saved.GetRequest(), request) != nil || !proto.Equal(saved.GetResend(), decision.Resend(request)) {
			return nil, connect.NewError(connect.CodeDataLoss, "invalid prepared command in effect record")
		}
		if !old.HasDecision() || saved.GetDestination() != c.name || saved.GetProcedure() != c.client.procedure || !sends(request, plain) {
			return nil, connect.NewError(connect.CodeFailedPrecondition, "the effect has a different destination or request")
		}
		s.made = append(s.made, v.FixedSend_builder{Send: saved, Decision: old.GetDecision()}.Build())
		return old.GetDecision(), nil
	}
	request, err := c.client.PrepareFixed(plain)
	if err != nil {
		return nil, err
	}
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(request)
	if err != nil {
		return nil, err
	}
	send.SetRequest(data)
	send.SetResend(decision.Resend(request))
	former, err := s.former()
	if err != nil {
		return nil, err
	}
	d, err := c.decide(ctx, request, s.lookup || former, s.probe)
	if err != nil {
		return nil, err
	}
	if !decision.Matches(d, send.GetResend()) {
		return nil, connect.NewError(connect.CodeUnknown, "the send has no confirmed outcome")
	}
	s.made = append(s.made, v.FixedSend_builder{Send: send, Decision: d}.Build())
	s.fresh++
	return d, nil
}

// decide returns the destination's decision about a prepared request.
func (c *RemoteCommand[C, R]) decide(ctx context.Context, request C, lookupOnly, probe bool) (*v.Decision, error) {
	if lookupOnly || probe {
		d, err := c.client.Lookup(ctx, request)
		if err != nil || d != nil {
			return d, err
		}
		if lookupOnly {
			// A command can still be on its way.
			return nil, connect.Errorf(connect.CodeUnknown, "%s has no decision for the command, which may have been sent earlier", c.name)
		}
		// The destination answered. A delayed request and the retry
		// have the same ID and are subject to the same contract.
	}
	response, err := c.client.Execute(ctx, request)
	if err == nil {
		return decision.In(response), nil
	}
	if d, found := decision.Of(err); found {
		return d, nil
	}
	// The destination can have erased the stream after it decided. Only the
	// proof of that decision is left then.
	if ReasonOf(err) == ReasonStreamDeleted {
		if d, found := c.client.Lookup(ctx, request); found == nil && d != nil {
			return d, nil
		}
	}
	return nil, err
}

// UnresolvedSend is a delivered event for which a handler of OnSend has sends
// without a known decision.
type UnresolvedSend struct {
	Position     string
	Type, ID     string
	Version      uint64
	ProcessingID string
	// Err tells why. A destination that knows no decision does not prove that it
	// will not get the command later.
	Err error
}

// ReconcileFixedSends records what the destinations decided about the events
// that this Action was given and has not passed. It takes a paused Action whose
// grants have ended, sends nothing and passes no event. The events that it
// returns still have sends without a known decision. A resume makes the Action
// send them again, except for the events from before a restore. For those it only
// asks again.
//
// The Action must be registered with the same handlers and destinations. Its
// streams that wait for a retry count with all their events before the
// checkpoint, also those that no worker has got.
func (a *Action) ReconcileFixedSends(ctx context.Context) ([]UnresolvedSend, error) {
	r := a.r
	if err := r.app.refuseFormer(ctx); err != nil {
		return nil, err
	}
	rc := &fixedReconciler{r: r, cell: r.app.cell, contract: cellstate.ContractID(r.contract)}
	if len(r.fixed) == 0 {
		return nil, nil
	}
	state, err := rc.cell.GetState(ctx, v.GetStateRequest_builder{Subscriber: r.name}.Build())
	if err != nil {
		return nil, undecided(err)
	}
	if !state.GetPaused() {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "pause the Action before you reconcile its sends")
	}
	rc.generation = state.GetGeneration()
	after := make([]string, rc.cell.Shards())
	for j := range after {
		if after[j], err = rc.shard(ctx, j); err != nil {
			return rc.open, undecided(err)
		}
	}
	return rc.open, undecided(rc.parked(ctx, after))
}

type fixedReconciler struct {
	r          *Reactor
	cell       Cell
	contract   string
	generation uint64
	open       []UnresolvedSend
}

// shard reconciles the events after the checkpoint and returns that.
func (rc *fixedReconciler) shard(ctx context.Context, j int) (string, error) {
	d, err := rc.cell.ReadDelivered(ctx, v.ReadDeliveredRequest_builder{Subscriber: rc.r.name, Shard: int32(j)}.Build())
	if err != nil {
		return "", err
	}
	source := rc.cell.PositionInfo().GetSource()
	for after := d.GetAfterPosition(); after != d.GetEndPosition(); {
		page, err := rc.cell.ReadReplay(ctx, v.ReadReplayRequest_builder{Source: source, Shard: int32(j), AfterPosition: after, EndPosition: d.GetEndPosition()}.Build())
		if err != nil {
			return "", err
		}
		for _, rec := range page.GetRecords() {
			if err := rc.event(ctx, j, rec); err != nil {
				return "", err
			}
		}
		if page.GetDone() {
			break
		}
		after = page.GetNextPosition()
	}
	return d.GetAfterPosition(), nil
}

// parked reconciles the events that wait in a parked stream before the
// checkpoint of their shard.
func (rc *fixedReconciler) parked(ctx context.Context, after []string) error {
	next := ""
	for {
		list, err := rc.cell.ListParked(ctx, v.ListParkedRequest_builder{Subscriber: rc.r.name, After: next}.Build())
		if err != nil {
			return err
		}
		for _, f := range list.GetStreams() {
			if err := rc.stream(ctx, f, after); err != nil {
				return err
			}
		}
		if next = list.GetNext(); next == "" {
			return nil
		}
	}
}

func (rc *fixedReconciler) stream(ctx context.Context, f *v.DeliveryFailure, after []string) error {
	j := store.Shard(store.StreamRef{Type: f.GetStreamType(), ID: f.GetStreamId()}, rc.cell.Shards())
	for version := f.GetVersion() - 1; ; {
		page, err := rc.cell.ReadStreamPage(ctx, v.ReadStreamPageRequest_builder{StreamType: f.GetStreamType(), StreamId: f.GetStreamId(), AfterVersion: version}.Build())
		if err != nil {
			return err
		}
		for _, rec := range page.GetRecords() {
			order, ok := rc.cell.ComparePositions(rec.GetPosition(), after[j])
			if !ok {
				return connect.NewError(connect.CodeDataLoss, "the positions of a parked stream do not compare")
			}
			if order > 0 {
				return nil
			}
			if err := rc.event(ctx, j, rec); err != nil {
				return err
			}
			version = rec.GetVersion()
		}
		if !page.GetMore() || len(page.GetRecords()) == 0 {
			return nil
		}
	}
}

func (rc *fixedReconciler) event(ctx context.Context, j int, raw *v.ClusterRecord) error {
	handlers := cellstate.FixedHandlers(rc.r.contract, raw.GetStreamType(), raw.GetEvent().GetEventCase())
	if len(handlers) == 0 {
		return nil
	}
	rec, err := celltail.Decode(raw)
	if err != nil {
		return err
	}
	for _, h := range handlers {
		id := h.GetProcessingId()
		known, err := cellstate.Get(ctx, rc.cell, j, cellstate.SettledKey(rec.Position, id), nil)
		if err != nil {
			return err
		}
		if known != 0 {
			continue
		}
		sent, problem := rc.r.fixed[id](ctx, rec)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if problem == nil || sent.fresh > 0 {
			report := sent.report(problem == nil)
			report.Subscriber, report.SourceEpoch = rc.r.name, rc.cell.Epoch()
			report.Operator = v.RecordFixedSendsRequest_Operator_builder{ContractId: rc.contract, Generation: rc.generation, Actor: ActorFrom(ctx)}.Build()
			if _, err := rc.cell.RecordFixedSends(ctx, report.Build()); err != nil {
				return err
			}
		}
		if problem != nil {
			rc.open = append(rc.open, UnresolvedSend{Position: rec.Position, Type: rec.Stream.Type, ID: rec.Stream.ID, Version: rec.Version, ProcessingID: id, Err: problem})
		}
	}
	return nil
}
