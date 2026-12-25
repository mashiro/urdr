package urdr

import (
	"context"
	"slices"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// TimerCause is the event for which Schedule and Cancel change a timer: the
// Reaction of a Reactor's handler or the ActionContext of an Action's.
type TimerCause interface{ timerScope() timerScope }

// timerScope tells whose timers a handler changes, and for which event.
type timerScope struct {
	c            *cause
	owner        store.TimerOwner
	processingID string
}

func (r Reaction[E]) timerScope() timerScope {
	s := timerScope{c: r.c}
	if r.c != nil {
		s.owner = store.TimerOwner{Kind: store.TimerOfReactor, Name: r.c.reactor}
	}
	return s
}

func (a ActionContext) timerScope() timerScope {
	return timerScope{c: a.c, owner: store.TimerOwner{Kind: store.TimerOfAction, Name: a.timerOwner}, processingID: a.processingID}
}

// timer returns the scope of a call of Schedule or Cancel, and its timer.
func (c *Command[S, C]) timer(ctx context.Context, cause TimerCause, id, what string) (timerScope, store.TimerName, error) {
	var s timerScope
	if cause != nil {
		s = cause.timerScope()
	}
	if s.c == nil {
		panic("urdr: the TimerCause is not one that a Reactor or an Action passed to its handler (urdrtest.React runs a handler in a test)")
	}
	if err := outsideSteps(ctx, what); err != nil {
		return s, store.TimerName{}, err
	}
	if id == "" {
		return s, store.TimerName{}, connect.NewError(connect.CodeInvalidArgument, "a timer needs an id")
	}
	return s, store.TimerName{Kind: s.owner.Kind, Owner: s.owner.Name, Command: c.name, ID: id}, nil
}

// declare keeps the last change that the handlers of the event make to a timer.
func (s timerScope) declare(name store.TimerName, sc *v.ScheduledRequest) {
	change := engine.TimerChange{Timer: name, ProcessingID: s.processingID, Schedule: sc}
	if i := slices.IndexFunc(s.c.timers, func(t engine.TimerChange) bool { return t.Timer == name }); i >= 0 {
		s.c.timers[i] = change
		return
	}
	s.c.timers = append(s.c.timers, change)
}

// Schedule sets the timer named id to send cmd at the time at, replacing what
// the timer was set to. A timer belongs to its Reactor, or to the processing ID
// of its Action handler (WithTimersOf), and to this command. It is set once
// every handler of the event returned without an error, and the last change that
// an event makes to a timer counts.
//
// Only the events of one stream may change a timer, in the order of their
// versions. The first event that schedules or cancels it decides which stream
// that is. An event of another stream fails with FailedPrecondition: send a
// command to the owning stream instead. cmd may run on any stream.
//
// The handler can run again for an event. Derive cmd and at from the event, for
// example from RecordedAt. Another cmd for the same event fails with
// FailedPrecondition. Another time changes nothing, because the first one was
// recorded.
//
// The command runs once, however often it is tried. When it is due, the Cell
// commits that it fires. A later change of the timer does not stop it any more.
// It is tried again until it is accepted, its rejection is recorded, or it can
// never run because its stream was deleted. A command that would run on other
// streams than when it was scheduled waits for a process that chooses them as
// before (WithTargetRules). A command that names no stream id and has no
// WithNewID is InvalidArgument at once.
func (c *Command[S, C]) Schedule(ctx context.Context, cause TimerCause, id string, at time.Time, cmd C) error {
	s, name, err := c.timer(ctx, cause, id, "Schedule")
	if err != nil {
		return err
	}
	operation := cellstate.TimerOperation(cellstate.NameMessage(name), s.c.eventRecord.Position)
	sc, _, err := c.scheduled(ctx, operation, cmd, s.c.origin)
	if err != nil {
		return err
	}
	sc.SetDue(timestamppb.New(at))
	s.declare(name, sc)
	return nil
}

// Cancel cancels the timer that Schedule sets under id. It takes effect also
// when an earlier event of the stream schedules the timer later. It does not
// stop a command whose firing is committed.
func (c *Command[S, C]) Cancel(ctx context.Context, cause TimerCause, id string) error {
	s, name, err := c.timer(ctx, cause, id, "Cancel")
	if err != nil {
		return err
	}
	s.declare(name, nil)
	return nil
}

// storeTimers stores the timers that the handlers of the event changed. The Cell
// accepts them only under the grant that delivered the event. A retry of the
// event stores again what an earlier attempt did not.
func (c *cause) storeTimers(ctx context.Context) error {
	if len(c.timers) == 0 {
		return nil
	}
	grant, _ := ctx.Value(deliveryGrantKey{}).(*deliveryGrant)
	if grant == nil {
		return connect.NewError(connect.CodeFailedPrecondition, "a timer needs the delivery of its event")
	}
	state := epochState{c.app.cell, c.work.epoch}
	for _, t := range c.timers {
		_, err := state.ChangeTimer(ctx, v.ChangeTimerRequest_builder{Timer: cellstate.NameMessage(t.Timer), Reaction: v.TimerReaction_builder{
			Subscriber: grant.subscriber, GrantId: grant.id(), Position: c.eventRecord.Position, ProcessingId: t.ProcessingID, Schedule: t.Schedule,
		}.Build()}.Build())
		if err != nil {
			return err
		}
	}
	return nil
}

// scheduled fixes what a timer sends under an operation ID, and to which
// streams. Its bytes are the same each time, so that the Cell can compare them.
func (c *Command[S, C]) scheduled(ctx context.Context, operation string, cmd C, origin store.Origin) (*v.ScheduledRequest, []store.StreamRef, error) {
	if err := unprepared(cmd); err != nil {
		return nil, nil, err
	}
	refs, err := c.named(cmd, operation)
	if err != nil {
		return nil, nil, err
	}
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(cmd)
	if err != nil {
		return nil, nil, engine.Failure(err)
	}
	hash, err := c.requestHash(cmd, operation)
	if err != nil {
		return nil, nil, err
	}
	sc := v.ScheduledRequest_builder{
		Request: data, TargetRules: c.rules, InputDigest: hash, TraceParent: traceparent(ctx),
		CausedBy: origin.CausedBy, CorrelationId: origin.CorrelationID, Actor: origin.Actor,
	}
	for _, ref := range refs {
		sc.Targets = append(sc.Targets, v.StreamName_builder{Type: ref.Type, Id: ref.ID}.Build())
	}
	return sc.Build(), refs, nil
}

// sameTargets returns the streams of a scheduled command. It refuses one that
// would now run on others. A stream whose id urdr made keeps that id, also
// after an operator rebooked the command under another key.
func (c *Command[S, C]) sameTargets(s store.Scheduled, cmd C) ([]store.StreamRef, error) {
	refs := c.streams(cmd)
	same := s.TargetRules == c.rules && len(refs) == len(s.Targets)
	for i := range refs {
		if same && refs[i].ID == "" {
			refs[i].ID = s.Targets[i].ID
		}
	}
	if !same || !slices.Equal(refs, s.Targets) {
		return nil, refusal(connect.CodeFailedPrecondition, ReasonTargetRulesChanged, "the command was scheduled for %v with the target rules %q and this process has %v with %q", s.Targets, s.TargetRules, refs, c.rules)
	}
	return refs, nil
}

// Reservation identifies one schedule that ScheduleAt makes. Save it before the
// first call. Every call about the same schedule needs the same one, and a new
// schedule needs a new one. It holds no secret, and gives no permission.
type Reservation struct {
	// Source and Epoch are those of the Cell when the reservation was made.
	Source, Epoch string
	// Command is the full name of the command message.
	Command string
	// Name is what the application calls the schedule. Only one reservation
	// can hold a name of a command at a time.
	Name string
	ID   string
}

// NewReservation returns a new reservation of the name for this command. It
// stores nothing.
func (c *Command[S, C]) NewReservation(ctx context.Context, name string) (Reservation, error) {
	id, err := c.app.readIdentity(ctx)
	if err != nil {
		return Reservation{}, err
	}
	r := Reservation{Source: id.GetSource(), Epoch: id.GetEpoch(), Command: c.name, Name: name, ID: NewID()}
	return r, c.reserves(r)
}

func (c *Command[S, C]) reserves(r Reservation) error {
	switch {
	case r.Epoch == "" || r.Name == "" || r.ID == "":
		return connect.NewError(connect.CodeInvalidArgument, "a reservation needs an epoch, a name and an ID (NewReservation)")
	case r.Command != c.name:
		return connect.Errorf(connect.CodeInvalidArgument, "the reservation is for %q and not for %q", r.Command, c.name)
	case r.Source != c.app.source:
		return refusal(connect.CodeFailedPrecondition, ReasonSourceMismatch, "the reservation was made for another application")
	}
	return nil
}

// ReservationState is what became of a Reservation.
type ReservationState string

const (
	// ReservationUnused has no record.
	ReservationUnused ReservationState = "unused"
	// ReservationScheduled waits for its time.
	ReservationScheduled ReservationState = "scheduled"
	// ReservationCanceled never runs.
	ReservationCanceled ReservationState = "canceled"
	// ReservationFiring is committed to run. An attempt may have run the
	// command already.
	ReservationFiring ReservationState = "firing"
	// ReservationFired has ended: the command was accepted or its rejection
	// recorded, or it can never run.
	ReservationFired ReservationState = "fired"
	// ReservationGivenUp was firing when an operator ended the attempts. One
	// of them may have run the command.
	ReservationGivenUp ReservationState = "given_up"
	// ReservationRebooked is from before a restore, and an operator carried it
	// over. Look up the same Reservation with the Epoch in Rebooked.
	ReservationRebooked ReservationState = "rebooked"
)

var reservationStates = map[v.TimerBooking_State]ReservationState{
	v.TimerBooking_STATE_UNUSED:    ReservationUnused,
	v.TimerBooking_STATE_SCHEDULED: ReservationScheduled,
	v.TimerBooking_STATE_CANCELED:  ReservationCanceled,
	v.TimerBooking_STATE_FIRING:    ReservationFiring,
	v.TimerBooking_STATE_FIRED:     ReservationFired,
	v.TimerBooking_STATE_GIVEN_UP:  ReservationGivenUp,
	v.TimerBooking_STATE_REBOOKED:  ReservationRebooked,
}

// ReservationStatus is what the Cell recorded about a Reservation. A repeated
// call gets the State of now, so a schedule that is repeated after the
// cancellation says that it is canceled.
type ReservationStatus struct {
	State ReservationState
	// Generation is the one of the name that the call produced when it first
	// took effect.
	Generation uint64
	// Current is the generation of the name now, which ScheduleAt expects.
	Current uint64
	// Due is when the command was to run. It is zero without a schedule.
	Due time.Time
	// Held tells that the reservation is from before a restore. It does not
	// run until an operator rebooks it.
	Held bool
	// Rebooked is the epoch in which a ReservationRebooked goes on.
	Rebooked string
}

func reservationStatus(b *v.TimerBooking) (ReservationStatus, error) {
	state, ok := reservationStates[b.GetState()]
	if !ok {
		return ReservationStatus{}, connect.NewError(connect.CodeDataLoss, "the Cell returned no state of the reservation")
	}
	s := ReservationStatus{State: state, Generation: b.GetGeneration(), Current: b.GetCurrentGeneration(), Held: b.GetHeld(), Rebooked: b.GetRebookedEpoch()}
	if b.HasDue() {
		s.Due = b.GetDue().AsTime()
	}
	return s, nil
}

// ScheduleAt schedules cmd to run at the time at, from outside a handler of
// events. generation is the one that the caller expects of the name: zero for a
// name that was never used, and otherwise ReservationStatus.Current.
//
// A repeated call with the same arguments returns what became of the
// reservation, also after it fired or was canceled. Without a recorded outcome
// it fails with
//
//   - Aborted when the name has another generation,
//   - AlreadyExists when another reservation holds the name,
//   - FailedPrecondition when the reservation has another command, time or
//     streams, or was canceled before, and
//   - ReasonOutcomeUnknown for a reservation from before a restore.
//
// When it is due, the command runs as one that a handler scheduled (Schedule).
// Its command id is not visible to the application.
func (c *Command[S, C]) ScheduleAt(ctx context.Context, r Reservation, generation uint64, at time.Time, cmd C) (ReservationStatus, error) {
	return c.reservation(ctx, r, cmd, func(state epochState, name *v.TimerName, sc *v.ScheduledRequest) (*v.TimerBooking, error) {
		sc.SetDue(timestamppb.New(at))
		res, err := state.ChangeTimer(ctx, v.ChangeTimerRequest_builder{Timer: name, Reserve: v.TimerReservation_builder{
			Epoch: r.Epoch, ReservationId: r.ID, Generation: generation, Schedule: sc,
		}.Build()}.Build())
		return res.GetBooking(), err
	})
}

// Unschedule cancels one reservation, and never another one of the same name.
// cmd is the scheduled command, which WithAuthorization checks. Read State: a
// reservation that is ReservationFiring or later was not canceled. Without a
// schedule, a later ScheduleAt with this reservation is refused. A reservation
// from before a restore cannot be canceled. One that has ended returns how, one
// that is held fails with FailedPrecondition, and one without a record with
// ReasonOutcomeUnknown.
func (c *Command[S, C]) Unschedule(ctx context.Context, r Reservation, cmd C) (ReservationStatus, error) {
	return c.reservation(ctx, r, cmd, func(state epochState, name *v.TimerName, sc *v.ScheduledRequest) (*v.TimerBooking, error) {
		res, err := state.ChangeTimer(ctx, v.ChangeTimerRequest_builder{Timer: name, Cancel: v.TimerReservation_builder{
			Epoch: r.Epoch, ReservationId: r.ID, Schedule: sc,
		}.Build()}.Build())
		return res.GetBooking(), err
	})
}

// Reserved returns what became of a reservation without changing it. The caller
// must be allowed to run cmd. A reservation from before a restore without a
// record is the error ReasonOutcomeUnknown.
func (c *Command[S, C]) Reserved(ctx context.Context, r Reservation, cmd C) (ReservationStatus, error) {
	return c.reservation(ctx, r, cmd, func(state epochState, name *v.TimerName, sc *v.ScheduledRequest) (*v.TimerBooking, error) {
		return cellstate.LookupReservation(ctx, state, c.app.source, name, v.TimerReservation_builder{Epoch: r.Epoch, ReservationId: r.ID, Schedule: sc}.Build())
	})
}

// reservation authorizes a call about a reservation and makes it.
func (c *Command[S, C]) reservation(ctx context.Context, r Reservation, cmd C, call func(epochState, *v.TimerName, *v.ScheduledRequest) (*v.TimerBooking, error)) (ReservationStatus, error) {
	if err := c.reserves(r); err != nil {
		return ReservationStatus{}, err
	}
	name := cellstate.NameMessage(store.TimerName{Kind: store.TimerDirect, Command: c.name, ID: r.Name})
	sc, refs, err := c.scheduled(ctx, cellstate.ReservationOperation(r.Source, r.Epoch, name, r.ID), cmd, originFrom(ctx))
	if err != nil {
		return ReservationStatus{}, err
	}
	if err := c.authorized(deciding(ctx, refs), cmd); err != nil {
		return ReservationStatus{}, err
	}
	booking, err := call(c.app.stateIn(ctx), name, sc)
	if err != nil {
		return ReservationStatus{}, undecided(err)
	}
	return reservationStatus(booking)
}
