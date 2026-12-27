package cellatomic

import (
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// ClockSkew is how far the clocks of two processes of a Cell may be apart. The
// rules below keep a prepared request from being decided twice, or after it
// was reported as expired, only within it.
//
// With decide_before d and an outcome that expires at e, which is d or later
// whatever the retention of the process that records it is, or from when the
// request finds an outcome that was there before (Held):
//
//   - a process decides the request before d by its own clock, and reports
//     until then that it has no outcome,
//   - a process reports the request as expired from d+ClockSkew by its clock,
//     when no other one starts to decide it any more, and after it made sure
//     that none that started before still commits (Unsettled), and
//   - a process removes the outcome from e+ClockSkew by its clock, when every
//     other one has stopped to decide the request.
const ClockSkew = time.Minute

// EffectRecheck is how long a Cell waits before it asks again whether the event
// of an effect is done, once the outcome could otherwise go.
const EffectRecheck = time.Hour

// EffectGrace is how long a Cell with this retention keeps the outcome of an effect
// after it saw that the event is done. A process that has lost its grant can still
// commit an attempt from before.
func EffectGrace(retention time.Duration) time.Duration { return max(retention, EffectRecheck) }

func expired(format string, args ...any) error {
	return WithReason(connect.Errorf(connect.CodeFailedPrecondition, format, args...), ResendExpiredReason)
}

func undecided(format string, args ...any) error {
	return WithReason(connect.Errorf(connect.CodeFailedPrecondition, format, args...), ResendUndecidedReason)
}

// Unsettled refuses to answer for a request whose time is over while an attempt
// may still commit a decision. A Cell reports a request as expired only when it
// knows that there is none, because its caller may then act on it.
func Unsettled() error {
	return undecided("the time to decide the request is over, but the server cannot tell whether an earlier attempt still decides it")
}

// CheckLookupWindow refuses a lookup that found no outcome when the Cell may
// have forgotten it. Before that, the request has none.
func CheckLookupWindow(r *v.LookupDecisionRequest, now time.Time) error {
	if !r.HasDecideBefore() || now.Before(r.GetDecideBefore().AsTime()) {
		return nil
	}
	if now.Before(r.GetDecideBefore().AsTime().Add(ClockSkew)) {
		return undecided("the time to decide the request is over on this server; it has no outcome, or the server has forgotten it, or another server decides it now")
	}
	return expired("the request has no outcome, or the server has forgotten it since")
}

// Undecided returns what a Cell says about a request that it found no outcome
// of (LookupDecisionResponse.undecided_command_id), or "" for one that is not
// prepared.
func Undecided(r *v.LookupDecisionRequest) string {
	if !r.GetPrepared() {
		return ""
	}
	return r.GetCommandId()
}

// OutcomeExpiry returns when a Cell with the retention may forget the outcome
// of a decision that it commits now, or the zero time for never. Processes with
// different retentions run together during a deployment, so the time of a
// prepared request comes from the request: its outcome stays for as long as any
// process may decide it, also beyond the retention, and for ever if it has no
// decide_before. A committed firing is tried until a worker records that it is
// done, however long the workers were down, so its outcome stays.
//
// The caller must store the time with the decision, so that another retention
// does not change it, and judge by the same clock, and not later, whether the
// outcome of an earlier attempt has expired. An attempt that is allowed here
// then finds it.
func OutcomeExpiry(r *v.CommitDecisionRequest, now time.Time, retention time.Duration) (time.Time, error) {
	var end time.Time
	if retention > 0 && !r.GetFiring() {
		end = now.Add(retention)
	}
	if !r.GetPrepared() {
		return end, nil
	}
	if !r.HasDecideBefore() {
		return time.Time{}, nil
	}
	before := r.GetDecideBefore()
	if before.CheckValid() != nil {
		return time.Time{}, connect.NewError(connect.CodeInvalidArgument, "invalid decide_before")
	}
	last := before.AsTime()
	if !now.Before(last.Add(ClockSkew)) {
		return time.Time{}, expired("no server decides the request any more, because an earlier outcome may be forgotten")
	}
	if !now.Before(last) {
		return time.Time{}, undecided("the time to decide the request is over on this server, and may not be on another one yet")
	}
	if !end.IsZero() && last.After(end) {
		end = last
	}
	return end, nil
}

// PreparedWindow is what a commit and a lookup say about when their request may
// be decided.
type PreparedWindow interface {
	GetPrepared() bool
	HasDecideBefore() bool
	GetDecideBefore() *timestamppb.Timestamp
}

// Held returns when an outcome may be forgotten once the request r has found
// it, or the zero time for never, and whether that is later than expires, the
// time it has now. The same command can have been decided without preparing it,
// and its outcome would then go while the prepared request may still be decided.
//
// The Cell must store the later time before it answers r with the outcome.
func Held(r PreparedWindow, expires time.Time) (time.Time, bool) {
	switch {
	case !r.GetPrepared() || expires.IsZero():
		return expires, false
	case !r.HasDecideBefore():
		return time.Time{}, true
	case r.GetDecideBefore().CheckValid() != nil:
		return expires, false
	}
	last := r.GetDecideBefore().AsTime()
	if !last.After(expires) {
		return expires, false
	}
	return last, true
}

// NotHeld is the error for an outcome that went before the Cell could keep it
// for the prepared request that found it.
func NotHeld() error {
	return connect.NewError(connect.CodeUnavailable, "the outcome of the command was forgotten while it was looked up")
}
