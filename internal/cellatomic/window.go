package cellatomic

import (
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// ClockSkew is how far the clocks of two processes of a Cell may be apart. The
// rules below keep a prepared request from being decided twice, or after it
// was reported as expired, only within it.
//
// With decide_before d and an outcome that expires at e, which is d or later:
//
//   - a process decides the request before d by its own clock, and reports
//     until then that it has no outcome,
//   - a process reports the request as expired from d+ClockSkew by its clock,
//     when no other one starts to decide it any more, and after it made sure
//     that none that started before still commits (Unsettled), and
//   - a process removes the outcome from e+ClockSkew by its clock, when every
//     other one has stopped to decide the request.
const ClockSkew = time.Minute

func expired(format string, args ...any) error {
	return WithReason(connect.Errorf(connect.CodeFailedPrecondition, format, args...), ResendExpiredReason)
}

func tooShort(format string, args ...any) error {
	return WithReason(connect.Errorf(connect.CodeFailedPrecondition, format, args...), RetentionTooShortReason)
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
// of a decision that it commits now, or the zero time for never. It refuses a
// prepared request that could be sent again after that. A committed firing is
// tried until a worker records that it is done, however long the workers were
// down, so its outcome stays.
//
// The caller must judge by the same clock, and not later, whether the outcome
// of an earlier attempt has expired. An attempt that is allowed here then
// finds it.
func OutcomeExpiry(r *v.CommitDecisionRequest, now time.Time, retention time.Duration) (time.Time, error) {
	var end time.Time
	if retention > 0 && !r.GetFiring() {
		end = now.Add(retention)
	}
	if !r.GetPrepared() {
		return end, nil
	}
	if !r.HasDecideBefore() {
		if retention > 0 {
			return end, tooShort("the request was prepared for a server that never forgets an outcome, and this one does after %v", retention)
		}
		return end, nil
	}
	before := r.GetDecideBefore()
	if before.CheckValid() != nil {
		return end, connect.NewError(connect.CodeInvalidArgument, "invalid decide_before")
	}
	last := before.AsTime()
	if !now.Before(last.Add(ClockSkew)) {
		return end, expired("no server decides the request any more, because an earlier outcome may be forgotten")
	}
	if !now.Before(last) {
		return end, undecided("the time to decide the request is over on this server, and may not be on another one yet")
	}
	if retention > 0 {
		// Keep the outcome for the request, but not for as long as any caller
		// asks. The request becomes decidable when its time is near enough.
		if last.After(end.Add(ClockSkew)) {
			return end, tooShort("the request may be sent for longer than this server keeps an outcome (%v)", retention)
		}
		if last.After(end) {
			end = last
		}
	}
	return end, nil
}
