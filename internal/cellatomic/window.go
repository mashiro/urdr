package cellatomic

import (
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// clockSlack is how far a request's decide_before may lie beyond what this
// Cell would give it now, because another process with another clock did.
const clockSlack = time.Minute

func expired(format string, args ...any) error {
	return WithReason(connect.Errorf(connect.CodeFailedPrecondition, format, args...), ResendExpiredReason)
}

// CheckLookupWindow refuses a lookup that found no outcome when the Cell may have
// forgotten it. The outcome of a prepared request is kept until decide_before
// at least, and none is committed from then on.
func CheckLookupWindow(r *v.LookupDecisionRequest, now time.Time) error {
	if r.HasDecideBefore() && !now.Before(r.GetDecideBefore().AsTime()) {
		return expired("the request has no outcome, or the server has forgotten it since")
	}
	return nil
}

// OutcomeExpiry returns when a Cell with the retention may forget the outcome
// of a decision that it commits now, or the zero time for never. It refuses a
// prepared request that could be sent again after that.
//
// The caller must judge by the same clock, and not later, whether the outcome
// of an earlier attempt has expired. An attempt that is allowed here then
// finds it.
func OutcomeExpiry(r *v.CommitDecisionRequest, now time.Time, retention time.Duration) (time.Time, error) {
	var end time.Time
	if retention > 0 {
		end = now.Add(retention)
	}
	if !r.GetPrepared() {
		return end, nil
	}
	if !r.HasDecideBefore() {
		if retention > 0 {
			return end, expired("the request was prepared for a server that never forgets an outcome, and this one does after %v", retention)
		}
		return end, nil
	}
	before := r.GetDecideBefore()
	if before.CheckValid() != nil {
		return end, connect.NewError(connect.CodeInvalidArgument, "invalid decide_before")
	}
	last := before.AsTime()
	if !now.Before(last) {
		return end, expired("the server no longer decides the request, because it may have forgotten an earlier outcome")
	}
	if retention > 0 {
		if last.After(end.Add(clockSlack)) {
			return end, expired("the request may be sent again for longer than this server keeps an outcome (%v)", retention)
		}
		if last.After(end) {
			end = last
		}
	}
	return end, nil
}
