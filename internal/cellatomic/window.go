package cellatomic

import (
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// EffectRecheck is how long a Cell waits before it asks again whether the event
// of an effect is done, once the outcome could otherwise go.
const EffectRecheck = time.Hour

// EffectGrace is how long a Cell with this retention keeps the outcome of an effect
// after it saw that the event is done. A process that has lost its grant can still
// commit an attempt from before.
func EffectGrace(retention time.Duration) time.Duration { return max(retention, EffectRecheck) }

// OutcomeExpiry returns when a Cell with the retention may forget the outcome
// of a decision that it commits now, or the zero time for never. A committed
// firing is tried until a worker records that it is done, however long the
// workers were down, so its outcome stays.
//
// The caller must store the time with the decision, so that another retention
// does not change it.
func OutcomeExpiry(r *v.CommitDecisionRequest, now time.Time, retention time.Duration) time.Time {
	if retention <= 0 || r.GetFiring() {
		return time.Time{}
	}
	return now.Add(retention)
}
