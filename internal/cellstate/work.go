package cellstate

import (
	"strings"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

// DeliveredSteps validates a change of the steps of a delivered event before
// the adapter looks up the grant. It returns the write that Granted.CheckSteps
// allows.
func DeliveredSteps(c interface {
	Shards() int
	ShardOf(string) (int, error)
}, r *v.ApplyDeliveryRequest,
) (*v.ApplyStateRequest, error) {
	if !cellatomic.ValidName(r.GetSubscriber()) || r.GetGrantId() == "" || len(r.GetGrantId()) > 8192 || r.GetSourceEpoch() == "" ||
		r.GetPosition() == "" || len(r.GetChanges()) == 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid change because of a delivered event")
	}
	j, err := c.ShardOf(r.GetPosition())
	if err != nil {
		return nil, err
	}
	if err := Validate(c.Shards(), int32(j), Keys(r)...); err != nil {
		return nil, err
	}
	for _, change := range r.GetChanges() {
		if !strings.HasPrefix(change.GetKey(), StepPrefix(r.GetSubscriber(), r.GetPosition())) {
			return nil, connect.NewError(connect.CodeInvalidArgument, "a delivered event changes only its own steps")
		}
	}
	return v.ApplyStateRequest_builder{Shard: int32(j), Changes: r.GetChanges(), SourceEpoch: r.GetSourceEpoch()}.Build(), nil
}

// CheckSteps allows a Reactor to change the steps of the event at pos. It may
// finish an event that it has while the lane is paused. A fixed group has no
// handler without a processing ID, so this refuses it.
func (g Granted) CheckSteps(pos string) error {
	if _, err := g.handler(""); err != nil {
		return err
	}
	return g.skipped(pos)
}

// StaleSteps turns the refusal of a grant into one that a repeated call cannot
// get over. A worker repeats a change of its steps after Aborted, because
// another worker can have recorded the same step.
func StaleSteps(err error) error {
	if connect.CodeOf(err) == connect.CodeAborted {
		return connect.NewError(connect.CodeFailedPrecondition, "stale or expired grant")
	}
	return err
}
