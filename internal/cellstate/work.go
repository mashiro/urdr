package cellstate

import (
	"context"
	"strings"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

// actionSteps starts the key of every step of an Action. Component never
// returns a percent sign before a colon, so no Reactor has the same root.
const actionSteps = "step/%:"

// WorkSteps groups the completed steps of a delivered event. The steps of an
// Action belong to the processing ID and not to the group, so that they survive
// a new owner.
func WorkSteps(w *v.DeliveredWork) string {
	if id := w.GetProcessingId(); id != "" {
		return actionSteps + Component(id) + "/" + w.GetPosition() + "/"
	}
	return StepPrefix(w.GetSubscriber(), w.GetPosition())
}

// CheckWork validates a change because of a delivered event before the adapter
// looks up the grant. Only steps of the event and timers can change with it.
func CheckWork(c interface {
	Shards() int
	ShardOf(string) (int, error)
}, r *v.ApplyDeliveryRequest,
) error {
	w := r.GetWork()
	if !cellatomic.ValidName(w.GetSubscriber()) || w.GetGrantId() == "" || len(w.GetGrantId()) > 8192 || w.GetSourceEpoch() == "" ||
		w.GetPosition() == "" || w.GetProcessingId() != "" && !cellatomic.ValidName(w.GetProcessingId()) || len(r.GetChanges()) == 0 {
		return connect.NewError(connect.CodeInvalidArgument, "invalid change because of a delivered event")
	}
	if err := Validate(c.Shards(), r.GetShard(), Keys(r)...); err != nil {
		return err
	}
	j, err := c.ShardOf(w.GetPosition())
	if err != nil {
		return err
	}
	for _, change := range r.GetChanges() {
		k := change.GetKey()
		step := strings.HasPrefix(k, WorkSteps(w)) && int(r.GetShard()) == j
		if !step && !strings.HasPrefix(k, TimerPrefix) && !strings.HasPrefix(k, duePrefix) {
			return connect.NewError(connect.CodeInvalidArgument, "a delivered event changes only its own steps and timers")
		}
	}
	return nil
}

// WorkFailure is the key of the entry that WorkOwner takes. It says which
// events of the grant an operator skipped.
func WorkFailure(name string, catch *CatchUp) string {
	return Settlement{Name: name, CatchUp: catch}.Key()
}

// WorkOwner checks the event and the handler of the current grant in its
// transaction. The record is nil for a deleted event.
func WorkOwner(w *v.DeliveredWork, contractID string, stored, failure *v.StateEntry, rec *v.ClusterRecord, catch *CatchUp) error {
	if err := delivers(rec, catch); err != nil {
		return err
	}
	if failure.GetVersion() != 0 {
		var f Failure
		if err := Decode(failure, &f); err != nil {
			return err
		}
		if f.skips(w.GetPosition()) {
			return connect.NewError(connect.CodeFailedPrecondition, "an operator skipped the event")
		}
	}
	g, err := readContract(w.GetSubscriber(), stored)
	if err != nil {
		return err
	}
	if ContractID(g) != contractID {
		return ContractDamaged(w.GetSubscriber())
	}
	if action := g != nil && !g.GetView(); action != (w.GetProcessingId() != "") || action && !Processes(g, w.GetProcessingId(), rec.GetStreamType()) {
		return connect.NewError(connect.CodeFailedPrecondition, "the subscriber does not own this processing ID for the stream")
	}
	return nil
}

// Processes tells whether a group has the handler of a processing ID for the
// events of a stream type.
func Processes(g *v.GroupContract, id, streamType string) bool {
	for _, h := range g.GetHandlers() {
		if h.GetProcessingId() == id && h.GetStreamType() == streamType {
			return true
		}
	}
	return false
}

// delivers tells whether a grant hands out the event.
func delivers(rec *v.ClusterRecord, catch *CatchUp) error {
	if rec == nil {
		return connect.NewError(connect.CodeFailedPrecondition, "the triggering event was deleted")
	}
	if catch != nil && (catch.Stream != recordStream(rec) || rec.GetVersion() < catch.From || rec.GetVersion() > catch.Through) {
		return connect.NewError(connect.CodeInvalidArgument, "position outside the parked grant")
	}
	return nil
}

// StaleWork refuses a change under a grant that is not valid any more. A caller
// repeats a change after Aborted, so the code is another one.
func StaleWork() error {
	return connect.NewError(connect.CodeFailedPrecondition, "stale or expired grant")
}

// Changes returns the write of delivered work. Its caller has checked the grant.
func Changes(r *v.ApplyDeliveryRequest) *v.ApplyStateRequest {
	return v.ApplyStateRequest_builder{Shard: r.GetShard(), Changes: r.GetChanges(), SourceEpoch: r.GetWork().GetSourceEpoch()}.Build()
}

// Delivered is the state as a worker changes it because of a delivered event.
// Every write fails once the grant is not valid any more.
type Delivered struct {
	Storage
	Work *v.DeliveredWork
}

// ApplyState writes under the grant.
func (d Delivered) ApplyState(ctx context.Context, r *v.ApplyStateRequest) (*v.ApplyStateResponse, error) {
	_, err := d.ApplyDelivery(ctx, v.ApplyDeliveryRequest_builder{Work: d.Work, Shard: r.GetShard(), Changes: r.GetChanges()}.Build())
	if err != nil {
		return nil, err
	}
	return &v.ApplyStateResponse{}, nil
}
