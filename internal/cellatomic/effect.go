package cellatomic

import (
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// Home returns where the Cell keeps the outcome of a request on the stream:
// under the stream and the command ID, or for an effect under its ID alone. No
// stream has an empty type, so the two never meet.
//
// A Cell may take a stream without decisions for one without outcomes. That says
// nothing about an effect, whose outcome can be of another stream.
func Home(r interface {
	GetEffect() bool
	GetCommandId() string
}, stream store.StreamRef) store.StreamRef {
	if r.GetEffect() {
		return store.StreamRef{ID: r.GetCommandId()}
	}
	return stream
}

// checkEffect refuses an effect with what belongs to other kinds of command IDs.
func checkEffect(r *v.CommitDecisionRequest) error {
	if r.GetEffect() && (r.GetPrepared() || r.GetEphemeralOutcome() || r.GetFiring()) {
		return invalid()
	}
	return nil
}

// Adopted describes a decided command for the request of another one that has
// the same effect.
func Adopted(command string, refs []store.StreamRef, versions []uint64) *v.AdoptedOutcome {
	streams := make([]*v.AdoptedOutcome_Stream, len(refs))
	for i, ref := range refs {
		streams[i] = v.AdoptedOutcome_Stream_builder{StreamType: ref.Type, StreamId: ref.ID, Version: versions[i]}.Build()
	}
	return v.AdoptedOutcome_builder{Command: command, Streams: streams}.Build()
}
