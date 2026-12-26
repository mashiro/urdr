package cellatomic

import (
	"strings"

	"connectrpc.com/connect/v2"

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
	HasEffect() bool
	GetCommandId() string
}, stream store.StreamRef) store.StreamRef {
	if r.HasEffect() {
		return store.StreamRef{ID: r.GetCommandId()}
	}
	return stream
}

// EffectPrefix begins the command ID of every effect, and of nothing else: the
// IDs of an application have their own prefix.
const EffectPrefix = "reaction/"

// checkEffect refuses an effect with what belongs to other kinds of command IDs,
// and one that is not marked as such. An App of an earlier urdr sends that to a
// Cell server. Decided under its stream, it would not be found again.
func checkEffect(r *v.CommitDecisionRequest) error {
	if !r.HasEffect() && strings.HasPrefix(r.GetCommandId(), EffectPrefix) {
		return connect.NewError(connect.CodeFailedPrecondition, "the send does not say that it is an effect: update urdr in the application")
	}
	if !r.HasEffect() {
		return nil
	}
	if r.GetPrepared() || r.GetEphemeralOutcome() || r.GetFiring() || r.GetEffect().GetPosition() == "" || !ValidName(r.GetEffect().GetProcessingId()) {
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
