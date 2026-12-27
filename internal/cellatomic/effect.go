package cellatomic

import (
	"strings"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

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

// SentEffect is the request that a Cell records in place of a command when an
// effect begins as a request to another application. It has no stream and no
// outcome. From then on no command is decided for the effect (EffectSent), and it
// stays for as long as an outcome would.
func SentEffect(s *v.EffectSend) *v.CommitDecisionRequest {
	return v.CommitDecisionRequest_builder{Command: s.GetResend().GetOperation(), CommandId: EffectPrefix + s.GetResend().GetCommandId(),
		Effect: v.EffectSource_builder{Position: s.GetPosition(), ProcessingId: s.GetProcessingId()}.Build()}.Build()
}

// SameSend reports whether both are the same send. The record of a decided one is
// without the request (cellstate.DecideSend), and the digest in its Resend stands for it.
func SameSend(a, b *v.EffectSend) bool {
	if len(a.GetRequest()) == 0 || len(b.GetRequest()) == 0 {
		a, b = WithoutRequest(a), WithoutRequest(b)
	}
	return proto.Equal(a, b)
}

// WithoutRequest is what a decided send is kept as.
func WithoutRequest(s *v.EffectSend) *v.EffectSend {
	if len(s.GetRequest()) == 0 {
		return s
	}
	s = proto.CloneOf(s)
	s.SetRequest(nil)
	return s
}

// EffectSent refuses a command for an effect that has a SentEffect.
func EffectSent() error {
	return WithReason(connect.NewError(connect.CodeFailedPrecondition, "the effect began as a request to another application"), EffectSentReason)
}

// SendLost is of an effect with a SentEffect but without the record of the send.
func SendLost() error {
	return connect.NewError(connect.CodeDataLoss, "the record of a send is missing")
}
