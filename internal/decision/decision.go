// Package decision keeps the record of a committed command apart from every
// other error and response.
//
// Any error can carry the detail that describes a Decision. Only an error that
// this package marked in this process proves one (Recorded). The mark is a
// cause, which never crosses an RPC, so the receiver of a remote error checks
// the detail against its own request before it marks the error (Matches).
package decision

import (
	"crypto/sha256"
	"errors"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

var (
	resendName   = (*v.Resend)(nil).ProtoReflect().Descriptor().FullName()
	decisionName = (*v.Decision)(nil).ProtoReflect().Descriptor().FullName()
)

// field returns the first singular field of the named message type, or nil.
func field(m protoreflect.MessageDescriptor, name protoreflect.FullName) protoreflect.FieldDescriptor {
	fields := m.Fields()
	for i := range fields.Len() {
		f := fields.Get(i)
		if f.Message() != nil && !f.IsList() && !f.IsMap() && f.Message().FullName() == name {
			return f
		}
	}
	return nil
}

// HasResend reports whether requests of this type carry a Resend.
func HasResend(m protoreflect.MessageDescriptor) bool { return field(m, resendName) != nil }

// HasDecision reports whether responses of this type carry a Decision.
func HasDecision(m protoreflect.MessageDescriptor) bool { return field(m, decisionName) != nil }

// get returns the message in the field of the named type, or nil.
func get[M proto.Message](m proto.Message, name protoreflect.FullName) (found M, ok bool) {
	r := m.ProtoReflect()
	f := field(r.Descriptor(), name)
	if f == nil || !r.Has(f) {
		return found, false
	}
	found, ok = r.Get(f).Message().Interface().(M)
	return found, ok
}

// set puts value in the field of the named type, or clears it without one.
func set(m proto.Message, name protoreflect.FullName, value proto.Message) bool {
	r := m.ProtoReflect()
	f := field(r.Descriptor(), name)
	if f == nil {
		return false
	}
	if value == nil {
		r.Clear(f)
	} else {
		r.Set(f, protoreflect.ValueOfMessage(value.ProtoReflect()))
	}
	return true
}

// Resend returns the Resend of a request, or nil.
func Resend(request proto.Message) *v.Resend {
	r, _ := get[*v.Resend](request, resendName)
	return r
}

// SetResend puts the Resend in a request. It reports whether the request has
// a field for one.
func SetResend(request proto.Message, r *v.Resend) bool { return set(request, resendName, r) }

// ClearResend removes the Resend of a request.
func ClearResend(request proto.Message) { set(request, resendName, nil) }

// PlainRequest refuses a request with a Resend that arrived at the procedure of
// its command, or in a call of the application's own. It could as well have
// reached a server that does not look at the Resend.
func PlainRequest(request proto.Message, procedure string) error {
	if Resend(request) == nil {
		return nil
	}
	return connect.Errorf(connect.CodeInvalidArgument, "a prepared %s goes to urdr.v1.CommandService.ExecuteCommand and not to %s; use the generated client", request.ProtoReflect().Descriptor().FullName(), procedure)
}

// In returns the Decision of a response, or nil.
func In(response proto.Message) *v.Decision {
	d, _ := get[*v.Decision](response, decisionName)
	return d
}

// Set puts the Decision in a response that has a field for one.
func Set(response proto.Message, d *v.Decision) { set(response, decisionName, d) }

// Digest is the SHA-256 of a request without its command ID and Resend. The
// ID may be assigned by the caller or a reaction.
func Digest[C proto.Message](request C, setCommandID func(C, string)) ([]byte, error) {
	payload := proto.CloneOf(request)
	if setCommandID != nil {
		setCommandID(payload, "")
	}
	ClearResend(payload)
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(payload)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(data)
	return hash[:], nil
}

// Matches reports whether a Decision is of the request that the Resend
// belongs to.
func Matches(d *v.Decision, r *v.Resend) bool {
	return d != nil && r != nil && r.GetSource() != "" && r.GetEpoch() != "" && r.GetCommandId() != "" &&
		d.GetSource() == r.GetSource() && d.GetEpoch() == r.GetEpoch() &&
		d.GetOperation() == r.GetOperation() && d.GetCommandId() == r.GetCommandId() &&
		(len(r.GetInputDigest()) == 0 || string(d.GetInputDigest()) == string(r.GetInputDigest())) &&
		(d.GetOutcome() == v.Decision_OUTCOME_ACCEPTED || d.GetOutcome() == v.Decision_OUTCOME_REJECTED)
}

// mark is the cause that tells what an error proves about the command. The
// outermost mark of an error counts, and an empty one proves nothing.
type mark struct {
	// decision is the record of a committed command.
	decision *v.Decision
	// refused is set when the Cell will never take this command.
	refused bool
	err     error
}

func (m *mark) Error() string {
	if m.err != nil {
		return m.err.Error()
	}
	return "answer of the Cell to a command"
}

func (m *mark) Unwrap() error { return m.err }

// Recorded marks an error as the committed rejection that d describes, and
// adds the detail for d unless the error has it.
func Recorded(err *connect.Error, d *v.Decision) *connect.Error {
	if !detailed(err, decisionName) {
		detail, e := connectproto.NewErrorDetail(d)
		if e != nil {
			return err
		}
		err = err.WithDetail(detail)
	}
	return err.WithCause(&mark{decision: d})
}

// Of returns the Decision that err was marked with (Recorded).
func Of(err error) (*v.Decision, bool) {
	m, ok := errors.AsType[*mark](err)
	if !ok || m.decision == nil {
		return nil, false
	}
	return m.decision, true
}

// Refused marks the error of a Cell that will never take the command, because
// its ID belongs to another one or its stream is deleted. That is no decision.
func Refused(err *connect.Error) *connect.Error { return err.WithCause(&mark{refused: true}) }

// Final reports whether sending the command that err answers again can only
// give the same answer.
func Final(err error) bool {
	m, ok := errors.AsType[*mark](err)
	return ok && (m.decision != nil || m.refused)
}

// Rejected reports whether err is a recorded rejection.
func Rejected(err error) bool {
	d, ok := Of(err)
	return ok && d.GetOutcome() == v.Decision_OUTCOME_REJECTED
}

// detailed reports whether err has a detail of the named type.
func detailed(err *connect.Error, name protoreflect.FullName) bool {
	if err == nil {
		return false
	}
	for _, d := range err.Details() {
		if d.Type == string(name) {
			return true
		}
	}
	return false
}

// detail decodes the only detail of the named type. Two are ambiguous and
// neither is returned.
func detail(err error, name protoreflect.FullName, into proto.Message) bool {
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok || ce == nil {
		return false
	}
	found := false
	for _, d := range ce.Details() {
		if d.Type != string(name) {
			continue
		}
		if found || proto.Unmarshal(d.Value, into) != nil {
			return false
		}
		found = true
	}
	return found
}

// Claimed returns the Decision that an error's detail describes. The error may
// come from anywhere, so compare it with the request (Matches).
func Claimed(err error) *v.Decision {
	d := new(v.Decision)
	if !detail(err, decisionName, d) {
		return nil
	}
	return d
}

// Vetted returns the error for a response. It keeps the detail for a Decision
// only if this process confirmed it.
func Vetted(err error) error {
	claimed := Claimed(err)
	if claimed == nil {
		if ce, ok := errors.AsType[*connect.Error](err); !ok || !detailed(ce, decisionName) {
			return err
		}
		return Undecided(err)
	}
	if d, ok := Of(err); ok && proto.Equal(d, claimed) {
		return err
	}
	return Undecided(err)
}

// Undecided returns err as an error that proves no decision of the running
// command. An error of the application may wrap the recorded rejection of
// another command, or a remote error that claims one. It keeps the code,
// message and other details, and err as the cause.
func Undecided(err error) error {
	if err == nil {
		return nil
	}
	ce, ok := errors.AsType[*connect.Error](err)
	claims := ok && detailed(ce, decisionName)
	if _, marked := errors.AsType[*mark](err); !marked && !claims {
		return err
	}
	if !ok {
		return &mark{err: err}
	}
	plain := connect.NewError(ce.Code(), ce.Message())
	for _, d := range ce.Details() {
		if d.Type != string(decisionName) {
			plain = plain.WithDetail(d)
		}
	}
	if ce.IsRemote() {
		plain = plain.WithRemote()
	}
	return plain.WithCause(&mark{err: err})
}
