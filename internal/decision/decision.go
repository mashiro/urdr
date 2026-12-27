// Package decision keeps the recorded rejection of a command apart from every
// other error.
//
// An error is a recorded rejection only when this package marked it in this process
// (Recorded). The mark is a cause, which never crosses an RPC.
package decision

import (
	"crypto/sha256"
	"errors"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
)

// Digest is the SHA-256 of a request without its command ID. The ID may be
// assigned by the caller or a reaction.
func Digest[C proto.Message](request C, setCommandID func(C, string)) ([]byte, error) {
	payload := proto.CloneOf(request)
	if setCommandID != nil {
		setCommandID(payload, "")
	}
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(payload)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(data)
	return hash[:], nil
}

// mark is the cause that tells what an error proves about the command. The
// outermost mark of an error counts, and an empty one proves nothing.
type mark struct {
	// rejected is set for the rejection that the Cell recorded.
	rejected bool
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

// Recorded marks an error as the rejection that the Cell recorded.
func Recorded(err *connect.Error) *connect.Error { return err.WithCause(&mark{rejected: true}) }

// Refused marks the error of a Cell that will never take the command, because
// its ID belongs to another one or its stream is deleted. That is no decision.
func Refused(err *connect.Error) *connect.Error { return err.WithCause(&mark{refused: true}) }

// Final reports whether sending the command that err answers again can only
// give the same answer.
func Final(err error) bool {
	m, ok := errors.AsType[*mark](err)
	return ok && (m.rejected || m.refused)
}

// Rejected reports whether err is a recorded rejection.
func Rejected(err error) bool {
	m, ok := errors.AsType[*mark](err)
	return ok && m.rejected
}

// Undecided returns err as an error that proves no decision of the running
// command. An error of the application may wrap the recorded rejection of
// another command. It keeps the code, message and details, and err as the cause.
func Undecided(err error) error {
	if _, marked := errors.AsType[*mark](err); !marked {
		return err
	}
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		return &mark{err: err}
	}
	// WithCause would keep the mark of ce before this one.
	plain := connect.NewError(ce.Code(), ce.Message())
	for _, d := range ce.Details() {
		plain = plain.WithDetail(d)
	}
	if ce.IsRemote() {
		plain = plain.WithRemote()
	}
	return plain.WithCause(&mark{err: err})
}
