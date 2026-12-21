package engine

import (
	"context"
	"errors"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/proto"
)

// MarshalRejection encodes a command rejection as a google.rpc.Status.
func MarshalRejection(rej *connect.Error) ([]byte, error) {
	status := &statuspb.Status{Code: int32(rej.Code()), Message: rej.Message()}
	for _, detail := range rej.Details() {
		status.Details = append(status.Details, connectproto.ErrorDetailToAny(detail))
	}
	return proto.Marshal(status)
}

// UnmarshalRejection restores a recorded rejection and its ordered details.
func UnmarshalRejection(data []byte) (*connect.Error, error) {
	status := new(statuspb.Status)
	if err := proto.Unmarshal(data, status); err != nil {
		return nil, err
	}
	rejection := connect.NewError(connect.Code(status.GetCode()), status.GetMessage())
	for _, a := range status.GetDetails() {
		detail, err := connectproto.NewErrorDetail(a)
		if err != nil {
			return nil, err
		}
		rejection = rejection.WithDetail(detail)
	}
	return rejection, nil
}

// Rejection returns err as a *connect.Error (wrapping non-Connect errors as
// Internal, or Canceled/DeadlineExceeded for context errors).
func Rejection(err error) *connect.Error {
	if cerr := new(connect.Error); errors.As(err, &cerr) {
		return cerr
	}
	if code, ok := ContextCode(err); ok {
		return connect.NewError(code, err.Error()).WithCause(err)
	}
	return connect.NewError(connect.CodeInternal, "internal error").WithCause(err)
}

// Failure wraps an infrastructure error into a non-decision Connect error.
func Failure(err error) *connect.Error {
	if code, ok := ContextCode(err); ok {
		return connect.NewError(code, err.Error()).WithCause(err)
	}
	return connect.NewError(connect.CodeInternal, "internal error").WithCause(err)
}

// ContextCode maps context cancellation/deadline to its Connect code.
func ContextCode(err error) (connect.Code, bool) {
	switch {
	case errors.Is(err, context.Canceled):
		return connect.CodeCanceled, true
	case errors.Is(err, context.DeadlineExceeded):
		return connect.CodeDeadlineExceeded, true
	}
	return 0, false
}

// IsDecision reports whether code is a domain decision recorded under a
// command id rather than a transient failure.
func IsDecision(code connect.Code) bool {
	switch code {
	case connect.CodeCanceled, connect.CodeUnknown, connect.CodeDeadlineExceeded,
		connect.CodeAborted, connect.CodeInternal, connect.CodeUnavailable:
		return false
	case connect.CodeInvalidArgument, connect.CodeNotFound, connect.CodeAlreadyExists,
		connect.CodePermissionDenied, connect.CodeResourceExhausted, connect.CodeFailedPrecondition,
		connect.CodeOutOfRange, connect.CodeUnimplemented, connect.CodeDataLoss, connect.CodeUnauthenticated:
		return true
	default:
		return true
	}
}
