package urdr

import (
	"context"
	"errors"
	"net/http"
	"os"

	"connectrpc.com/connect/v2"
)

// HTTPStatus returns the HTTP status code for an error that a command's
// Execute, a query's Handler or another urdr call returned, for a handler
// of another web framework that calls them: the status a Connect server
// answers the error with in the Connect protocol. A *connect.Error has its
// code's status (FailedPrecondition and InvalidArgument, a rejection's
// usual codes, are 400; NotFound 404; AlreadyExists and Aborted 409;
// Unavailable 503; Internal, a failure, 500), unless another service
// answered it (IsRemote): an error the application got from an RPC it
// made is 500. Any other error is 499 when it is context.Canceled, 504
// when it is context.DeadlineExceeded or os.ErrDeadlineExceeded, and 500
// otherwise. A nil error is 200.
func HTTPStatus(err error) int {
	if err == nil {
		return http.StatusOK
	}
	if ce, ok := errors.AsType[*connect.Error](err); ok && ce != nil {
		if ce.IsRemote() {
			return http.StatusInternalServerError
		}
		return httpStatus(ce.Code())
	}
	switch {
	case errors.Is(err, context.Canceled):
		return httpStatus(connect.CodeCanceled)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, os.ErrDeadlineExceeded):
		return httpStatus(connect.CodeDeadlineExceeded)
	}
	return http.StatusInternalServerError
}

// httpStatus is the HTTP status of a unary RPC failing with the code, in
// the Connect protocol (https://connectrpc.com/docs/protocol/#error-codes).
func httpStatus(code connect.Code) int {
	switch code {
	case connect.CodeCanceled:
		return 499 // Client Closed Request, which net/http has no name for
	case connect.CodeInvalidArgument, connect.CodeFailedPrecondition, connect.CodeOutOfRange:
		return http.StatusBadRequest
	case connect.CodeDeadlineExceeded:
		return http.StatusGatewayTimeout
	case connect.CodeNotFound:
		return http.StatusNotFound
	case connect.CodeAlreadyExists, connect.CodeAborted:
		return http.StatusConflict
	case connect.CodePermissionDenied:
		return http.StatusForbidden
	case connect.CodeResourceExhausted:
		return http.StatusTooManyRequests
	case connect.CodeUnimplemented:
		return http.StatusNotImplemented
	case connect.CodeUnavailable:
		return http.StatusServiceUnavailable
	case connect.CodeUnauthenticated:
		return http.StatusUnauthorized
	case connect.CodeUnknown, connect.CodeInternal, connect.CodeDataLoss:
		return http.StatusInternalServerError
	}
	return http.StatusInternalServerError
}
