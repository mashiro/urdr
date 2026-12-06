// Package httpjson calls urdr's commands and queries from a handler of
// any web framework (Echo, Gin, chi, net/http) over plain HTTP with JSON,
// as a Connect server would answer them: it is the HTTP side of an
// application whose domain urdr holds, apart from urdr itself.
//
// A command's Execute and a query's urdr.Handler are plain Go functions;
// Handle reads the request message from the body, checks it, calls one
// and writes its answer, and Status gives the HTTP status of an error for
// a handler that does those steps itself.
package httpjson

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"os"

	"buf.build/go/protovalidate"
	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
)

// MaxBytes is the largest request body Handle reads: Connect's default
// limit on a message.
const MaxBytes = 4 << 20

// Handle answers an HTTP request with a command's or a query's handler
// (urdr.Respond makes one of a command). It reads the request body as the
// request message's JSON, as a Connect server does (protojson, unknown
// fields ignored, at most MaxBytes; an empty body is not JSON), sets
// fields with the fill functions in order (from the path, say), checks
// the message against its protovalidate rules, calls h with the request's
// context, and writes the response message's JSON with 200. A GET or HEAD
// request has no body to read; any other must be sent as
// application/json, or Handle answers 415, as Connect does, so that a
// page of another site cannot send one without asking first (CORS). A
// failure is answered with Status's status and Connect's JSON error
// ({"code": "not_found", "message": "..."}), without the message where a
// Connect server sends none: another service's error, and an error that
// is not a *connect.Error.
func Handle[Q, R proto.Message](w http.ResponseWriter, r *http.Request, h urdr.Handler[Q, R], fill ...func(Q)) {
	var zero Q
	req := zero.ProtoReflect().Type().New().Interface().(Q)
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		if !isJSON(r.Header.Get("Content-Type")) {
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
		if err := read(w, r, req); err != nil {
			writeError(w, err)
			return
		}
	}
	for _, f := range fill {
		f(req)
	}
	if err := protovalidate.Validate(req); err != nil {
		writeError(w, invalid(err))
		return
	}
	res, err := h(r.Context(), req)
	if err != nil {
		writeError(w, err)
		return
	}
	body, err := protojson.Marshal(res)
	if err != nil {
		writeError(w, connect.NewError(connect.CodeInternal, "the response could not be marshaled").WithCause(err))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

// Status returns the HTTP status code for an error that a command's
// Execute, a query's handler or another urdr call returned: the status a
// Connect server answers the error with in the Connect protocol. A
// *connect.Error has its code's status (FailedPrecondition and
// InvalidArgument, a rejection's usual codes, are 400; Unauthenticated
// 401; PermissionDenied 403; NotFound 404; AlreadyExists and Aborted 409;
// Unavailable 503; Internal, a failure, 500), unless another service
// answered it (IsRemote): an error the application got from an RPC it
// made is 500. Any other error is 499 when it is context.Canceled, 504
// when it is context.DeadlineExceeded or os.ErrDeadlineExceeded, and 500
// otherwise. A nil error is 200.
func Status(err error) int {
	if err == nil {
		return http.StatusOK
	}
	code, _, _ := answer(err)
	return httpStatus(code)
}

// answer is the code, message and details a Connect server answers a
// handler's error with: a *connect.Error's own, unless another service
// answered it (Internal, without its message or details); for any other
// error, Canceled or DeadlineExceeded when it is the context's end (or a
// deadline of the os package), else Unknown, without a message.
func answer(err error) (connect.Code, string, []*connect.ErrorDetail) {
	if ce, ok := errors.AsType[*connect.Error](err); ok && ce != nil {
		if ce.IsRemote() {
			return connect.CodeInternal, "", nil
		}
		return ce.Code(), ce.Message(), ce.Details()
	}
	switch {
	case errors.Is(err, context.Canceled):
		return connect.CodeCanceled, "", nil
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, os.ErrDeadlineExceeded):
		return connect.CodeDeadlineExceeded, "", nil
	}
	return connect.CodeUnknown, "", nil
}

// invalid is a request breaking its protovalidate rules, as
// connectrpc.com/validate answers it: InvalidArgument, with the
// violations as a detail.
func invalid(err error) *connect.Error {
	ce := connect.Errorf(connect.CodeInvalidArgument, "%s", err.Error()).WithCause(err)
	if ve, ok := errors.AsType[*protovalidate.ValidationError](err); ok {
		if detail, err := connectproto.NewErrorDetail(ve.ToProto()); err == nil {
			ce = ce.WithDetail(detail)
		}
	}
	return ce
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

// isJSON reports whether a Content-Type header names JSON.
func isJSON(contentType string) bool {
	t, _, err := mime.ParseMediaType(contentType)
	return err == nil && t == "application/json"
}

// read reads the request body into the message.
func read(w http.ResponseWriter, r *http.Request, msg proto.Message) error {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBytes))
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return connect.Errorf(connect.CodeResourceExhausted, "the request body is larger than %d bytes", MaxBytes)
	}
	if err != nil {
		return err
	}
	if len(body) == 0 {
		return connect.NewError(connect.CodeInvalidArgument, "the request body is empty, not the message's JSON")
	}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(body, msg); err != nil {
		return connect.NewError(connect.CodeInvalidArgument, "the request body is not the message's JSON: "+err.Error()).WithCause(err)
	}
	return nil
}

// writeError answers with the error as a Connect server does: the status
// Status gives it, and Connect's JSON error.
func writeError(w http.ResponseWriter, err error) {
	code, msg, details := answer(err)
	wire := wireError{Code: code, Message: msg}
	for _, d := range details {
		wire.Details = append(wire.Details, newWireDetail(d))
	}
	body, _ := json.Marshal(wire)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(httpStatus(code))
	_, _ = w.Write(body)
}

// wireError is the Connect protocol's JSON error.
type wireError struct {
	Code    connect.Code `json:"code"`
	Message string       `json:"message,omitempty"`
	Details []wireDetail `json:"details,omitempty"`
}

// wireDetail is an error detail in the Connect protocol's JSON error: the
// message's type, its bytes in unpadded base64, and its JSON when it can
// be made, for people reading it.
type wireDetail struct {
	Type  string          `json:"type"`
	Value string          `json:"value"`
	Debug json.RawMessage `json:"debug,omitempty"`
}

func newWireDetail(d *connect.ErrorDetail) wireDetail {
	wire := wireDetail{Type: d.Type, Value: base64.RawStdEncoding.EncodeToString(d.Value)}
	if json.Valid(d.Debug) {
		wire.Debug = d.Debug
	} else if msg, err := connectproto.ErrorDetailToAny(d).UnmarshalNew(); err == nil {
		if debug, err := protojson.Marshal(msg); err == nil {
			wire.Debug = debug
		}
	}
	return wire
}
