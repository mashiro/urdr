// Package httpjson calls urdr's commands and queries from a handler of
// any web framework (Echo, Gin, chi, net/http) over plain HTTP with JSON,
// as a Connect server would answer them: it is the HTTP side of an
// application whose domain urdr holds, apart from urdr itself.
//
// A command's Execute and a query's urdr.Handler are plain Go functions;
// Handle reads the request message from a POST's body, checks it, calls
// one and writes its answer, HandleQuery does the same for a query that
// may be read with GET too, and Status gives the HTTP status of an error
// for a handler that does those steps itself.
package httpjson

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"os"
	"strings"
	"syscall"

	"buf.build/go/protovalidate"
	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectgzip"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/decision"
)

// MaxBytes is the largest request body Handle and HandleQuery read,
// before and after decompressing it: Connect's default limit on a
// message.
const MaxBytes = 4 << 20

// codec reads and writes messages as a Connect server does: protojson,
// with unknown fields ignored when reading.
var codec = connectproto.NewJSONCodec()

// Handle answers a POST request with a command's or a query's handler
// (urdr.Respond, or the generated Respond<Service><RPC>, makes one of a
// command), as a Connect server answers the same request. It reads the
// body as the request message's JSON (protojson, unknown fields ignored,
// at most MaxBytes; gzip when Content-Encoding says so, though a body
// marked gzip that is not is read as it is, for a framework's middleware
// that decompressed it), sets fields with the fill functions in order
// (from the path, say), checks the message against its protovalidate
// rules, calls h with the request's context, and writes the response
// message's JSON with 200. A failure is answered with Status's status and
// Connect's JSON error ({"code": "not_found", "message": "..."}, with its
// details), without the message where a Connect server sends none: another
// service's error, and an error that is not a *connect.Error.
//
// As Connect does, it answers another method 405, and a body sent as
// anything but application/json (UTF-8) 415, so that a page of another
// site cannot run a command without a CORS preflight. A request with a
// urdr.v1.Resend is refused, because it belongs to urdr.v1.CommandService. A
// query that may also be read with GET is served with HandleQuery.
func Handle[Q, R proto.Message](w http.ResponseWriter, r *http.Request, h urdr.Handler[Q, R], fill ...func(Q)) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	handle(w, r, h, fill)
}

// HandleQuery is Handle for a query, which has no side effects: it
// answers a GET request too, which has no body, the fill functions making
// the whole request message (from the path and the query string, say).
// A GET with a body is answered 415, and another method than GET and POST
// 405. Serve no command with it: a page of another site can send a GET
// without asking first.
func HandleQuery[Q, R proto.Message](w http.ResponseWriter, r *http.Request, h urdr.Handler[Q, R], fill ...func(Q)) {
	switch r.Method {
	case http.MethodPost:
		handle(w, r, h, fill)
	case http.MethodGet:
		if hasBody(r) {
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
		respond(w, r, newMessage[Q](), h, fill)
	default:
		w.Header().Set("Allow", http.MethodGet+", "+http.MethodPost)
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// handle answers a POST request: it reads the message from the body and
// responds.
func handle[Q, R proto.Message](w http.ResponseWriter, r *http.Request, h urdr.Handler[Q, R], fill []func(Q)) {
	if !isJSON(r.Header.Get("Content-Type")) {
		w.Header().Set("Accept-Post", "application/json")
		w.WriteHeader(http.StatusUnsupportedMediaType)
		return
	}
	req := newMessage[Q]()
	if err := read(r, req); err != nil {
		writeError(w, err)
		return
	}
	if err := decision.PlainRequest(req, r.URL.Path); err != nil {
		writeError(w, err)
		return
	}
	respond(w, r, req, h, fill)
}

// respond fills and checks the request message, calls h and writes what
// it answered.
func respond[Q, R proto.Message](w http.ResponseWriter, r *http.Request, req Q, h urdr.Handler[Q, R], fill []func(Q)) {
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
	var body bytes.Buffer
	if err := codec.MarshalWrite(r.Context(), &body, res); err != nil {
		writeError(w, connect.Errorf(connect.CodeInternal, "marshal message: %s", err).WithCause(err))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body.Bytes())
}

// newMessage returns a new, empty message of the type Q points to.
func newMessage[Q proto.Message]() Q {
	var zero Q
	return zero.ProtoReflect().Type().New().Interface().(Q)
}

// hasBody reports whether a request has a body, reading one byte when
// its length is unknown, as Connect does for a GET.
func hasBody(r *http.Request) bool {
	if r.ContentLength >= 0 {
		return r.ContentLength > 0
	}
	var b [1]byte
	n, _ := r.Body.Read(b[:])
	return n > 0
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
	err = decision.Vetted(err)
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

// isJSON reports whether a Content-Type header names JSON as Connect
// takes it: application/json, whose parameters are ignored except that a
// charset must be UTF-8.
func isJSON(contentType string) bool {
	t, params, err := mime.ParseMediaType(contentType)
	if err != nil || t != "application/json" {
		return false
	}
	charset, ok := params["charset"]
	return !ok || strings.EqualFold(charset, "utf-8")
}

// read reads the request body into the message, as a Connect server
// reads a unary request's.
func read(r *http.Request, msg proto.Message) error {
	gzipped := false
	switch encoding := r.Header.Get("Content-Encoding"); encoding {
	case "", "identity":
	case "gzip":
		gzipped = true
	default:
		return connect.Errorf(connect.CodeUnimplemented, "unknown compression %q: supported encodings are gzip", encoding)
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, MaxBytes+1))
	if err != nil {
		return readFailure(r, err, len(data))
	}
	if len(data) > MaxBytes {
		return connect.Errorf(connect.CodeResourceExhausted, "message is larger than configured max %d", MaxBytes)
	}
	// A framework's middleware may have decompressed the body and left the
	// header: JSON never begins with gzip's magic bytes.
	if gzipped && bytes.HasPrefix(data, []byte{0x1f, 0x8b}) {
		if data, err = decompress(data); err != nil {
			return err
		}
	}
	if err := codec.UnmarshalRead(r.Context(), bytes.NewReader(data), msg); err != nil {
		return connect.Errorf(connect.CodeInvalidArgument, "unmarshal message: %s", err).WithCause(err)
	}
	return nil
}

// gzipCodec decompresses request bodies, reusing its readers.
var gzipCodec = connectgzip.New()

// decompress decompresses a gzip body as a Connect server does, with its
// error texts, to at most MaxBytes.
func decompress(data []byte) ([]byte, error) {
	zr, err := gzipCodec.Decompress(bytes.NewReader(data))
	if err != nil {
		return nil, connect.Errorf(connect.CodeInvalidArgument, "get decompressor: %s", err).WithCause(err)
	}
	defer func() { _ = zr.Close() }()
	out, err := io.ReadAll(io.LimitReader(zr, MaxBytes+1))
	if err != nil {
		return nil, connect.Errorf(connect.CodeInvalidArgument, "decompress: %s", err).WithCause(err)
	}
	if len(out) > MaxBytes {
		return nil, connect.Errorf(connect.CodeResourceExhausted, "message is larger than configured max %d", MaxBytes)
	}
	return out, nil
}

// readFailure is a failure to read the request body after n bytes, as
// Connect answers it: a body over a limit an http.MaxBytesReader set is
// ResourceExhausted, one that timed out DeadlineExceeded, one the client
// stopped sending Canceled, and any other Unknown.
func readFailure(r *http.Request, err error, n int) error {
	if ce, ok := errors.AsType[*connect.Error](err); ok && ce != nil {
		return ce
	}
	if mbe, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return connect.Errorf(connect.CodeResourceExhausted, "read first %d bytes of message: exceeded %d byte http.MaxBytesReader limit", n, mbe.Limit)
	}
	switch msg := err.Error(); {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, os.ErrDeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, msg).WithCause(err)
	case errors.Is(err, context.Canceled), errors.Is(err, syscall.EPIPE), errors.Is(err, syscall.ECONNRESET),
		msg == "client disconnected", msg == "http2: stream closed": // HTTP/2's, as Connect tells them
		return connect.NewError(connect.CodeCanceled, msg).WithCause(err)
	}
	switch ctxErr := r.Context().Err(); {
	case errors.Is(ctxErr, context.Canceled):
		return connect.NewError(connect.CodeCanceled, err.Error()).WithCause(err)
	case errors.Is(ctxErr, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, err.Error()).WithCause(err)
	}
	return connect.Errorf(connect.CodeUnknown, "read message: %s", err).WithCause(err)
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

// newWireDetail is the detail as the Connect protocol's JSON error holds
// it.
func newWireDetail(d *connect.ErrorDetail) wireDetail {
	wire := wireDetail{Type: d.Type, Value: base64.RawStdEncoding.EncodeToString(d.Value)}
	if json.Valid(d.Debug) {
		wire.Debug = d.Debug
	} else if msg, err := connectproto.ErrorDetailToAny(d).UnmarshalNew(); err == nil {
		var debug bytes.Buffer
		if err := codec.MarshalWrite(context.Background(), &debug, msg); err == nil {
			wire.Debug = debug.Bytes()
		}
	}
	return wire
}
