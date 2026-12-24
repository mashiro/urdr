package cellatomic

import (
	"errors"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/proto"
)

// ReusedID identifies a mismatched request even across an RPC boundary.
func ReusedID() *connect.Error {
	return WithReason(connect.NewError(connect.CodeInvalidArgument, "command ID reused"), IDReusedReason)
}

// reasonDomain and IDReusedReason are the google.rpc.ErrorInfo of the
// error for a command id that was used for another command.
const reasonDomain, IDReusedReason = "urdr", "COMMAND_ID_REUSED"

// IDReused reports whether err is that of a command sent under the
// command id of another: the command was not decided on, and what was
// recorded under the id is another command's. The detail it is told by
// crosses an RPC.
func IDReused(err error) bool {
	return connect.CodeOf(err) == connect.CodeInvalidArgument && HasReason(err, IDReusedReason)
}

// WithReason adds a detail that tells err from others of its code, also
// across an RPC.
func WithReason(err *connect.Error, reason string) *connect.Error {
	if d, e := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Domain: reasonDomain, Reason: reason}); e == nil {
		return err.WithDetail(d)
	}
	return err
}

// HasReason reports whether err carries the reason of WithReason.
func HasReason(err error, reason string) bool { return ReasonOf(err) == reason }

// ReasonOf returns the first reason that err carries, or "".
func ReasonOf(err error) string {
	var ce *connect.Error
	if !errors.As(err, &ce) {
		return ""
	}
	for _, detail := range ce.Details() {
		if detail.Type != string((*errdetails.ErrorInfo)(nil).ProtoReflect().Descriptor().FullName()) {
			continue
		}
		info := new(errdetails.ErrorInfo)
		if proto.Unmarshal(detail.Value, info) == nil && info.GetDomain() == reasonDomain {
			return info.GetReason()
		}
	}
	return ""
}
