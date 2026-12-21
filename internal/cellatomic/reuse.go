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
	err := connect.NewError(connect.CodeInvalidArgument, "command ID reused")
	if d, e := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Domain: idReusedDomain, Reason: idReusedReason}); e == nil {
		return err.WithDetail(d)
	}
	return err
}

// idReusedDomain and idReusedReason are the google.rpc.ErrorInfo of the
// error for a command id that was used for another command.
const idReusedDomain, idReusedReason = "urdr", "COMMAND_ID_REUSED"

// IDReused reports whether err is that of a command sent under the
// command id of another: the command was not decided on, and what was
// recorded under the id is another command's. The detail it is told by
// crosses an RPC.
func IDReused(err error) bool {
	var ce *connect.Error
	if !errors.As(err, &ce) || ce.Code() != connect.CodeInvalidArgument {
		return false
	}
	for _, detail := range ce.Details() {
		if detail.Type != string((*errdetails.ErrorInfo)(nil).ProtoReflect().Descriptor().FullName()) {
			continue
		}
		info := new(errdetails.ErrorInfo)
		if proto.Unmarshal(detail.Value, info) == nil && info.GetDomain() == idReusedDomain && info.GetReason() == idReusedReason {
			return true
		}
	}
	return false
}
