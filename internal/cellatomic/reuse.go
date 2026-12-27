package cellatomic

import (
	"context"
	"errors"
	"strconv"
	"strings"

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

const (
	tokenExpiredReason   = "COMMAND_TOKEN_EXPIRED"
	tokenRestoredReason  = "COMMAND_TOKEN_RESTORED"
	cursorRestoredReason = "CURSOR_RESTORED"
	viewRestoredReason   = "VIEW_RESTORED"
)

// TokenExpired is the error for a genuine token after its query period.
func TokenExpired() *connect.Error {
	return WithReason(connect.NewError(connect.CodeFailedPrecondition, "the query period of the command token is over"), tokenExpiredReason)
}

// TokenRestored is the error for a genuine token of an earlier epoch.
func TokenRestored() *connect.Error {
	return WithReason(connect.NewError(connect.CodeInvalidArgument, "the command token is from before the database was restored"), tokenRestoredReason)
}

// IsTokenExpired reports whether err is TokenExpired, also from an RPC.
func IsTokenExpired(err error) bool { return HasReason(err, tokenExpiredReason) }

// IsTokenRestored reports whether err is TokenRestored, also from an RPC.
func IsTokenRestored(err error) bool { return HasReason(err, tokenRestoredReason) }

// CursorRestored is the error for a cursor of an earlier epoch.
func CursorRestored() *connect.Error {
	return WithReason(connect.NewError(connect.CodeInvalidArgument, "the cursor is from before the database was restored"), cursorRestoredReason)
}

// IsCursorRestored reports whether err is CursorRestored, also from an RPC.
func IsCursorRestored(err error) bool { return HasReason(err, cursorRestoredReason) }

// ViewRestored adds to err that the evidence of a tracked View and the Cell are
// on different sides of a restore.
func ViewRestored(err *connect.Error) *connect.Error { return WithReason(err, viewRestoredReason) }

// IsViewRestored reports whether err is from ViewRestored, also from an RPC.
func IsViewRestored(err error) bool { return HasReason(err, viewRestoredReason) }

// WithReason adds a detail that tells err from others of its code, also
// across an RPC.
func WithReason(err *connect.Error, reason string) *connect.Error {
	return withInfo(err, reason, nil)
}

func withInfo(err *connect.Error, reason string, more map[string]string) *connect.Error {
	if d, e := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Domain: reasonDomain, Reason: reason, Metadata: more}); e == nil {
		return err.WithDetail(d)
	}
	return err
}

// HasReason reports whether err carries the reason of WithReason.
func HasReason(err error, reason string) bool {
	return reason != "" && infoOf(err, reason).GetReason() != ""
}

// ReasonOf returns the first reason that err carries, or "".
func ReasonOf(err error) string { return infoOf(err, "").GetReason() }

// EventUnknown marks an error that comes from an event which the release does not know.
// need.Other stays unset, because only the caller knows. id is the stream that has the
// event, or empty for a list. source is of the Cell.
func EventUnknown(err *connect.Error, need EventNeed, id, source string) *connect.Error {
	return withInfo(err, EventUnknownReason, map[string]string{"event": need.String(), "stream": id, "source": source})
}

// UnknownEvent returns what EventUnknown added to err.
func UnknownEvent(err error) (need EventNeed, id, source string) {
	more := infoOf(err, EventUnknownReason).GetMetadata()
	need, _ = ParseEventNeed(more["event"])
	return need, more["stream"], more["source"]
}

// EventNeed is what an event of a group waits for: a worker that knows another event, of
// this stream type and with this number.
type EventNeed struct {
	Type   string
	Number int32
	// Code says that the worker has to handle the event itself. It is not enough that a
	// decision may leave out the event.
	Code bool
	// Other says that another stream has the event.
	Other bool
}

const (
	needCode  = "/code"
	needOther = "/other"
)

// String returns the name of the need (ParkedEvent.needs).
func (n EventNeed) String() string {
	name := n.Type + "/" + strconv.Itoa(int(n.Number))
	if n.Code {
		name += needCode
	}
	if n.Other {
		name += needOther
	}
	return name
}

// ParseEventNeed reads the name of a need. It can be of a release with other names.
func ParseEventNeed(name string) (n EventNeed, ok bool) {
	name, n.Other = strings.CutSuffix(name, needOther)
	name, n.Code = strings.CutSuffix(name, needCode)
	i := strings.LastIndexByte(name, '/')
	if i < 0 {
		return EventNeed{}, false
	}
	number, err := strconv.ParseInt(name[i+1:], 10, 32)
	if err != nil {
		return EventNeed{}, false
	}
	n.Type, n.Number = name[:i], int32(number)
	return n, true
}

// infoOf finds a specific detail, or the first one when want is empty.
// A refusal of a View can also say that it predates a restore.
func infoOf(err error, want string) *errdetails.ErrorInfo {
	var ce *connect.Error
	if !errors.As(err, &ce) {
		return nil
	}
	for _, detail := range ce.Details() {
		if detail.Type != string((*errdetails.ErrorInfo)(nil).ProtoReflect().Descriptor().FullName()) {
			continue
		}
		info := new(errdetails.ErrorInfo)
		if proto.Unmarshal(detail.Value, info) == nil && info.GetDomain() == reasonDomain && (want == "" || info.GetReason() == want) {
			return info
		}
	}
	return nil
}

// RestoredReason marks the error of Restored.
const RestoredReason = "DATABASE_RESTORED"

// Restored is the error of a Cell that was opened before its database was
// restored. The process must open the Cell again.
func Restored() *connect.Error {
	return WithReason(connect.NewError(connect.CodeFailedPrecondition, "the database was restored: open the Cell again"), RestoredReason)
}

// IsRestored reports whether err is Restored, also from an RPC.
func IsRestored(err error) bool { return HasReason(err, RestoredReason) }

// OtherEpoch is the error for a position whose epoch does not have its place in
// the log that the process knows.
func OtherEpoch() *connect.Error {
	return connect.NewError(connect.CodeInvalidArgument, "invalid position for cell").WithCause(errOtherEpoch)
}

var errOtherEpoch = errors.New("the epoch of the position does not have its place")

// Refusal returns the error for a token or a position of a request that the
// process refused with err. What the process knows about epochs is as old as the
// process. After a restore it would call new things old, and its caller would
// drop them. So when err depends on the epoch, current first asks the storage
// whether this process may still answer, and its error wins. Everything else
// needs no call.
func Refusal(ctx context.Context, err error, current func(context.Context) error) error {
	if errors.Is(err, errOtherEpoch) || IsTokenRestored(err) || IsTokenExpired(err) {
		if stale := current(ctx); stale != nil {
			return stale
		}
	}
	return err
}

// Isolated is the error of opening a database between a restore and Resume.
func Isolated() *connect.Error {
	return connect.NewError(connect.CodeFailedPrecondition, "the database is isolated after a restore: inspect and resume it with the recovery package")
}
