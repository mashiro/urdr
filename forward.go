package urdr

import (
	"context"
	"errors"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
)

// Forward makes a trusted typed RPC method a local handler. It explicitly
// exposes the peer's Connect code, message and details as this service's public
// error contract. Connect otherwise hides remote verdicts returned by handlers.
// HTTP headers and trailers are not forwarded. Local errors and causes are
// preserved; Forward adds neither retries nor durable delivery. Use
// RemoteCommand.Send for commands sent by reactors.
func Forward[C, R proto.Message](call func(context.Context, C) (R, error)) Handler[C, R] {
	if call == nil {
		panic("urdr: Forward requires an RPC method")
	}
	return func(ctx context.Context, req C) (R, error) {
		response, err := call(ctx, req)
		return response, localVerdict(err)
	}
}

func localVerdict(err error) error {
	var remote *connect.Error
	if !errors.As(err, &remote) || !remote.IsRemote() {
		return err
	}
	verdict := connect.NewError(remote.Code(), remote.Message()).WithCause(err)
	for _, detail := range remote.Details() {
		verdict = verdict.WithDetail(detail)
	}
	return verdict
}
