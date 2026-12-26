package cellstate

import (
	"context"
	"time"

	"connectrpc.com/connect/v2"
)

// settleTime is how long a process that stops still ends what it holds.
const settleTime = 3 * time.Second

// Settling returns a context for the calls that take a grant or a firing, or end
// it. It goes on for a while after ctx ends, or after now if ctx has ended: a call
// that is cut off can leave a lease that nobody uses, and the other processes wait
// until it is over.
func Settling(ctx context.Context) (context.Context, func()) {
	settle, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		timer := time.AfterFunc(settleTime, cancel)
		context.AfterFunc(settle, func() { timer.Stop() })
	})
	return settle, func() { stop(); cancel() }
}

// EndLease makes a call that ends a lease, such as that of a grant, and makes it
// again while the Cell is unavailable, for as long as the lease can last. If the
// call never arrived, the lease would keep the work from every process until it is
// over. If only its answer was lost, the Cell answers the next one with Aborted,
// since no two leases have the same ID.
func EndLease[R, T any](ctx context.Context, lease time.Duration, call func(context.Context, R) (T, error), r R) (T, error) {
	end := time.Now().Add(lease)
	for wait := 30 * time.Millisecond; ; wait = min(2*wait, time.Second) {
		out, err := call(ctx, r)
		if connect.CodeOf(err) != connect.CodeUnavailable || time.Until(end) < wait {
			return out, err
		}
		select {
		case <-ctx.Done():
			return out, err
		case <-time.After(wait):
		}
	}
}
