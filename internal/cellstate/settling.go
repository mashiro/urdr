package cellstate

import (
	"context"
	"time"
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
