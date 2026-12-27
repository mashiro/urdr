package cellstate

import (
	"context"
	"sync"
	"sync/atomic"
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

// maxRetries bounds the calls that one Retries repeats at a time.
const maxRetries = 64

// Retries repeats calls that end a lease, when the Cell was unavailable for the
// first one. A lease that is not ended, or that its process does not know of, would
// keep its work from every process until it is over. The worker goes on with other work meanwhile. If only the
// answer of a call was lost, the Cell answers the next one with Aborted, since no
// two leases have the same ID.
type Retries struct {
	wg   sync.WaitGroup
	busy atomic.Int32
}

// Go repeats the call until the Cell has answered it, for as long as the lease can
// last, and for a while after ctx ends. Beyond maxRetries it does nothing, and the
// lease runs out.
func (r *Retries) Go(ctx context.Context, lease time.Duration, call func(context.Context) error) {
	if r.busy.Add(1) > maxRetries {
		r.busy.Add(-1)
		return
	}
	r.wg.Go(func() {
		defer r.busy.Add(-1)
		settle, settled := Settling(ctx)
		defer settled()
		end := time.Now().Add(lease)
		for wait := 30 * time.Millisecond; time.Until(end) > wait; wait = min(2*wait, 500*time.Millisecond) {
			select {
			case <-settle.Done():
				return
			case <-time.After(wait):
			}
			if err := call(settle); connect.CodeOf(err) != connect.CodeUnavailable {
				return
			}
		}
	})
}

// Wait waits for the calls. No worker may start another one.
func (r *Retries) Wait() { r.wg.Wait() }
