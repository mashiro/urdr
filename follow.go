package urdr

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"
)

// heldDelay bounds how long a follower waits before checking again for
// events held back by an older transaction, whose commit may not be
// announced (it may be in another database).
const heldDelay = 500 * time.Millisecond

// pollInterval bounds how long a follower waits between checks while this
// process is not listening for notifications (Run is not running here).
const pollInterval = 100 * time.Millisecond

// waiter waits for events to read: a notification, a recheck while events
// are held back, or a poll while not listening.
type waiter struct {
	app  *App
	held time.Duration
}

// wait waits until woken or a recheck is due, reporting false if ctx ends.
func (w *waiter) wait(ctx context.Context, woken <-chan struct{}, held bool) bool {
	d := time.Duration(-1)
	if held {
		w.held = min(max(w.held*2, time.Millisecond), heldDelay)
		d = w.held
	} else {
		w.held = 0
	}
	if !w.app.listening.Load() && (d < 0 || d > pollInterval) {
		d = pollInterval
	}
	var timeout <-chan time.Time
	if d >= 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		timeout = t.C
	}
	select {
	case <-ctx.Done():
		return false
	case <-woken:
	case <-timeout:
	}
	return true
}

// follow advances the named projection or reactor until ctx ends: limit
// events per transaction through apply. When apply fails on an event,
// failed decides whether to keep going; ok is called after each success.
func follow(ctx context.Context, app *App, name string, limit int,
	apply func(context.Context, *sql.Tx, []Record) error, failed func(applyError) bool, ok func()) {
	w := waiter{app: app}
	for {
		woken := app.wake.wait()
		n, held, err := app.store.Advance(ctx, name, limit, apply)
		if ctx.Err() != nil {
			return
		}
		if ae := (applyError{}); errors.As(err, &ae) {
			if !failed(ae) {
				return
			}
			continue
		}
		if err != nil {
			slog.WarnContext(ctx, "urdr: advancing failed; retrying", "name", name, "err", err)
			if !sleep(ctx, retryDelay) {
				return
			}
			continue
		}
		ok()
		if n == limit {
			continue
		}
		if !w.wait(ctx, woken, held) {
			return
		}
	}
}
