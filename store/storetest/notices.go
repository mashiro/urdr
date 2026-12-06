package storetest

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// listener is a Store's Listen, running until the test ends.
type listener struct {
	e       *env
	notices chan coord.Notice
}

// listen runs the store's Listen and returns what it tells of once it is
// listening.
func (e *env) listen(s store.Store) *listener {
	e.Helper()
	l := &listener{e: e, notices: make(chan coord.Notice, 1024)}
	ctx, cancel := context.WithCancel(e.ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.Listen(ctx, func(n coord.Notice) {
			select {
			case l.notices <- n:
			default:
			}
		})
	}()
	e.Cleanup(func() {
		cancel()
		<-done
	})
	select {
	case n := <-l.notices:
		if n != coord.NoticeListening {
			e.Fatalf("the first notice is %v, want NoticeListening", n)
		}
	case <-time.After(wait):
		e.Fatal("Listen did not say it was listening")
	}
	return l
}

// told waits until Listen tells of the change: with the notice, or with
// NoticeListening when found is set, which says that anything may have
// changed, as a look at the database that finds a change no notice told
// of does.
func (l *listener) told(n coord.Notice, found bool) {
	l.e.Helper()
	deadline := time.After(wait)
	for {
		select {
		case got := <-l.notices:
			if got == n || (found && got == coord.NoticeListening) {
				return
			}
		case <-deadline:
			l.e.Fatalf("Listen did not tell of %v within %v", n, wait)
		}
	}
}

// drain forgets what Listen told of so far, so that what told waits for
// next was told after it: the notices of the changes before, and above
// all a NoticeListening, which found changes are told with and which
// would otherwise stand for any change made after it.
func (l *listener) drain() {
	for {
		select {
		case <-l.notices:
		default:
			return
		}
	}
}

// changes makes each kind of change in the store and checks that the
// listener is told of it, after the change.
func (e *env) changes(s store.Store, l *listener, found bool) {
	e.Helper()
	l.drain()
	if _, err := s.Append(e.ctx, events("1", 0, 1), none); err != nil {
		e.Fatalf("Append: %v", err)
	}
	l.told(coord.NoticeEvents, found)
	// The event is there to read before the projection is advanced, so
	// that the notice awaited next is of the advance.
	e.readable(1)
	l.drain()
	passed := false
	e.eventually("the projection passes the event", func() bool {
		n, _, err := s.Advance(e.ctx, "ledger", 10, none)
		if err != nil {
			e.Fatalf("Advance: %v", err)
		}
		passed = passed || n > 0
		return passed
	})
	l.told(coord.NoticeAdvanced, found)
	l.drain()
	if err := s.Schedule(e.ctx, command("k", time.Now().Add(time.Hour))); err != nil {
		e.Fatalf("Schedule: %v", err)
	}
	l.told(coord.NoticeScheduled, found)
	l.drain()
	if _, err := s.Request(e.ctx, store.Request{Kind: store.RequestRebuild, Name: "p"}); err != nil {
		e.Fatalf("Request: %v", err)
	}
	l.told(coord.NoticeRequested, found)
	// A projection stopped on its next event is resumed.
	if _, err := s.Append(e.ctx, events("2", 0, 1), none); err != nil {
		e.Fatalf("Append: %v", err)
	}
	next := e.readable(2)[1]
	e.stopOn("ledger", next.Position, "boom")
	l.drain()
	if err := s.Resume(e.ctx, "ledger", "ops"); err != nil {
		e.Fatalf("Resume: %v", err)
	}
	l.told(coord.NoticeResumed, found)
}

var noticesTests = map[string]func(*env){
	// Listen tells of what its own Store changes, each with its notice.
	"ListenTellsWhatItsProcessChanged": func(e *env) {
		e.changes(e.s, e.listen(e.s), false)
	},

	// Listen tells of what another process changes: with the notice the
	// adapter's Signal brought, or by looking at the database.
	"ListenTellsWhatAnotherProcessChanged": func(e *env) {
		l := e.listen(e.s)
		e.changes(e.h.Open(), l, true)
	},

	// A transaction that rolls back announces nothing.
	"ListenHearsNothingOfARollback": func(e *env) {
		l := e.listen(e.s)
		failed := errors.New("inline failed")
		if _, err := e.s.Append(e.ctx, events("1", 0, 1), func(context.Context, *sql.Tx, []store.Record) error { return failed }); !errors.Is(err, failed) {
			e.Fatalf("Append = %v, want inline's error", err)
		}
		timeout := time.After(quiet)
		for {
			select {
			case n := <-l.notices:
				if n == coord.NoticeEvents {
					e.Fatal("a rolled back append announced its events")
				}
				continue
			case <-timeout:
			}
			break
		}
	},

	// Listen ends with its context, and tells nothing afterwards.
	"ListenEndsWithItsContext": func(e *env) {
		ctx, cancel := context.WithCancel(e.ctx)
		listening := make(chan struct{}, 1)
		done := make(chan error, 1)
		returned := make(chan struct{})
		late := make(chan coord.Notice, 16)
		go func() {
			err := e.s.Listen(ctx, func(n coord.Notice) {
				select {
				case <-returned:
					select {
					case late <- n:
					default:
					}
				default:
				}
				select {
				case listening <- struct{}{}:
				default:
				}
			})
			close(returned)
			done <- err
		}()
		select {
		case <-listening:
		case err := <-done:
			e.Fatalf("Listen returned %v before it was listening", err)
		case <-time.After(wait):
			e.Fatal("Listen did not say it was listening")
		}
		cancel()
		select {
		case err := <-done:
			if err == nil {
				e.Error("Listen returned no error when its context ended")
			}
		case <-time.After(wait):
			e.Fatal("Listen did not return when its context ended")
		}
		e.append("1", 0, 1)
		select {
		case n := <-late:
			e.Errorf("Listen told of %v after it had returned", n)
		case <-time.After(quiet):
		}
	},
}
