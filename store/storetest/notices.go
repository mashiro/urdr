package storetest

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// listener is a Store's Listen, running until it is stopped or the test
// ends.
type listener struct {
	e       *env
	notices chan coord.Notice
	// stop ends the Listen and waits for it to return.
	stop func()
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
	l.stop = sync.OnceFunc(func() {
		cancel()
		<-done
	})
	e.Cleanup(l.stop)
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
// of does. A NoticeListening stands for any change made before it, an
// earlier one too, which a look at the database may find a while after
// it was made: what is waited for with found set is told by a listener
// that began listening after the changes before (see changes).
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

// only waits until Listen tells of the notice, and fails if it tells of
// another change first: for a notice a Signal brought when nothing
// changed in the database. A NoticeListening meanwhile is passed over:
// it names no change, and tells of none here.
func (l *listener) only(n coord.Notice) {
	l.e.Helper()
	deadline := time.After(wait)
	for {
		select {
		case got := <-l.notices:
			if got == n {
				return
			}
			if got != coord.NoticeListening {
				l.e.Fatalf("Listen told of %v, want %v, which its Signal brought", got, n)
			}
		case <-deadline:
			l.e.Fatalf("Listen did not tell of %v, which its Signal brought, within %v", n, wait)
		}
	}
}

// drain forgets what Listen told of so far, so that the notice told
// waits for next was told after it.
func (l *listener) drain() {
	for {
		select {
		case <-l.notices:
		default:
			return
		}
	}
}

// changes makes each kind of change in the store s and checks that a
// Listen of the store listening tells of it, after the change: with the
// change's notice, or, when found is set, with that or NoticeListening.
//
// A NoticeListening says only that something changed, and a look at the
// database may say so of a change a while after it was made. So with
// found set each change is told by a Listen that began after the changes
// before it: a Listen tells only of what changed since it said it was
// listening, whatever the adapter's looks at the database found late.
// (An adapter that looks at more than the test's database, as
// store/postgres's does at its server's transactions, may still tell of
// another database's change then; its own tests say what brings what.)
func (e *env) changes(s, listening store.Store, found bool) {
	e.Helper()
	// Without found one Listen is told of every change.
	var all *listener
	if !found {
		all = e.listen(listening)
	}
	// change makes one change and waits for its notice.
	change := func(n coord.Notice, do func()) {
		e.Helper()
		if !found {
			all.drain()
			do()
			all.told(n, false)
			return
		}
		l := e.listen(listening)
		defer l.stop()
		do()
		l.told(n, true)
	}
	change(coord.NoticeEvents, func() {
		if _, err := s.Append(e.ctx, events("1", 0, 1), store.Inline{}); err != nil {
			e.Fatalf("Append: %v", err)
		}
	})
	// The event is there to read before the projection is advanced, so
	// that the notice awaited next is of the advance.
	e.readable(1)
	change(coord.NoticeAdvanced, func() {
		passed := false
		e.eventually("the projection passes the event", func() bool {
			n, _, err := s.Advance(e.ctx, "ledger", 10, false, versionless(none))
			if err != nil {
				e.Fatalf("Advance: %v", err)
			}
			passed = passed || n > 0
			return passed
		})
	})
	change(coord.NoticeScheduled, func() {
		if err := s.Schedule(e.ctx, command("k", time.Now().Add(time.Hour))); err != nil {
			e.Fatalf("Schedule: %v", err)
		}
	})
	change(coord.NoticeRequested, func() {
		if _, err := s.Request(e.ctx, store.Request{Kind: store.RequestRebuild, Name: "p"}); err != nil {
			e.Fatalf("Request: %v", err)
		}
	})
	// A projection stopped on its next event is resumed.
	if _, err := s.Append(e.ctx, events("2", 0, 1), store.Inline{}); err != nil {
		e.Fatalf("Append: %v", err)
	}
	next := e.readable(2)[1]
	e.stopOn("ledger", next.Position, "boom")
	change(coord.NoticeResumed, func() {
		if err := s.Resume(e.ctx, "ledger", "ops"); err != nil {
			e.Fatalf("Resume: %v", err)
		}
	})
	// A reactor is paused, and resumed.
	change(coord.NoticeResumed, func() {
		if err := s.Pause(e.ctx, "mailer", "ops"); err != nil {
			e.Fatalf("Pause: %v", err)
		}
	})
	change(coord.NoticeResumed, func() {
		if err := s.Unpause(e.ctx, "mailer", "ops"); err != nil {
			e.Fatalf("Unpause: %v", err)
		}
	})
}

var noticesTests = map[string]func(*env){
	// Listen tells of what its own Store changes, each with its notice.
	"ListenTellsWhatItsProcessChanged": func(e *env) {
		e.changes(e.s, e.s, false)
	},

	// Listen tells of what another process changes: with the notice the
	// adapter's Signal brought, or by looking at the database.
	"ListenTellsWhatAnotherProcessChanged": func(e *env) {
		e.changes(e.h.Open(), e.s, true)
	},

	// A transaction that rolls back announces nothing.
	"ListenHearsNothingOfARollback": func(e *env) {
		l := e.listen(e.s)
		failed := errors.New("inline failed")
		if _, err := e.s.Append(e.ctx, events("1", 0, 1), store.Inline{Tx: func(context.Context, *sql.Tx, []store.Record) error { return failed }}); !errors.Is(err, failed) {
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
			if !errors.Is(err, context.Canceled) {
				e.Errorf("Listen returned %v when its context ended, want the context's error", err)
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
