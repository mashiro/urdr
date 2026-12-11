package storetest

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

type listener struct {
	e       *env
	notices chan coord.Notice
	stop    func()
}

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
			e.Fatalf("first notice = %v, want NoticeListening", n)
		}
	case <-time.After(wait):
		e.Fatal("Listen did not emit NoticeListening")
	}
	return l
}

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
			l.e.Fatalf("Listen did not emit %v within %v", n, wait)
		}
	}
}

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
				l.e.Fatalf("Listen emitted %v, want %v", got, n)
			}
		case <-deadline:
			l.e.Fatalf("Listen did not emit %v within %v", n, wait)
		}
	}
}

func (l *listener) drain() {
	for {
		select {
		case <-l.notices:
		default:
			return
		}
	}
}

// changes performs each kind of mutation via s and checks that listening's
// Listen receives the corresponding notice.
func (e *env) changes(s, listening store.Store, found bool) {
	e.Helper()
	var all *listener
	if !found {
		all = e.listen(listening)
	}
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

	var firstRec store.Record
	change(coord.NoticeEvents, func() {
		recs, err := s.Append(e.ctx, events("1", 0, 1), nil)
		if err != nil || len(recs) != 1 {
			e.Fatalf("Append: %v, %v", recs, err)
		}
		firstRec = recs[0]
	})
	change(coord.NoticeAdvanced, func() {
		if n, err := s.AdvanceShard(e.ctx, "ledger", firstRec.Shard, 10, false, versionless(none)); err != nil || n != 1 {
			e.Fatalf("AdvanceShard = %d, %v", n, err)
		}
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
	recs2, err := s.Append(e.ctx, events("1", 1, 1), nil)
	if err != nil {
		e.Fatalf("Append 2: %v", err)
	}
	e.stopOn("ledger", recs2[0].Key(), "boom")
	change(coord.NoticeResumed, func() {
		if err := s.Resume(e.ctx, "ledger", "ops"); err != nil {
			e.Fatalf("Resume: %v", err)
		}
	})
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
	// Listen tells of what its own Store changes immediately.
	"ListenTellsWhatItsProcessChanged": func(e *env) {
		e.changes(e.s, e.s, false)
	},

	// Listen tells of what another process (Open() store) changes.
	"ListenTellsWhatAnotherProcessChanged": func(e *env) {
		e.changes(e.h.Open(), e.s, true)
	},

	// By the time Listen tells of another process's events, SeenHeads has
	// their sequence numbers, without a read by the caller.
	"SeenHeadsHaveTheEventsListenToldOf": func(e *env) {
		l := e.listen(e.s)
		before := e.s.SeenHeads()
		if len(before) != e.s.Shards() {
			e.Fatalf("SeenHeads after NoticeListening has %d shards, want %d", len(before), e.s.Shards())
		}
		l.drain()
		recs, err := e.h.Open().Append(e.ctx, events("1", 0, 2), nil)
		if err != nil || len(recs) != 2 {
			e.Fatalf("Append: %v, %v", recs, err)
		}
		l.told(coord.NoticeEvents, false)
		last := recs[len(recs)-1]
		if got := e.s.SeenHeads()[last.Shard]; got < last.Seq {
			e.Errorf("SeenHeads()[%d] = %d after NoticeEvents, want at least %d", last.Shard, got, last.Seq)
		}
	},

	// A transaction that rolls back announces nothing.
	"ListenHearsNothingOfARollback": func(e *env) {
		l := e.listen(e.s)
		failed := errors.New("inline failed")
		if _, err := e.s.Append(e.ctx, events("1", 0, 1), func(context.Context, store.Tx, []store.Record) error { return failed }); !errors.Is(err, failed) {
			e.Fatalf("Append = %v, want inline error", err)
		}
		timeout := time.After(quiet)
		for {
			select {
			case n := <-l.notices:
				if n == coord.NoticeEvents {
					e.Fatal("rolled back append announced NoticeEvents")
				}
			case <-timeout:
				return
			}
		}
	},

	// Listen ends with its context and calls notify no more afterwards.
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
			e.Fatalf("Listen returned %v before NoticeListening", err)
		case <-time.After(wait):
			e.Fatal("Listen did not emit NoticeListening")
		}
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				e.Errorf("Listen returned %v, want context.Canceled", err)
			}
		case <-time.After(wait):
			e.Fatal("Listen did not return after cancel")
		}
		e.append("1", 0, 1)
		select {
		case n := <-late:
			e.Errorf("Listen emitted %v after returning", n)
		case <-time.After(quiet):
		}
	},
}
