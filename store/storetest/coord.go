package storetest

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/coord/coordtest"
	"github.com/mashiro/urdr/store"
)

func (e *env) coordinated(signal coord.Signal, leases coord.Leases) func() store.Store {
	e.Helper()
	if e.h.OpenWith == nil {
		e.Skip("the adapter takes no Signal and no Leases (Harness.OpenWith)")
	}
	return func() store.Store { return e.h.OpenWith(signal, leases) }
}

func said(c chan<- struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

var coordTests = map[string]func(*env){
	// With a working Signal (coordtest.Hub), Listen delivers Signal notices
	// (filtering out NoticeCommitted), and mutations publish their notices.
	"AWorkingSignalBringsAnotherProcesssNotices": func(e *env) {
		hub := &coordtest.Hub{}
		open := e.coordinated(hub, hub)
		listening, writing := open(), open()
		l := e.listen(listening)

		// Nothing changed in the DB; only Signal delivers these notices.
		for _, n := range []coord.Notice{coord.NoticeScheduled, coord.NoticeRequested, coord.NoticeResumed, coord.NoticeAdvanced, coord.NoticeEvents} {
			l.drain()
			if err := hub.Publish(e.ctx, coord.NoticeCommitted, n); err != nil {
				e.Fatalf("Publish: %v", err)
			}
			l.only(n)
		}

		// Subscribe directly to hub to verify the store publishes every notice.
		heard := make(chan coord.Notice, 1024)
		ctx, cancel := context.WithCancel(e.ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = hub.Listen(ctx, func(n coord.Notice) {
				select {
				case heard <- n:
				default:
				}
			})
		}()
		defer func() {
			cancel()
			<-done
		}()
		if n := <-heard; n != coord.NoticeListening {
			e.Fatalf("Hub's first notice = %v, want NoticeListening", n)
		}
		brought := map[coord.Notice]bool{}
		e.changes(writing, listening, false)
		e.eventually("Signal receives every change notice", func() bool {
			for {
				select {
				case n := <-heard:
					brought[n] = true
					continue
				default:
				}
				break
			}
			for _, n := range []coord.Notice{coord.NoticeEvents, coord.NoticeAdvanced, coord.NoticeScheduled, coord.NoticeRequested, coord.NoticeResumed} {
				if !brought[n] {
					return false
				}
			}
			return true
		})
	},

	// With a Signal that loses every notice or fails altogether, cross-process
	// changes are still observed via database polling.
	"ASignalThatLosesEveryNoticeOnlyDelays": func(e *env) {
		lost, down := &coordtest.LostSignal{}, &coordtest.DownSignal{}
		for i, c := range []struct {
			name      string
			signal    coord.Signal
			published *atomic.Int64
		}{{"lost", lost, &lost.Published}, {"down", down, &down.Published}} {
			open := e.coordinated(c.signal, nil)
			listening, writing := open(), open()

			l := e.listen(listening)
			recs, err := writing.Append(e.ctx, events(c.name, 0, 1), nil)
			if err != nil {
				e.Fatalf("%s: Append: %v", c.name, err)
			}
			l.told(coord.NoticeEvents, true)
			l.stop()

			if _, n, _, err := listening.ReactShard(e.ctx, "ledger-"+c.name, recs[0].Shard, 100, acknowledge); err != nil || n == 0 {
				e.Fatalf("%s: ReactShard = %d, %v", c.name, n, err)
			}

			l = e.listen(listening)
			if err := writing.Schedule(e.ctx, command(c.name, time.Now().Add(time.Hour-time.Duration(i)*time.Minute))); err != nil {
				e.Fatalf("%s: Schedule: %v", c.name, err)
			}
			l.told(coord.NoticeScheduled, true)
			l.stop()

			l = e.listen(listening)
			if _, err := writing.Request(e.ctx, store.Request{Kind: store.RequestRebuild, Name: "p"}); err != nil {
				e.Fatalf("%s: Request: %v", c.name, err)
			}
			l.told(coord.NoticeRequested, true)
			l.stop()

			e.eventually("store publishes to Signal", func() bool { return c.published.Load() > 0 })
		}
	},

	// AcquireLease uses external coord.Leases when configured (coordtest.Hub).
	"WorkingLeasesAreUsedByAcquireLease": func(e *env) {
		hub := &coordtest.Hub{}
		open := e.coordinated(hub, hub)
		a, b := open(), open()

		l1, ok, err := a.AcquireLease(e.ctx, "shard-group-0")
		if err != nil || !ok {
			e.Fatalf("AcquireLease(a): %v, %v", ok, err)
		}
		if hub.Granted.Load() == 0 {
			e.Fatal("external Leases was not used")
		}
		if _, ok, err := b.AcquireLease(e.ctx, "shard-group-0"); err != nil || ok {
			e.Fatalf("AcquireLease(b) while held = %v, %v; want false", ok, err)
		}
		if err := l1.Release(e.ctx); err != nil {
			e.Fatalf("Release: %v", err)
		}
		l2, ok, err := b.AcquireLease(e.ctx, "shard-group-0")
		if err != nil || !ok {
			e.Fatalf("AcquireLease(b) after release: %v, %v", ok, err)
		}
		_ = l2.Release(e.ctx)
	},

	// When external Leases fails (DownLeases), AcquireLease falls back to
	// database leases and maintains mutual exclusion across processes.
	"DownLeasesFallBackToDatabaseLeases": func(e *env) {
		leases := &coordtest.DownLeases{}
		open := e.coordinated(nil, leases)
		a, b := open(), open()

		l1, ok, err := a.AcquireLease(e.ctx, "fallback-group")
		if err != nil || !ok {
			e.Fatalf("AcquireLease(a) fallback = %v, %v", ok, err)
		}
		if leases.Asked.Load() == 0 {
			e.Error("DownLeases.TryAcquire was never called")
		}
		if _, ok, err := b.AcquireLease(e.ctx, "fallback-group"); err != nil || ok {
			e.Fatalf("AcquireLease(b) while DB lease held = %v, %v; want false", ok, err)
		}
		if err := l1.Release(e.ctx); err != nil {
			e.Fatalf("Release: %v", err)
		}
		l2, ok, err := b.AcquireLease(e.ctx, "fallback-group")
		if err != nil || !ok {
			e.Fatalf("AcquireLease(b) after DB release = %v, %v", ok, err)
		}
		_ = l2.Release(e.ctx)
	},

	// RevokedLeases closes Lost() when revoked.
	"RevokedLeasesCloseLostChannel": func(e *env) {
		leases := &coordtest.RevokedLeases{}
		open := e.coordinated(nil, leases)
		l, ok, err := open().AcquireLease(e.ctx, "revokable")
		if err != nil || !ok {
			e.Fatalf("AcquireLease: %v, %v", ok, err)
		}
		select {
		case <-l.Lost():
			e.Fatal("lease lost before Revoke")
		default:
		}
		leases.Revoke()
		select {
		case <-l.Lost():
		case <-time.After(wait):
			e.Fatal("lease Lost() not closed after Revoke")
		}
	},

	// Even when two processes both believe they hold the lease (SharedLeases),
	// ReactShard CAS commits exactly one process's writes and rolls back the
	// loser's, and RetryReaction forgets the skipped event once.
	"SharedLeasesStillCommitOnce": func(e *env) {
		open := e.coordinated(nil, &coordtest.SharedLeases{})
		recs, sh := e.sameShard("acc", 3)
		keys := eventKeys(recs)

		for _, writes := range []bool{true, false} {
			reactor := "racer-" + strconv.FormatBool(writes)
			read := make(chan struct{}, 2)
			both := make(chan struct{})
			release := sync.OnceFunc(func() { close(both) })
			defer release()
			react := func(ctx context.Context, records []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
				said(read)
				select {
				case <-both:
				case <-ctx.Done():
					return 0, nil, ctx.Err()
				}
				if !writes {
					return len(records), nil, nil
				}
				return len(records), func(ctx context.Context, tx store.Writer) error {
					return e.see(ctx, tx, reactor, eventKeys(records)...)
				}, nil
			}
			type result struct {
				read, done int
				err        error
			}
			results := make(chan result, 2)
			for _, s := range []store.Store{open(), open()} {
				go func() {
					n, done, _, err := s.ReactShard(e.ctx, reactor, sh, 100, react)
					said(read)
					results <- result{n, done, err}
				}()
			}
			go func() {
				<-read
				<-read
				release()
			}()
			recorded := 0
			for range 2 {
				r := <-results
				if r.err != nil {
					e.Fatalf("ReactShard: %v", r.err)
				}
				if r.read != len(keys) {
					e.Errorf("ReactShard read %d, want %d", r.read, len(keys))
				}
				recorded += r.done
			}
			if recorded != len(keys) {
				e.Errorf("combined done = %d, want %d (one winner, one loser)", recorded, len(keys))
			}
			var want []store.EventKey
			if writes {
				want = keys
			}
			if got := e.seen(reactor); !slices.Equal(got, want) {
				e.Errorf("wrote %v, want %v", got, want)
			}
			if !e.reached(reactor, keys[len(keys)-1]) {
				e.Error("reactor did not pass last event")
			}
		}

		// Two processes racing RetryReaction: one succeeds, the other gets ErrNotSkipped.
		a, b := open(), open()
		e.inTx(func(ctx context.Context, tx store.Writer) error {
			return a.Skip(ctx, tx, "retry-racer", keys[0], "unlucky")
		})
		read := make(chan struct{}, 2)
		both := make(chan struct{})
		release := sync.OnceFunc(func() { close(both) })
		defer release()
		react := func(ctx context.Context, r store.Record) (func(context.Context, store.Writer) error, error) {
			said(read)
			select {
			case <-both:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return func(ctx context.Context, tx store.Writer) error { return e.see(ctx, tx, "retry-racer", r.Key()) }, nil
		}
		errs := make(chan error, 2)
		for _, s := range []store.Store{a, b} {
			go func() {
				err := s.RetryReaction(e.ctx, "retry-racer", keys[0], react)
				said(read)
				errs <- err
			}()
		}
		go func() {
			<-read
			<-read
			release()
		}()
		retried, forgotten := 0, 0
		for range 2 {
			switch err := <-errs; {
			case err == nil:
				retried++
			case errors.Is(err, store.ErrNotSkipped):
				forgotten++
			default:
				e.Fatalf("RetryReaction: %v", err)
			}
		}
		if retried != 1 || forgotten != 1 {
			e.Errorf("retried=%d forgotten=%d, want 1 and 1", retried, forgotten)
		}
		if got := e.seen("retry-racer"); len(got) != 1 {
			e.Errorf("retry-racer wrote %v, want 1", got)
		}
	},

	// A ReactShard that loses a CAS race leaves a failure reported on a later
	// event intact and commits none of its writes.
	"AReactThatLosesLeavesTheFailureReportedMeanwhile": func(e *env) {
		open := e.coordinated(nil, &coordtest.SharedLeases{})
		recs, sh := e.sameShard("acc", 3)
		keys := eventKeys(recs)

		for _, mover := range []string{"react", "skip"} {
			for _, writes := range []bool{false, true} {
				name := mover + "-" + strconv.FormatBool(writes)
				a, b := open(), open()
				reading, moved := make(chan struct{}), make(chan struct{})
				release := sync.OnceFunc(func() { close(moved) })
				defer release()
				type result struct {
					read, done int
					err        error
				}
				lost := make(chan result, 1)
				go func() {
					read, done, _, err := b.ReactShard(e.ctx, name, sh, 100, func(ctx context.Context, records []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
						close(reading)
						select {
						case <-moved:
						case <-ctx.Done():
							return 0, nil, ctx.Err()
						}
						if !writes {
							return len(records), nil, nil
						}
						return len(records), func(ctx context.Context, tx store.Writer) error { return e.see(ctx, tx, name, records[0].Key()) }, nil
					})
					lost <- result{read, done, err}
				}()
				select {
				case <-reading:
				case r := <-lost:
					e.Fatalf("%s: ReactShard returned before reacting: %+v", name, r)
				}

				switch mover {
				case "react":
					e.reactShard(a, name, sh, 1)
				case "skip":
					if _, _, err := a.ReportFailure(e.ctx, name, store.Failure{Name: name, Key: keys[0], Error: "unlucky"}); err != nil {
						e.Fatal(err)
					}
					if err := a.SkipReaction(e.ctx, name, keys[0], "tester"); err != nil {
						e.Fatalf("%s: SkipReaction: %v", name, err)
					}
				}
				if !e.reached(name, keys[0]) || e.reached(name, keys[1]) {
					e.Fatalf("%s: cursor did not move to first event", name)
				}
				reported, _, err := a.ReportFailure(e.ctx, name, store.Failure{Name: name, Key: keys[1], Error: "boom"})
				if err != nil || reported.Key != keys[1] {
					e.Fatalf("%s: ReportFailure = %+v, %v", name, reported, err)
				}

				release()
				r := <-lost
				if r.err != nil || r.read != 3 || r.done != 0 {
					e.Fatalf("%s: losing ReactShard = %+v, want read=3, done=0, err=nil", name, r)
				}
				if e.reached(name, keys[1]) {
					e.Errorf("%s: losing ReactShard moved cursor past second event", name)
				}
				if got, ok := e.failure(name); !ok || got.Key != keys[1] || got.Error != "boom" {
					e.Errorf("%s: failure = %+v (%v), want boom on %v", name, got, ok, keys[1])
				}
				if got := e.seen(name); len(got) != 0 {
					e.Errorf("%s: losing ReactShard wrote %v", name, got)
				}
			}
		}
	},
}
