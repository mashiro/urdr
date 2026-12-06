package storetest

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/mashiro/urdr/coord/coordtest"
	"github.com/mashiro/urdr/store"
)

// step is a step of the reactor mailer's reaction to the event at the
// position, with a result.
func step(position uint64, name, data string) store.Step {
	return store.Step{Reactor: "mailer", Position: position, Name: name, Type: "x.v1.Receipt", Data: []byte(data)}
}

// sameStep reports whether two steps are the same; a result of no bytes
// is the same nil or empty.
func sameStep(a, b store.Step) bool {
	return a.Reactor == b.Reactor && a.Position == b.Position && a.Name == b.Name && a.Type == b.Type && bytes.Equal(a.Data, b.Data)
}

// record records the step, which no other is recorded in place of.
func (e *env) record(st store.Step) {
	e.Helper()
	got, err := e.s.RecordStep(e.ctx, st)
	if err != nil || !sameStep(got, st) {
		e.Fatalf("RecordStep(%+v) = %+v, %v; want the step", st, got, err)
	}
}

// wantSteps fails the test unless the steps recorded for the reactor's
// reaction to the event at the position are want, in that order.
func (e *env) wantSteps(reactor string, position uint64, want ...store.Step) {
	e.Helper()
	got, err := e.s.Steps(e.ctx, reactor, position)
	if err != nil {
		e.Fatalf("Steps(%s, %d): %v", reactor, position, err)
	}
	if len(got) != len(want) {
		e.Fatalf("Steps(%s, %d) = %+v, want %+v", reactor, position, got, want)
	}
	for i := range got {
		if !sameStep(got[i], want[i]) {
			e.Fatalf("Steps(%s, %d) = %+v, want %+v", reactor, position, got, want)
		}
	}
}

var stepsTests = map[string]func(*env){
	// A step is recorded under its reactor, its event and its name, and
	// the first one recorded under them stays.
	"AStepIsRecordedOnceUnderItsReactorEventAndName": func(e *env) {
		log := e.log(2)
		first, second := log[0].Position, log[1].Position
		e.wantSteps("mailer", first)
		charge, mail := step(first, "charge", "receipt 1"), store.Step{Reactor: "mailer", Position: first, Name: "Mail"}
		e.record(charge)
		// One with no result, whose name sorts before in byte order.
		e.record(mail)
		other := step(second, "charge", "receipt 2")
		e.record(other)
		billing := store.Step{Reactor: "billing", Position: first, Name: "charge", Type: "x.v1.Invoice", Data: []byte("invoice")}
		e.record(billing)
		e.wantSteps("mailer", first, mail, charge)
		e.wantSteps("mailer", second, other)
		e.wantSteps("billing", first, billing)
		e.wantSteps("mailer#0/2", first)

		// Recorded again, with another result: the first stays, and is
		// what RecordStep returns.
		again := charge
		again.Type, again.Data = "x.v1.Other", []byte("receipt 3")
		if got, err := e.s.RecordStep(e.ctx, again); err != nil || !sameStep(got, charge) {
			e.Errorf("RecordStep of a step recorded = %+v, %v; want the first one, %+v", got, err, charge)
		}
		// By another process too.
		if got, err := e.h.Open().RecordStep(e.ctx, again); err != nil || !sameStep(got, charge) {
			e.Errorf("RecordStep of a step another process recorded = %+v, %v; want the first one, %+v", got, err, charge)
		}
		e.wantSteps("mailer", first, mail, charge)
	},

	// A name of as many characters as a step's may have, of four bytes
	// each, is recorded.
	"AStepsNameOfTheMostCharactersIsRecorded": func(e *env) {
		at := e.log(1)[0].Position
		long := step(at, strings.Repeat("\U0001D11E", store.MaxStepName), "receipt")
		e.record(long)
		e.wantSteps("mailer", at, long)
	},

	// Of the processes that record a step at once, the first one's is
	// recorded, and each is returned it.
	"OfTheStepsRecordedAtOnceTheFirstStays": func(e *env) {
		at := e.log(1)[0].Position
		const writers = 6
		var wg sync.WaitGroup
		got, errs := make([]store.Step, writers), make([]error, writers)
		for i := range writers {
			s := e.s
			if !e.h.OneProcess {
				s = e.h.Open()
			}
			wg.Go(func() {
				got[i], errs[i] = s.RecordStep(e.ctx, step(at, "charge", fmt.Sprintf("receipt %d", i)))
			})
		}
		wg.Wait()
		recorded, err := e.s.Steps(e.ctx, "mailer", at)
		if err != nil || len(recorded) != 1 {
			e.Fatalf("Steps = %+v, %v; want the one step", recorded, err)
		}
		for i := range writers {
			if errs[i] != nil || !sameStep(got[i], recorded[0]) {
				e.Errorf("RecordStep of writer %d = %+v, %v; want the step recorded, %+v", i, got[i], errs[i], recorded[0])
			}
		}
	},

	// The steps of an event are forgotten in the transaction that
	// records the reactor past it: with it, or not at all.
	"StepsAreForgottenWithTheReactorsPosition": func(e *env) {
		log := e.log(2)
		first, second := log[0].Position, log[1].Position
		charge, mail, later := step(first, "charge", "receipt"), step(first, "mail", ""), step(second, "charge", "receipt 2")
		billing := store.Step{Reactor: "billing", Position: first, Name: "charge"}
		for _, st := range []store.Step{charge, mail, later, billing} {
			e.record(st)
		}
		forget := func(fail error) store.ReactFunc {
			return func(_ context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
				return 1, func(ctx context.Context, tx *sql.Tx) error {
					if err := e.s.ForgetSteps(ctx, tx, "mailer", rs[0].Position); err != nil {
						return err
					}
					return fail
				}, nil
			}
		}
		// A write that fails forgets nothing, and records no position.
		unlucky := errors.New("unlucky")
		if _, done, _, _, err := e.s.React(e.ctx, "mailer", "mailer#0/2", 1, forget(unlucky)); !errors.Is(err, unlucky) || done != 0 {
			e.Fatalf("React = %d done, %v; want none and the write's error", done, err)
		}
		e.wantSteps("mailer", first, charge, mail)
		if e.reached("mailer#0/2", first) {
			e.Error("the partition passed an event whose write failed")
		}
		// One that succeeds forgets the event's steps of the reactor,
		// and no others.
		if _, done, _, _, err := e.s.React(e.ctx, "mailer", "mailer#0/2", 1, forget(nil)); err != nil || done != 1 {
			e.Fatalf("React = %d done, %v", done, err)
		}
		e.wantSteps("mailer", first)
		if !e.reached("mailer#0/2", first) {
			e.Error("the partition has not passed the event")
		}
		e.wantSteps("mailer", second, later)
		e.wantSteps("billing", first, billing)
	},

	// A React whose position another process moved while it reacted
	// records nothing of its write: the event's steps stay, it is not
	// skipped, and no timer changes.
	"AReactThatLostWritesNothing": func(e *env) {
		// Two processes that both react: two that hold the lease at once,
		// or, for an adapter meant for one process, two Stores, whose
		// locks are their own.
		open := e.h.Open
		if e.h.OpenWith != nil {
			leases := &coordtest.SharedLeases{}
			open = func() store.Store { return e.h.OpenWith(nil, leases) }
		}
		log := e.log(2)
		first, second := log[0].Position, log[1].Position
		charge := step(first, "charge", "receipt")
		e.record(charge)
		a, b := open(), open()

		reading, moved := make(chan struct{}), make(chan struct{})
		// The React goes on when the test gives up, too.
		release := sync.OnceFunc(func() { close(moved) })
		defer release()
		type result struct {
			done int
			err  error
		}
		lost := make(chan result, 1)
		go func() {
			_, done, _, _, err := b.React(e.ctx, "mailer", "mailer", 1, func(ctx context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
				close(reading)
				select {
				case <-moved:
				case <-ctx.Done():
					return 0, nil, ctx.Err()
				}
				return 1, func(ctx context.Context, tx *sql.Tx) error {
					sc := command("lost", time.Now().Add(time.Hour))
					if err := b.ChangeTimer(ctx, tx, store.TimerChange{Timer: "mailer/x.v1.Do/t", Position: rs[0].Position, Schedule: &sc}); err != nil {
						return err
					}
					if err := b.ForgetSteps(ctx, tx, "mailer", rs[0].Position); err != nil {
						return err
					}
					return b.Skip(ctx, tx, "mailer", rs[0].Position, "down")
				}, nil
			})
			lost <- result{done, err}
		}()
		select {
		case <-reading:
		case r := <-lost:
			e.Fatalf("React returned before it reacted: %+v", r)
		}
		e.reactTo(a, "mailer", 1)
		release()
		if r := <-lost; r.err != nil || r.done != 0 {
			e.Fatalf("the React that lost was done with %d, %v; want none and no error", r.done, r.err)
		}
		if !e.reached("mailer", first) || e.reached("mailer", second) {
			e.Error("the reactor is not past the first event alone")
		}
		e.wantSteps("mailer", first, charge)
		if skipped, err := e.s.Skipped(e.ctx, "mailer"); err != nil || len(skipped) != 0 {
			e.Errorf("skipped = %+v, %v; want none", skipped, err)
		}
		if timers := e.timers(); len(timers) != 0 {
			e.Errorf("timers = %+v, want none", timers)
		}
	},

	// The steps of an event a reactor gave up on stay until a retry's
	// write forgets them, with the entry.
	"ASkippedEventsStepsStayUntilItsRetryForgetsThem": func(e *env) {
		at := e.log(1)[0].Position
		charge := step(at, "charge", "receipt")
		e.record(charge)
		if _, done, _, _, err := e.s.React(e.ctx, "mailer", "mailer", 1, func(_ context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			return 1, func(ctx context.Context, tx *sql.Tx) error {
				return e.s.Skip(ctx, tx, "mailer", rs[0].Position, "down")
			}, nil
		}); err != nil || done != 1 {
			e.Fatalf("React = %d done, %v", done, err)
		}
		e.wantSteps("mailer", at, charge)
		// A retry that fails changes nothing, also what it recorded
		// meanwhile.
		mail := step(at, "mail", "")
		unlucky := errors.New("unlucky")
		if err := e.s.RetryReaction(e.ctx, "mailer", at, func(context.Context, store.Record) (func(context.Context, *sql.Tx) error, error) {
			e.record(mail)
			return nil, unlucky
		}); !errors.Is(err, unlucky) {
			e.Fatalf("RetryReaction = %v, want the reaction's error", err)
		}
		e.wantSteps("mailer", at, charge, mail)
		if err := e.s.RetryReaction(e.ctx, "mailer", at, func(_ context.Context, r store.Record) (func(context.Context, *sql.Tx) error, error) {
			return func(ctx context.Context, tx *sql.Tx) error { return e.s.ForgetSteps(ctx, tx, "mailer", r.Position) }, nil
		}); err != nil {
			e.Fatalf("RetryReaction: %v", err)
		}
		e.wantSteps("mailer", at)
		if skipped, err := e.s.Skipped(e.ctx, "mailer"); err != nil || len(skipped) != 0 {
			e.Errorf("skipped = %+v, %v; want none", skipped, err)
		}
	},

	// Deleting a stream forgets the steps of its events, and a retry of
	// one of its events those recorded since.
	"ADeletedStreamsStepsAreForgotten": func(e *env) {
		log := e.log(2)
		gone, kept := log[0], log[1]
		e.inTx(func(ctx context.Context, tx *sql.Tx) error { return e.s.Skip(ctx, tx, "mailer", gone.Position, "down") })
		e.record(step(gone.Position, "charge", "receipt"))
		e.record(store.Step{Reactor: "billing", Position: gone.Position, Name: "charge"})
		stays := step(kept.Position, "charge", "receipt 2")
		e.record(stays)
		if err := e.s.Delete(e.ctx, gone.Stream, nil); err != nil {
			e.Fatalf("Delete: %v", err)
		}
		e.wantSteps("mailer", gone.Position)
		e.wantSteps("billing", gone.Position)
		e.wantSteps("mailer", kept.Position, stays)

		// One a reaction in progress recorded after the stream was
		// deleted goes with the entry.
		e.record(step(gone.Position, "mail", ""))
		if err := e.s.RetryReaction(e.ctx, "mailer", gone.Position, func(context.Context, store.Record) (func(context.Context, *sql.Tx) error, error) {
			e.Error("react was called for a deleted stream's event")
			return nil, nil
		}); err != nil {
			e.Fatalf("RetryReaction of a deleted stream's event: %v", err)
		}
		e.wantSteps("mailer", gone.Position)
		e.wantSteps("mailer", kept.Position, stays)
	},
}
