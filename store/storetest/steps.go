package storetest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/mashiro/urdr/store"
)

func step(key store.EventKey, name, data string) store.Step {
	return store.Step{Reactor: "mailer", Key: key, Name: name, Type: "x.v1.Receipt", Data: []byte(data)}
}

func sameStep(a, b store.Step) bool {
	return a.Reactor == b.Reactor && a.Key == b.Key && a.Name == b.Name && a.Type == b.Type && bytes.Equal(a.Data, b.Data)
}

func (e *env) record(st store.Step) {
	e.Helper()
	got, err := e.s.RecordStep(e.ctx, st)
	if err != nil || !sameStep(got, st) {
		e.Fatalf("RecordStep(%+v) = %+v, %v; want the step", st, got, err)
	}
}

func (e *env) wantSteps(reactor string, key store.EventKey, want ...store.Step) {
	e.Helper()
	got, err := e.s.Steps(e.ctx, reactor, key)
	if err != nil {
		e.Fatalf("Steps(%s, %v): %v", reactor, key, err)
	}
	if len(got) != len(want) {
		e.Fatalf("Steps(%s, %v) = %+v, want %+v", reactor, key, got, want)
	}
	for i := range got {
		if !sameStep(got[i], want[i]) {
			e.Fatalf("Steps(%s, %v) = %+v, want %+v", reactor, key, got, want)
		}
	}
}

var stepsTests = map[string]func(*env){
	// A step is recorded once under (reactor, key, name) and the first result stays.
	"AStepIsRecordedOnceUnderItsReactorEventAndName": func(e *env) {
		log := e.log(2)
		first, second := log[0].Key(), log[1].Key()
		e.wantSteps("mailer", first)
		charge := step(first, "charge", "receipt 1")
		mail := store.Step{Reactor: "mailer", Key: first, Name: "Mail"}
		e.record(charge)
		e.record(mail)
		other := step(second, "charge", "receipt 2")
		e.record(other)
		billing := store.Step{Reactor: "billing", Key: first, Name: "charge", Type: "x.v1.Invoice", Data: []byte("invoice")}
		e.record(billing)
		e.wantSteps("mailer", first, mail, charge)
		e.wantSteps("mailer", second, other)
		e.wantSteps("billing", first, billing)
		e.wantSteps("other", first)

		// Recording again with another result returns the first.
		again := charge
		again.Type, again.Data = "x.v1.Other", []byte("receipt 3")
		if got, err := e.s.RecordStep(e.ctx, again); err != nil || !sameStep(got, charge) {
			e.Errorf("RecordStep again = %+v, %v; want %+v", got, err, charge)
		}
		if got, err := e.h.Open().RecordStep(e.ctx, again); err != nil || !sameStep(got, charge) {
			e.Errorf("RecordStep from another process = %+v, %v; want %+v", got, err, charge)
		}
		e.wantSteps("mailer", first, mail, charge)
	},

	// A reactor's round is given the steps recorded for the events it reads,
	// in the order of the events, and for each call those of the events
	// still to react to.
	"ARoundIsGivenItsEventsSteps": func(e *env) {
		recs, shard := e.sameShard("1", 3)
		charge, mail := step(recs[0].Key(), "charge", "receipt 1"), step(recs[0].Key(), "mail", "sent")
		last := step(recs[2].Key(), "charge", "receipt 3")
		for _, st := range []store.Step{last, mail, charge} {
			e.record(st)
		}
		e.record(store.Step{Reactor: "billing", Key: recs[1].Key(), Name: "charge", Type: "x.v1.Invoice", Data: []byte("invoice")})
		want := [][]store.Step{{charge, mail, last}, {last}}
		calls := 0
		_, done, _, err := e.s.ReactShard(e.ctx, "mailer", shard, 10, func(_ context.Context, rs []store.Record, steps []store.Step) (int, func(context.Context, store.Writer) error, error) {
			if calls < len(want) {
				if len(steps) != len(want[calls]) {
					e.Errorf("call %d was given the steps %+v, want %+v", calls, steps, want[calls])
				} else {
					for i := range steps {
						if !sameStep(steps[i], want[calls][i]) {
							e.Errorf("call %d was given the steps %+v, want %+v", calls, steps, want[calls])
						}
					}
				}
			}
			calls++
			// One event a call, and something to record with it, so that
			// the store calls again for the rest.
			if calls == 1 {
				return 1, func(context.Context, store.Writer) error { return nil }, nil
			}
			return len(rs), nil, nil
		})
		if err != nil || done != 3 || calls != 2 {
			e.Fatalf("ReactShard = %d done in %d calls, %v; want 3 in 2", done, calls, err)
		}
	},

	// A step name of MaxStepName 4-byte UTF-8 runes is recorded intact.
	"AStepsNameOfTheMostCharactersIsRecorded": func(e *env) {
		at := e.log(1)[0].Key()
		long := step(at, strings.Repeat("\U0001D11E", store.MaxStepName), "receipt")
		e.record(long)
		e.wantSteps("mailer", at, long)
	},

	// Concurrent RecordStep calls all receive the winning first step.
	"OfTheStepsRecordedAtOnceTheFirstStays": func(e *env) {
		at := e.log(1)[0].Key()
		const writers = 6
		var wg sync.WaitGroup
		got, errs := make([]store.Step, writers), make([]error, writers)
		for i := range writers {
			s := e.h.Open()
			wg.Go(func() {
				got[i], errs[i] = s.RecordStep(e.ctx, step(at, "charge", fmt.Sprintf("receipt %d", i)))
			})
		}
		wg.Wait()
		recorded, err := e.s.Steps(e.ctx, "mailer", at)
		if err != nil || len(recorded) != 1 {
			e.Fatalf("Steps = %+v, %v; want 1", recorded, err)
		}
		for i := range writers {
			if errs[i] != nil || !sameStep(got[i], recorded[0]) {
				e.Errorf("writer %d = %+v, %v; want %+v", i, got[i], errs[i], recorded[0])
			}
		}
	},

	// ForgetSteps runs atomically with ReactShard's cursor update.
	"StepsAreForgottenWithTheReactorsPosition": func(e *env) {
		recs, sh := e.sameShard("acc", 2)
		first, second := recs[0].Key(), recs[1].Key()
		charge := step(first, "charge", "receipt")
		mail := step(first, "mail", "")
		later := step(second, "charge", "receipt 2")
		billing := store.Step{Reactor: "billing", Key: first, Name: "charge"}
		for _, st := range []store.Step{charge, mail, later, billing} {
			e.record(st)
		}
		forget := func(fail error) store.ReactFunc {
			return func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
				return 1, func(ctx context.Context, tx store.Writer) error {
					if err := e.s.ForgetSteps(ctx, tx, "mailer", rs[0].Key()); err != nil {
						return err
					}
					return fail
				}, nil
			}
		}
		unlucky := errors.New("unlucky")
		if _, done, _, err := e.s.ReactShard(e.ctx, "mailer", sh, 1, forget(unlucky)); !errors.Is(err, unlucky) || done != 0 {
			e.Fatalf("ReactShard = %d, %v; want 0, unlucky", done, err)
		}
		e.wantSteps("mailer", first, charge, mail)
		if e.reached("mailer", first) {
			e.Error("reactor passed event whose write failed")
		}
		if _, done, _, err := e.s.ReactShard(e.ctx, "mailer", sh, 1, forget(nil)); err != nil || done != 1 {
			e.Fatalf("ReactShard = %d, %v; want 1, nil", done, err)
		}
		e.wantSteps("mailer", first)
		if !e.reached("mailer", first) {
			e.Error("reactor did not pass event")
		}
		e.wantSteps("mailer", second, later)
		e.wantSteps("billing", first, billing)
	},

	// A ReactShard whose shard cursor was moved by another process while it
	// reacted commits nothing: steps stay, nothing is skipped, and no timer changes.
	"AReactThatLostWritesNothing": func(e *env) {
		recs, sh := e.sameShard("acc", 2)
		first, second := recs[0].Key(), recs[1].Key()
		charge := step(first, "charge", "receipt")
		e.record(charge)
		a, b := e.s, e.h.Open()

		reading, moved := make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(moved) })
		defer release()
		type result struct {
			done int
			err  error
		}
		lost := make(chan result, 1)
		go func() {
			_, done, _, err := b.ReactShard(e.ctx, "mailer", sh, 1, func(ctx context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
				close(reading)
				select {
				case <-moved:
				case <-ctx.Done():
					return 0, nil, ctx.Err()
				}
				return 1, func(ctx context.Context, tx store.Writer) error {
					sc := command("lost", time.Now().Add(time.Hour))
					if err := b.ChangeTimer(ctx, tx, store.TimerChange{Timer: "mailer/x.v1.Do/t", Key: rs[0].Key(), StoredAt: rs[0].StoredAt, Schedule: &sc}); err != nil {
						return err
					}
					if err := b.ForgetSteps(ctx, tx, "mailer", rs[0].Key()); err != nil {
						return err
					}
					return b.Skip(ctx, tx, "mailer", rs[0].Key(), "down")
				}, nil
			})
			lost <- result{done, err}
		}()
		select {
		case <-reading:
		case r := <-lost:
			e.Fatalf("ReactShard returned before reacting: %+v", r)
		}
		e.reactShard(a, "mailer", sh, 1)
		release()
		if r := <-lost; r.err != nil || r.done != 0 {
			e.Fatalf("losing ReactShard = done %d, %v; want 0, nil", r.done, r.err)
		}
		if !e.reached("mailer", first) || e.reached("mailer", second) {
			e.Error("reactor is not past first event alone")
		}
		e.wantSteps("mailer", first, charge)
		if skipped, err := e.s.Skipped(e.ctx, "mailer"); err != nil || len(skipped) != 0 {
			e.Errorf("Skipped = %+v, %v; want empty", skipped, err)
		}
		if timers := e.timers(); len(timers) != 0 {
			e.Errorf("timers = %+v, want empty", timers)
		}
	},

	// Steps of a skipped event remain until its RetryReaction forgets them.
	"ASkippedEventsStepsStayUntilItsRetryForgetsThem": func(e *env) {
		recs, sh := e.sameShard("acc", 1)
		at := recs[0].Key()
		charge := step(at, "charge", "receipt")
		e.record(charge)
		if _, done, _, err := e.s.ReactShard(e.ctx, "mailer", sh, 1, func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			return 1, func(ctx context.Context, tx store.Writer) error {
				return e.s.Skip(ctx, tx, "mailer", rs[0].Key(), "down")
			}, nil
		}); err != nil || done != 1 {
			e.Fatalf("ReactShard = %d, %v", done, err)
		}
		e.wantSteps("mailer", at, charge)
		mail := step(at, "mail", "")
		unlucky := errors.New("unlucky")
		if err := e.s.RetryReaction(e.ctx, "mailer", at, func(context.Context, store.Record) (func(context.Context, store.Writer) error, error) {
			e.record(mail)
			return nil, unlucky
		}); !errors.Is(err, unlucky) {
			e.Fatalf("RetryReaction = %v, want unlucky", err)
		}
		e.wantSteps("mailer", at, charge, mail)
		if err := e.s.RetryReaction(e.ctx, "mailer", at, func(_ context.Context, r store.Record) (func(context.Context, store.Writer) error, error) {
			return func(ctx context.Context, tx store.Writer) error { return e.s.ForgetSteps(ctx, tx, "mailer", r.Key()) }, nil
		}); err != nil {
			e.Fatalf("RetryReaction: %v", err)
		}
		e.wantSteps("mailer", at)
		if skipped, err := e.s.Skipped(e.ctx, "mailer"); err != nil || len(skipped) != 0 {
			e.Errorf("Skipped = %+v, %v; want empty", skipped, err)
		}
	},

	// Deleting a stream forgets its steps, and retrying a deleted stream's
	// skipped event forgets any steps recorded since.
	"ADeletedStreamsStepsAreForgotten": func(e *env) {
		log := e.log(2)
		gone, kept := log[0], log[1]
		e.inTx(func(ctx context.Context, tx store.Tx) error { return e.s.Skip(ctx, tx, "mailer", gone.Key(), "down") })
		e.record(step(gone.Key(), "charge", "receipt"))
		e.record(store.Step{Reactor: "billing", Key: gone.Key(), Name: "charge"})
		stays := step(kept.Key(), "charge", "receipt 2")
		e.record(stays)
		if err := e.s.Delete(e.ctx, gone.Stream, nil); err != nil {
			e.Fatalf("Delete: %v", err)
		}
		e.wantSteps("mailer", gone.Key())
		e.wantSteps("billing", gone.Key())
		e.wantSteps("mailer", kept.Key(), stays)

		e.record(step(gone.Key(), "mail", ""))
		if err := e.s.RetryReaction(e.ctx, "mailer", gone.Key(), func(context.Context, store.Record) (func(context.Context, store.Writer) error, error) {
			e.Error("react was called for deleted stream event")
			return nil, nil
		}); err != nil {
			e.Fatalf("RetryReaction(deleted): %v", err)
		}
		e.wantSteps("mailer", gone.Key())
		e.wantSteps("mailer", kept.Key(), stays)
	},
}
