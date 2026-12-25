package celltest

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

// interrupted fails the next write of a step, either before it or after it. With
// first set, it runs that before the write instead of failing.
type interrupted struct {
	recovery.TimerLedger
	step  recovery.TimerStep
	after bool
	first func()
}

const reserving recovery.TimerStep = "reserve"

func (l *interrupted) write(step recovery.TimerStep, write func() error) error {
	if l.step != step {
		return write()
	}
	l.step = ""
	if l.first != nil {
		l.first()
		return write()
	}
	if l.after {
		if err := write(); err != nil {
			return err
		}
	}
	return errors.New("the ledger is away")
}

func (l *interrupted) ReserveTimer(ctx context.Context, r recovery.TimerRecord) error {
	return l.write(reserving, func() error { return l.TimerLedger.ReserveTimer(ctx, r) })
}

func (l *interrupted) RecordTimer(ctx context.Context, source, operation string, f recovery.TimerFact) error {
	return l.write(f.Step, func() error { return l.TimerLedger.RecordTimer(ctx, source, operation, f) })
}

// unanswered loses the call that has all its evidence, or only its answer.
type unanswered struct {
	urdr.Cell
	lose, commit bool
}

func (c *unanswered) ChangeTimer(ctx context.Context, r *v.ChangeTimerRequest) (*v.ChangeTimerResponse, error) {
	if c.lose && !c.commit && len(r.GetEvidence().GetRecorded()) > 0 {
		c.lose = false
		return nil, connect.NewError(connect.CodeUnavailable, "lost request")
	}
	out, err := c.Cell.ChangeTimer(ctx, r)
	if c.lose && c.commit && err == nil && len(out.GetMissing()) == 0 {
		c.lose = false
		return nil, connect.NewError(connect.CodeUnavailable, "lost answer")
	}
	return out, err
}

func (c timerCaller) operation(t *testing.T, name, epoch string) string {
	t.Helper()
	return cellstate.ReservationOperation(source(t, c), epoch, directTimer(name), "A")
}

// claim commits the firing of a reservation, without running the command.
func (c timerCaller) claim(ctx context.Context, name, operation string) (*v.TimerFiring, error) {
	res, err := c.ChangeTimer(ctx, v.ChangeTimerRequest_builder{SourceEpoch: c.Epoch(), Timer: directTimer(name), Claim: v.TimerFiring_builder{OperationId: operation}.Build()}.Build())
	return v.TimerFiring_builder{OperationId: operation, Version: res.GetFiringVersion()}.Build(), err
}

func (c timerCaller) settle(ctx context.Context, name string, f *v.TimerFiring) error {
	_, err := c.ChangeTimer(ctx, v.ChangeTimerRequest_builder{SourceEpoch: c.Epoch(), Timer: directTimer(name), Settle: f}.Build())
	return err
}

// rebook does what the admin service does.
func (c timerCaller) rebook(ctx context.Context, operation string) (string, error) {
	key, err := cellstate.Decide(ctx, c, operation, func(store.Scheduled) (*v.TimerDecision, error) {
		return v.TimerDecision_builder{Kind: v.TimerDecision_KIND_REBOOK, Actor: "ops", Evidence: "ticket"}.Build(), nil
	})
	if !errors.Is(err, store.ErrNotScheduled) {
		return key, err
	}
	if key, err := cellstate.Rebooked(ctx, c, operation); !errors.Is(err, store.ErrNotScheduled) {
		return key, err
	}
	recorded, ok := c.Cell.(interface {
		RebookLost(ctx context.Context, key, actor, evidence string) (string, error)
	})
	if !ok {
		return "", err
	}
	return recorded.RebookLost(ctx, operation, "ops", "ticket")
}

func wantVerdict(t *testing.T, l recovery.TimerLedger, source, operation string, want recovery.TimerVerdict) {
	t.Helper()
	f, err := recovery.JudgeTimer(t.Context(), l, source, operation)
	if err != nil || f.Verdict != want {
		t.Fatalf("the evidence is %q (%s), %v; want %q", f.Verdict, f.Detail, err, want)
	}
}

// checkTimerLedger loses writes, requests and answers between the ledger and the
// Cell. The Cell never does what the ledger does not know, and a repeated call
// ends as if nothing was lost.
func checkTimerLedger(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	plain, src, due := timerCaller{c}, source(t, c), time.Now().Add(-time.Minute)
	ledger := &interrupted{TimerLedger: recovery.TimerDirectory(t.TempDir())}
	network := &unanswered{Cell: c}
	w := timerCaller{ops.RecordTimers(network, ledger)}
	_, err := w.schedule(ctx, "a", "A", 0, due)
	wantCode(t, "a ledger that the Cell does not know", err, connect.CodeFailedPrecondition)
	for range 2 {
		if err := w.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	other := timerCaller{ops.RecordTimers(c, recovery.TimerDirectory(t.TempDir()))}
	wantCode(t, "migrate with another ledger", other.Migrate(ctx), connect.CodeFailedPrecondition)
	for what, caller := range map[string]timerCaller{"no ledger": plain, "another ledger": other} {
		_, err := caller.schedule(ctx, "a", "A", 0, due)
		wantCode(t, "schedule with "+what, err, connect.CodeFailedPrecondition)
	}

	state := func(name string) v.TimerBooking_State {
		t.Helper()
		b, err := cellstate.LookupReservation(ctx, w, src, directTimer(name), v.TimerReservation_builder{Epoch: c.Epoch(), ReservationId: "A", Schedule: scheduledRequest("a", due)}.Build())
		if err != nil {
			t.Fatal(name, err)
		}
		return b.GetState()
	}
	type step struct {
		name string
		run  func(name string) error
		// before and after are the states of the reservation around the step.
		before, after v.TimerBooking_State
		// intent is written before the Cell commits, and result after it.
		intent, result recovery.TimerStep
		verdict        recovery.TimerVerdict
	}
	firing := map[string]*v.TimerFiring{}
	schedule := step{
		"schedule", func(name string) error { _, err := w.schedule(ctx, name, "A", 0, due); return err },
		v.TimerBooking_STATE_UNUSED, v.TimerBooking_STATE_SCHEDULED, reserving, recovery.TimerBooked, recovery.VerdictUnfired,
	}
	cancel := step{
		"cancel", func(name string) error { _, err := w.cancel(ctx, name, c.Epoch(), "A"); return err },
		v.TimerBooking_STATE_SCHEDULED, v.TimerBooking_STATE_CANCELED, recovery.TimerCanceled, "", recovery.VerdictCanceled,
	}
	claim := step{
		"claim", func(name string) error {
			f, err := w.claim(ctx, name, w.operation(t, name, c.Epoch()))
			if connect.CodeOf(err) == connect.CodeAborted && state(name) == v.TimerBooking_STATE_FIRING {
				// Another worker claims it again after the lease. Instead of
				// waiting for that, find the version and record what it would.
				var at cellstate.Timer
				for j := range c.Shards() {
					if n, e := cellstate.Get(ctx, c, j, "timer/firing/"+f.GetOperationId(), &at); e == nil && n != 0 {
						f.SetVersion(uint64(n))
						err = ledger.RecordTimer(ctx, src, f.GetOperationId(), recovery.TimerFact{Step: recovery.TimerFired})
					}
				}
			}
			firing[name] = f
			return err
		},
		v.TimerBooking_STATE_SCHEDULED, v.TimerBooking_STATE_FIRING, "", recovery.TimerFired, recovery.VerdictFired,
	}
	settle := step{
		"settle", func(name string) error {
			err := w.settle(ctx, name, firing[name])
			if connect.CodeOf(err) == connect.CodeAborted && state(name) == v.TimerBooking_STATE_FIRED {
				err = nil // The answer was lost.
			}
			return err
		},
		v.TimerBooking_STATE_FIRING, v.TimerBooking_STATE_FIRED, recovery.TimerDecided, "", recovery.VerdictDecided,
	}
	for _, plan := range [][]step{{schedule, cancel}, {schedule, claim, settle}} {
		for i, at := range plan {
			for fault, inject := range map[string]func() (applied bool){
				"intent before": func() bool { ledger.step, ledger.after = at.intent, false; return false },
				"intent after":  func() bool { ledger.step, ledger.after = at.intent, true; return false },
				"request":       func() bool { network.lose, network.commit = true, false; return false },
				"answer":        func() bool { network.lose, network.commit = true, true; return true },
				"result before": func() bool { ledger.step, ledger.after = at.result, false; return true },
				"result after":  func() bool { ledger.step, ledger.after = at.result, true; return true },
			} {
				if fault == "request" && at.intent != reserving && at.intent != recovery.TimerCanceled ||
					(fault == "intent before" || fault == "intent after") && at.intent == "" || (fault == "result before" || fault == "result after") && at.result == "" {
					continue // The step has no such moment.
				}
				name := plan[len(plan)-1].name + "/" + at.name + "/" + fault
				for _, s := range plan[:i] {
					if err := s.run(name); err != nil {
						t.Fatal(name, s.name, err)
					}
				}
				applied := inject()
				wantCode(t, name, at.run(name), connect.CodeUnavailable)
				want := at.before
				if applied {
					want = at.after
				}
				if got := state(name); got != want || ledger.step != "" || network.lose {
					t.Fatalf("%s: the reservation is %v, want %v", name, got, want)
				}
				if h, err := ledger.Timer(ctx, src, w.operation(t, name, c.Epoch())); err != nil || h == nil && want != v.TimerBooking_STATE_UNUSED || h != nil && !h.Canceled && want == v.TimerBooking_STATE_CANCELED {
					t.Fatalf("%s: the Cell is ahead of the ledger: %+v, %v", name, h, err)
				}
				for _, s := range plan[i:] {
					if err := s.run(name); err != nil {
						t.Fatalf("%s: %s again: %v", name, s.name, err)
					}
					if got := state(name); got != s.after {
						t.Fatalf("%s: %v after %s, want %v", name, got, s.name, s.after)
					}
					wantVerdict(t, ledger, src, w.operation(t, name, c.Epoch()), s.verdict)
				}
			}
		}
	}

	// A worker runs nothing that the ledger does not know to be firing.
	if err := schedule.run("worker"); err != nil {
		t.Fatal(err)
	}
	for j := range c.Shards() {
		ledger.step, ledger.after = recovery.TimerFired, false
		err := cellstate.FireDue(ctx, w, j, timerWorker("", func(sc store.Scheduled) bool { t.Error("ran", sc.Key); return true }), new(cellstate.DueSweep), func(int) {})
		if err != nil {
			wantCode(t, "a firing without the ledger", err, connect.CodeUnavailable)
		}
	}
	ledger.step = ""
	if got := state("worker"); got != v.TimerBooking_STATE_FIRING {
		t.Fatal(got)
	}
}

// checkRestoredEvidence restores one backup twice. What fired or was canceled
// since the backup never runs again, also when the second restore forgets that
// the first one carried it over.
func checkRestoredEvidence(t *testing.T, s Storage) {
	ctx := t.Context()
	open := func(s Storage, l recovery.TimerLedger) timerCaller {
		t.Helper()
		c, err := s.Open(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if l != nil {
			c = ops.RecordTimers(c, l)
		}
		return timerCaller{c}
	}
	dir := t.TempDir()
	ledger := recovery.TimerDirectory(dir)
	due := time.Now().Add(-time.Minute)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	schedule := func(c timerCaller, names ...string) {
		t.Helper()
		for _, name := range names {
			_, err := c.schedule(ctx, name, "A", 0, due)
			must(err)
		}
	}
	w := open(s, nil)
	src, one := source(t, w), w.Epoch()
	op := func(name string) string { return cellstate.ReservationOperation(src, one, directTimer(name), "A") }
	schedule(w, "unknown")
	w = timerCaller{ops.RecordTimers(w.Cell, ledger)}
	must(w.Migrate(ctx))
	schedule(w, "waits", "carried", "canceled", "claimed", "ran", "firing", "unrun", "canceled first", "rebooked first")
	_, err := w.claim(ctx, "firing", op("firing"))
	must(err)
	_, err = timerCaller{ops.RecordTimers(open(s, nil).Cell, &interrupted{TimerLedger: ledger, step: recovery.TimerFired})}.claim(ctx, "unrun", op("unrun"))
	wantCode(t, "a firing without evidence", err, connect.CodeUnavailable)
	restore := s.Backup(t)
	w = open(s, ledger)
	schedule(w, "later", "later canceled")
	lost := timerCaller{ops.RecordTimers(&unanswered{Cell: open(s, nil).Cell, lose: true}, ledger)}
	_, err = lost.schedule(ctx, "never", "A", 0, due)
	wantCode(t, "a lost reservation", err, connect.CodeUnavailable)
	for _, name := range []string{"canceled", "later canceled"} {
		_, err := w.cancel(ctx, name, one, "A")
		must(err)
	}
	for _, name := range []string{"claimed", "ran"} {
		f, err := w.claim(ctx, name, op(name))
		must(err)
		if name == "ran" {
			must(w.settle(ctx, name, f))
		}
	}

	// resume opens a copy of the backup in a new epoch, and returns what the
	// review found.
	resume := func(s Storage, l recovery.TimerLedger) (timerCaller, map[string]recovery.TimerFinding) {
		t.Helper()
		db := restored{s, t}.recovery()
		wantCode(t, "timers of a storage that is not isolated", db.Timers(ctx, func(recovery.CellTimer) error { return nil }), connect.CodeFailedPrecondition)
		must(db.Isolate(ctx, recovery.NewEpoch()))
		report, err := db.Inspect(ctx)
		must(err)
		id, err := l.Identity(ctx)
		must(err)
		if report.TimerLedger != id {
			t.Fatalf("the report names the ledger %q, want %q", report.TimerLedger, id)
		}
		approval := approve(report)
		wantCode(t, "resume without a review", db.Resume(ctx, approval), connect.CodeFailedPrecondition)
		_, _, err = recovery.ReviewTimers(ctx, db, recovery.TimerDirectory(t.TempDir()))
		wantCode(t, "a review with another ledger", err, connect.CodeFailedPrecondition)
		var findings []recovery.TimerFinding
		approval.Timers, findings, err = recovery.ReviewTimers(ctx, db, l)
		must(err)
		must(db.Resume(ctx, approval))
		must(db.Resume(ctx, approval))
		found := map[string]recovery.TimerFinding{}
		for _, f := range findings {
			found[f.Name] = f
		}
		return open(s, l), found
	}
	type finding struct {
		verdict recovery.TimerVerdict
		held    bool
	}
	wantFindings := func(got map[string]recovery.TimerFinding, want map[string]finding) {
		t.Helper()
		for _, name := range slices.Sorted(maps.Keys(want)) {
			if f := got[name]; f.Verdict != want[name].verdict || f.Held != want[name].held || f.Operation != op(name) || f.Detail == "" {
				t.Errorf("%s: %q, held %v (%s), want %+v", name, f.Verdict, f.Held, f.Detail, want[name])
			}
		}
		if len(got) != len(want) {
			t.Errorf("%d findings, want %d: %v", len(got), len(want), got)
		}
	}
	first := map[string]finding{
		"unknown": {recovery.VerdictMissing, true}, "waits": {recovery.VerdictUnfired, true}, "carried": {recovery.VerdictUnfired, true},
		"canceled": {recovery.VerdictCanceled, true}, "claimed": {recovery.VerdictFired, true}, "ran": {recovery.VerdictDecided, true},
		"firing": {recovery.VerdictFired, true}, "unrun": {recovery.VerdictUnfired, true}, "canceled first": {recovery.VerdictUnfired, true}, "rebooked first": {recovery.VerdictUnfired, true}, "later": {recovery.VerdictUnfired, false}, "never": {recovery.VerdictUnconfirmed, false},
	}
	refused := func(w timerCaller, names ...string) {
		t.Helper()
		for _, name := range names {
			_, err := w.rebook(ctx, op(name))
			wantCode(t, "rebook "+name, err, connect.CodeFailedPrecondition)
		}
	}
	rebook := func(w timerCaller, name string) string {
		t.Helper()
		var keys []string
		for range 2 {
			key, err := w.rebook(ctx, op(name))
			must(err)
			keys = append(keys, key)
		}
		if keys[0] != w.operation(t, name, w.Epoch()) || keys[1] != keys[0] {
			t.Fatalf("%s goes on as %q", name, keys)
		}
		return keys[0]
	}
	// ran collects every command that a worker started, in any copy.
	ran := map[string]int{op("claimed"): 1, op("ran"): 1, op("firing"): 1}
	fire := func(w timerCaller, want ...string) {
		t.Helper()
		got := w.fire(t, true)
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("ran %q, want %q", got, want)
		}
		for _, key := range got {
			if ran[key]++; ran[key] > 1 {
				t.Fatalf("%s ran again", key)
			}
		}
	}
	copied := restore()
	two, found := resume(copied, ledger)
	wantFindings(found, first)
	fire(two)
	refused(two, "unknown", "canceled", "claimed", "ran", "firing", "later canceled", "never")
	fire(two, rebook(two, "waits"), rebook(two, "unrun"), rebook(two, "later"))
	carried := rebook(two, "carried")

	// The former storage still takes cancellations. One and a rebooking at the
	// same time do not both succeed.
	former := open(s, ledger)
	late := timerCaller{ops.RecordTimers(open(copied, nil).Cell, &interrupted{TimerLedger: ledger, step: recovery.TimerRebooked, first: func() {
		_, err := former.cancel(ctx, "canceled first", one, "A")
		must(err)
	}})}
	_, err = late.rebook(ctx, op("canceled first"))
	wantCode(t, "a rebooking after the cancellation", err, connect.CodeFailedPrecondition)
	late = timerCaller{ops.RecordTimers(open(s, nil).Cell, &interrupted{TimerLedger: ledger, step: recovery.TimerCanceled, first: func() { rebook(two, "rebooked first") }})}
	_, err = late.cancel(ctx, "rebooked first", one, "A")
	wantCode(t, "a cancellation after the rebooking", err, connect.CodeFailedPrecondition)
	if b, err := former.cancel(ctx, "rebooked first", one, "A"); err == nil {
		t.Fatalf("the cancellation is %v on the second try", b)
	}

	// A worker that still has the former storage cannot run them any more.
	w = open(s, ledger)
	_, err = w.claim(ctx, "waits", op("waits"))
	wantCode(t, "a former worker", err, connect.CodeAborted)
	_, err = w.cancel(ctx, "carried", one, "A")
	wantCode(t, "a cancellation in the former storage", err, connect.CodeFailedPrecondition)

	// The second restore holds the old IDs again. The Cell knows nothing of the
	// epoch in between, and the ledger does.
	three, found := resume(restore(), ledger)
	again := maps.Clone(first)
	again["waits"], again["unrun"] = finding{recovery.VerdictDecided, true}, finding{recovery.VerdictDecided, true}
	delete(again, "later")
	for _, name := range []string{"canceled first", "rebooked first"} {
		again[name] = finding{recovery.VerdictCanceled, true}
	}
	wantFindings(found, again)
	fire(three)
	refused(three, "canceled first", "rebooked first", "unknown", "waits", "unrun", "later", "canceled", "claimed", "ran", "firing", "never")
	fire(three, rebook(three, "carried"))
	_, err = two.claim(ctx, "carried", carried)
	wantCode(t, "a worker of the epoch in between", err, connect.CodeAborted)

	checkLostLedger(t, restore, ledger, dir, open)
}

// checkLostLedger resumes with a ledger that forgot something. Only dropping it
// opens the storage, and then nothing from before can be rebooked.
func checkLostLedger(t *testing.T, restore func() Storage, ledger recovery.TimerLedger, dir string, open func(Storage, recovery.TimerLedger) timerCaller) {
	ctx := t.Context()
	s := restore()
	files, err := filepath.Glob(filepath.Join(dir, "timer-*"))
	if err != nil {
		t.Fatal(err)
	}
	old := t.TempDir()
	if err := os.CopyFS(old, os.DirFS(dir)); err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		if err := os.Remove(filepath.Join(old, filepath.Base(file))); err != nil {
			t.Fatal(err)
		}
	}
	db := restored{s, t}.recovery()
	if err := db.Isolate(ctx, recovery.NewEpoch()); err != nil {
		t.Fatal(err)
	}
	report, err := db.Inspect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	approval := approve(report)
	review, _, err := recovery.ReviewTimers(ctx, db, recovery.TimerDirectory(old))
	// Everything but the command from before the ledger.
	if err != nil || review.Conflicts != 9 || review.Unknown != 1 {
		t.Fatalf("review %+v, %v; want the conflicts", review, err)
	}
	approval.Timers = review
	wantCode(t, "resume with a ledger that forgot commands", db.Resume(ctx, approval), connect.CodeFailedPrecondition)
	approval.Timers, approval.DropTimerLedger = nil, true
	for range 2 {
		if err := db.Resume(ctx, approval); err != nil {
			t.Fatal(err)
		}
	}
	w := open(s, nil)
	if _, err := w.schedule(ctx, "after", "A", 0, time.Now()); err != nil {
		t.Fatal(err)
	}
	wantCode(t, "a dropped ledger", ops.RecordTimers(w.Cell, ledger).Migrate(ctx), connect.CodeFailedPrecondition)
	next := ops.RecordTimers(w.Cell, recovery.TimerDirectory(t.TempDir()))
	if err := next.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	waits := w.operation(t, "waits", report.Previous)
	_, err = timerCaller{next}.rebook(ctx, waits)
	wantCode(t, "rebook after the ledger was dropped", err, connect.CodeFailedPrecondition)
	if _, err := cellstate.Decide(ctx, next, waits, func(store.Scheduled) (*v.TimerDecision, error) {
		return v.TimerDecision_builder{Kind: v.TimerDecision_KIND_CANCEL, Actor: "ops"}.Build(), nil
	}); err != nil {
		t.Fatal(err)
	}
	if got := (timerCaller{next}).fire(t, true); len(got) != 1 {
		t.Fatalf("ran %q, want only the command from after the restore", got)
	}
}
