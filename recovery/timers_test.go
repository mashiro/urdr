package recovery_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/recovery"
)

// The commands were scheduled in one epoch and are reviewed in the next one.
var scheduledIn, restoredTo = recovery.NewEpoch(), recovery.NewEpoch()

func scheduledRecord(operation string) recovery.TimerRecord {
	return recovery.TimerRecord{Source: "shop", Epoch: scheduledIn, Operation: operation, Kind: "direct", Command: "x.v1.Cancel", Name: "42", Origin: "A"}
}

func wantCode(t *testing.T, what string, err error, want connect.Code) {
	t.Helper()
	if connect.CodeOf(err) != want {
		t.Fatalf("%s: %v, want %v", what, err, want)
	}
}

// Every call opens the directory again, as another process does.
func TestTimerLedgerKeepsWhatItWasTold(t *testing.T) {
	ctx := t.Context()
	d := recovery.TimerDirectory(t.TempDir())
	r := scheduledRecord("../op")
	wantCode(t, "a fact without its record", d.RecordTimer(ctx, r.Source, r.Operation, recovery.TimerFact{Step: recovery.TimerFired}), connect.CodeFailedPrecondition)
	if h, err := d.Timer(ctx, r.Source, r.Operation); h != nil || err != nil {
		t.Fatal(h, err)
	}
	other := r
	other.Origin = "B"
	for range 2 {
		if err := d.ReserveTimer(ctx, r); err != nil {
			t.Fatal(err)
		}
		wantCode(t, "another command under the operation", d.ReserveTimer(ctx, other), connect.CodeAlreadyExists)
	}
	facts := []recovery.TimerFact{{Step: recovery.TimerBooked, Request: []byte("request")}, {Step: recovery.TimerRebooked, Successor: "next"}, {Step: recovery.TimerCanceled}, {Step: recovery.TimerDecided}}
	for range 2 {
		for _, f := range facts {
			if err := d.RecordTimer(ctx, r.Source, r.Operation, f); err != nil {
				t.Fatal(f, err)
			}
		}
	}
	for what, f := range map[string]recovery.TimerFact{
		"another request": {Step: recovery.TimerBooked, Request: []byte("other")}, "another successor": {Step: recovery.TimerRebooked, Successor: "other"}, "a firing": {Step: recovery.TimerFired},
	} {
		wantCode(t, what, d.RecordTimer(ctx, r.Source, r.Operation, f), connect.CodeAlreadyExists)
	}
	for what, f := range map[string]recovery.TimerFact{"no step": {}, "no successor": {Step: recovery.TimerRebooked}, "no request": {Step: recovery.TimerBooked}, "a stray successor": {Step: recovery.TimerFired, Successor: "x"}} {
		wantCode(t, what, d.RecordTimer(ctx, r.Source, r.Operation, f), connect.CodeInvalidArgument)
	}
	n := 0
	if err := d.VisitTimers(ctx, func(h recovery.TimerHistory) error {
		n++
		if h.TimerRecord != r || !bytes.Equal(h.Request, []byte("request")) || h.Successor != "next" || !h.Canceled || !h.Decided || h.Fired {
			t.Errorf("%+v", h)
		}
		return nil
	}); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	stopped, stop := context.WithCancel(ctx)
	stop()
	if err := d.ReserveTimer(stopped, r); err == nil {
		t.Fatal("a stopped caller wrote")
	}
	wantCode(t, "a relative directory", recovery.TimerDirectory("ledger").ReserveTimer(ctx, r), connect.CodeInvalidArgument)
	if err := recovery.TimerDirectory(filepath.Join(t.TempDir(), "gone")).ReserveTimer(ctx, r); err == nil {
		t.Fatal("wrote to a directory that is not there: a volume that is not mounted looks the same")
	}
}

// An attempt and a rebooking race for one operation. Only one of them wins, and
// everyone else hears that.
func TestTimerLedgerLetsAFiringOrARebookingWin(t *testing.T) {
	ctx := t.Context()
	d := recovery.TimerDirectory(t.TempDir())
	ids := make([]string, 8)
	var wg sync.WaitGroup
	for i := range ids {
		wg.Go(func() {
			id, err := d.Identity(ctx)
			if err != nil {
				t.Error(err)
			}
			ids[i] = id
		})
	}
	wg.Wait()
	for _, id := range ids {
		if id == "" || id != ids[0] {
			t.Fatal("the ledger has several identities", ids)
		}
	}
	for range 20 {
		r := scheduledRecord(t.TempDir())
		if err := d.ReserveTimer(ctx, r); err != nil {
			t.Fatal(err)
		}
		var errs [2]error
		for i, f := range []recovery.TimerFact{{Step: recovery.TimerFired}, {Step: recovery.TimerRebooked, Successor: "next"}} {
			wg.Go(func() { errs[i] = d.RecordTimer(ctx, r.Source, r.Operation, f) })
		}
		wg.Wait()
		h, err := d.Timer(ctx, r.Source, r.Operation)
		if err != nil || h.Fired != (errs[0] == nil) || (h.Successor != "") != (errs[1] == nil) || h.Fired == (h.Successor != "") {
			t.Fatal(h, err, errs)
		}
	}
}

func TestTimerLedgerFindsDamage(t *testing.T) {
	ctx := t.Context()
	for what, damage := range map[string]func(string) error{
		"broken": func(file string) error { return os.WriteFile(file, []byte("broken"), 0600) },
		"empty":  func(file string) error { return os.Truncate(file, 0) },
		"edited": func(file string) error {
			b, err := os.ReadFile(file)
			if err != nil {
				return err
			}
			return os.WriteFile(file, bytes.Replace(b, []byte("42"), []byte("43"), 1), 0600)
		},
	} {
		for _, suffix := range []string{"", ".end"} {
			dir := t.TempDir()
			d, r := recovery.TimerDirectory(dir), scheduledRecord("op")
			if err := d.ReserveTimer(ctx, r); err != nil {
				t.Fatal(err)
			}
			if err := d.RecordTimer(ctx, r.Source, r.Operation, recovery.TimerFact{Step: recovery.TimerFired}); err != nil {
				t.Fatal(err)
			}
			files, err := filepath.Glob(filepath.Join(dir, "timer-*"+suffix))
			if err != nil || len(files) == 0 {
				t.Fatal(files, err)
			}
			if err := damage(files[0]); err != nil {
				t.Fatal(err)
			}
			_, err = d.Timer(ctx, r.Source, r.Operation)
			wantCode(t, what+suffix, err, connect.CodeDataLoss)
			wantCode(t, what+suffix, d.VisitTimers(ctx, func(recovery.TimerHistory) error { return nil }), connect.CodeDataLoss)
			_, err = recovery.JudgeTimer(ctx, d, r.Source, r.Operation)
			wantCode(t, what+suffix, err, connect.CodeDataLoss)
		}
	}
	// A fact without its record.
	dir := t.TempDir()
	d, r := recovery.TimerDirectory(dir), scheduledRecord("op")
	if err := d.ReserveTimer(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := d.RecordTimer(ctx, r.Source, r.Operation, recovery.TimerFact{Step: recovery.TimerFired}); err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join(dir, "timer-*.end"))
	if err != nil || len(files) != 1 {
		t.Fatal(files, err)
	}
	if err := os.Remove(strings.TrimSuffix(files[0], ".end")); err != nil {
		t.Fatal(err)
	}
	wantCode(t, "a fact without its record", d.VisitTimers(ctx, func(recovery.TimerHistory) error { return nil }), connect.CodeDataLoss)
}

// The last operation of a chain decides about all of them.
func TestJudgeTimerFollowsEveryRebooking(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name string
		last recovery.TimerFact
		want recovery.TimerVerdict
	}{
		{"unfired", recovery.TimerFact{}, recovery.VerdictUnfired},
		{"fired", recovery.TimerFact{Step: recovery.TimerFired}, recovery.VerdictFired},
		{"canceled", recovery.TimerFact{Step: recovery.TimerCanceled}, recovery.VerdictCanceled},
		{"decided", recovery.TimerFact{Step: recovery.TimerDecided}, recovery.VerdictDecided},
		{"lost", recovery.TimerFact{Step: recovery.TimerRebooked, Successor: "nowhere"}, recovery.VerdictConflict},
		{"circular", recovery.TimerFact{Step: recovery.TimerRebooked, Successor: "one"}, recovery.VerdictConflict},
	} {
		d := recovery.TimerDirectory(t.TempDir())
		for _, operation := range []string{"one", "two", "three"} {
			if err := d.ReserveTimer(ctx, scheduledRecord(operation)); err != nil {
				t.Fatal(err)
			}
		}
		for operation, f := range map[string]recovery.TimerFact{"one": {Step: recovery.TimerRebooked, Successor: "two"}, "two": {Step: recovery.TimerRebooked, Successor: "three"}, "three": tc.last} {
			if f.Step == "" {
				continue
			}
			if err := d.RecordTimer(ctx, "shop", operation, f); err != nil {
				t.Fatal(err)
			}
		}
		f, err := recovery.JudgeTimer(ctx, d, "shop", "one")
		if err != nil || f.Verdict != tc.want || f.TimerRecord != scheduledRecord("one") {
			t.Errorf("%s: %+v, %v", tc.name, f, err)
		}
	}
}

func TestCompareTimersFindsContradictions(t *testing.T) {
	ctx := t.Context()
	d := recovery.TimerDirectory(t.TempDir())
	id, err := d.Identity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, operation := range []string{"open", "fired"} {
		if err := d.ReserveTimer(ctx, scheduledRecord(operation)); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.RecordTimer(ctx, "shop", "fired", recovery.TimerFact{Step: recovery.TimerFired}); err != nil {
		t.Fatal(err)
	}
	ended := func(operation, state, ledger string) recovery.CellTimer {
		return recovery.CellTimer{TimerRecord: recovery.TimerRecord{Source: "shop", Operation: operation}, State: state, Successor: "next", Ledger: ledger}
	}
	waiting := func(operation, origin, ledger string) recovery.CellTimer {
		r := scheduledRecord(operation)
		r.Origin = origin
		return recovery.CellTimer{TimerRecord: r, State: "waiting", Ledger: ledger}
	}
	for _, tc := range []struct {
		name      string
		timer     recovery.CellTimer
		conflicts int
	}{
		{"the same", waiting("open", "A", id), 0},
		{"another command", waiting("open", "B", id), 1},
		{"a forgotten command", waiting("gone", "A", id), 1},
		{"one from before the ledger", waiting("gone", "A", ""), 0},
		{"one of a dropped ledger", waiting("gone", "A", "dropped"), 0},
		{"a firing", ended("fired", "fired", id), 0},
		{"a forgotten firing", ended("open", "fired", id), 1},
		{"a forgotten cancellation", ended("open", "canceled", id), 1},
		{"a forgotten decision to give up", ended("fired", "given_up", id), 1},
		{"a forgotten rebooking", ended("open", "rebooked", id), 1},
		{"a forgotten end", ended("gone", "fired", id), 1},
		{"an end of a dropped ledger", ended("gone", "fired", "dropped"), 0},
	} {
		cell := recovery.Report{Source: "shop", Epoch: restoredTo, TimerLedger: id}
		review, findings, err := recovery.CompareTimers(ctx, d, cell, func(visit func(recovery.CellTimer) error) error { return visit(tc.timer) })
		if err != nil || review.Conflicts != tc.conflicts || review.Ledger != id || review.Epoch != cell.Epoch {
			t.Errorf("%s: %+v, %+v, %v", tc.name, review, findings, err)
		}
	}
}

// Resume needs a review of the ledger that the storage names, without a
// contradiction, or the decision to go on without it.
func TestAnApprovalCoversTheTimerLedger(t *testing.T) {
	report := &recovery.Report{Source: "shop", Epoch: scheduledIn, Previous: restoredTo, TimerLedger: "book"}
	review := func(change func(*recovery.TimerReview)) *recovery.TimerReview {
		r := &recovery.TimerReview{Ledger: "book", Epoch: report.Epoch, Unknown: 3}
		change(r)
		return r
	}
	for _, tc := range []struct {
		name   string
		ledger string
		timers *recovery.TimerReview
		drop   bool
		ok     bool
	}{
		{"nothing", "book", nil, false, false},
		{"nothing without a ledger", "", nil, false, true},
		{"a review", "book", review(func(*recovery.TimerReview) {}), false, true},
		{"a review of a ledger that the Cell does not need", "", review(func(*recovery.TimerReview) {}), false, true},
		{"another ledger", "book", review(func(r *recovery.TimerReview) { r.Ledger = "other" }), false, false},
		{"another epoch", "book", review(func(r *recovery.TimerReview) { r.Epoch = "other" }), false, false},
		{"a contradiction", "book", review(func(r *recovery.TimerReview) { r.Conflicts = 1 }), false, false},
		{"a dropped ledger", "book", nil, true, true},
		{"a dropped ledger with its review", "book", review(func(*recovery.TimerReview) {}), true, false},
		{"no ledger to drop", "", nil, true, false},
	} {
		r := *report
		r.TimerLedger = tc.ledger
		a := recovery.Approval{Epoch: r.Epoch, Digest: r.Digest(), Operator: "ops", Evidence: map[recovery.Question]string{}, Timers: tc.timers, DropTimerLedger: tc.drop}
		if err := a.Check(&r); (err == nil) != tc.ok {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	other := *report
	other.TimerLedger = "other"
	if other.Digest() == report.Digest() {
		t.Error("the digest leaves out the ledger")
	}
}
