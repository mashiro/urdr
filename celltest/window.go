package celltest

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

// RunRetention checks how long a Cell decides a prepared request and keeps
// its outcome. For each subtest, open must return a fresh Cell that keeps the
// outcomes of commands with an ID for the retention, or forever when it is 0.
func RunRetention(t *testing.T, open func(t *testing.T, retention time.Duration) urdr.Cell) {
	t.Helper()
	t.Run("forever", func(t *testing.T) { checkWindow(t, open(t, 0), 0) })
	t.Run("a-day", func(t *testing.T) { checkWindow(t, open(t, 24*time.Hour), 24*time.Hour) })
	t.Run("until-decide-before", func(t *testing.T) { checkKeptUntilDecideBefore(t, open(t, 10*time.Second)) })
}

// windowedCommand is a command on one stream, or on two.
type windowedCommand struct {
	c    urdr.Cell
	pair bool
}

func (w windowedCommand) decision(stream, id string, prepared bool, before time.Time) *v.CommitDecisionRequest {
	r := v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: stream, Command: "add", CommandId: id, Prepared: prepared,
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()}}.Build()
	if !before.IsZero() {
		r.SetDecideBefore(timestamppb.New(before))
	}
	return r
}

// commit decides on streams of its own, so that nothing but the window can
// refuse it.
func (w windowedCommand) commit(t *testing.T, id string, prepared bool, before time.Time) (replayed bool, err error) {
	t.Helper()
	if w.pair {
		out, err := w.c.CommitAtomic(t.Context(), v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{
			w.decision(id+"-1", id, prepared, before), w.decision(id+"-2", id, prepared, before),
		}}.Build())
		return out.GetReplayed(), err
	}
	out, err := w.c.CommitDecision(t.Context(), w.decision(id+"-1", id, prepared, before))
	return out.GetReplayed(), err
}

func (w windowedCommand) lookup(t *testing.T, id string, before time.Time) (found bool, err error) {
	t.Helper()
	found, undecided, err := w.ask(t, id, true, before)
	if err == nil && !found && undecided != id {
		t.Errorf("the Cell found no outcome of %s and says that %q is undecided", id, undecided)
	}
	return found, err
}

// ask also returns which prepared request the Cell says is undecided.
func (w windowedCommand) ask(t *testing.T, id string, prepared bool, before time.Time) (found bool, undecided string, err error) {
	t.Helper()
	r := v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: id + "-1", Command: "add", CommandId: id, Prepared: prepared}.Build()
	if !before.IsZero() {
		r.SetDecideBefore(timestamppb.New(before))
	}
	if w.pair {
		out, err := w.c.LookupAtomic(t.Context(), v.LookupAtomicRequest_builder{First: r, SecondStreamType: "cart", SecondStreamId: id + "-2"}.Build())
		return out.HasOutcome(), out.GetUndecidedCommandId(), err
	}
	r.SetHistoryAfterVersion(0)
	out, err := w.c.LookupDecision(t.Context(), r)
	return out.HasOutcome(), out.GetUndecidedCommandId(), err
}

func (w windowedCommand) written(t *testing.T, id string) uint64 {
	t.Helper()
	h, err := w.c.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: id + "-1"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return h.GetThroughVersion()
}

func checkWindow(t *testing.T, c urdr.Cell, retention time.Duration) {
	t.Helper()
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	id := identityOf(t, c)
	if id.HasDecideBefore() != (retention > 0) {
		t.Fatalf("decide_before = %v with a retention of %v", id.GetDecideBefore(), retention)
	}
	if left := time.Until(id.GetDecideBefore().AsTime()); retention > 0 && (left < retention-time.Minute || left > retention+time.Minute) {
		t.Errorf("a new request may be decided for %v, want %v", left, retention)
	}
	now := time.Now()
	past, ended := now.Add(-2*cellatomic.ClockSkew), now.Add(-10*time.Second)
	soon, later := now.Add(time.Hour), now.Add(retention+time.Hour)
	// Only after past has every process stopped to decide the request. The
	// others may still be decided, by another process or later. The retention of
	// this Cell refuses none that was prepared under another one.
	for _, w := range []windowedCommand{{c, false}, {c, true}} {
		name := "one-stream"
		if w.pair {
			name = "two-streams"
		}
		t.Run(name, func(t *testing.T) {
			for _, r := range []struct {
				id       string
				prepared bool
				before   time.Time
				refused  string
			}{
				{"plain", false, time.Time{}, ""},
				{"lasting", true, time.Time{}, ""},
				{"past", true, past, cellatomic.ResendExpiredReason},
				{"ended", true, ended, cellatomic.ResendUndecidedReason},
				{"soon", true, soon, ""},
				{"later", true, later, ""},
			} {
				id := name + "-" + r.id
				_, err := w.commit(t, id, r.prepared, r.before)
				if r.refused != "" {
					wantReason(t, err, r.refused)
				} else if err != nil {
					t.Errorf("%s: %v", r.id, err)
				}
				if wrote := w.written(t, id) > 0; wrote != (r.refused == "") {
					t.Errorf("%s: wrote = %v, refused = %q", r.id, wrote, r.refused)
				}
				if r.refused != "" {
					continue
				}
				// A recorded outcome answers at any time.
				if replayed, err := w.commit(t, id, r.prepared, r.before); err != nil || !replayed {
					t.Errorf("%s again: replayed = %v, %v", r.id, replayed, err)
				}
				if replayed, err := w.commit(t, id, true, past); err != nil || !replayed {
					t.Errorf("%s after its time: replayed = %v, %v", r.id, replayed, err)
				}
				if found, err := w.lookup(t, id, past); err != nil || !found {
					t.Errorf("lookup of %s after its time: %v, %v", r.id, found, err)
				}
			}
			for _, before := range []time.Time{soon, {}} {
				if found, err := w.lookup(t, name+"-none", before); err != nil || found {
					t.Errorf("lookup of an undecided command = %v, %v", found, err)
				}
			}
			if found, undecided, err := w.ask(t, name+"-none", false, time.Time{}); err != nil || found || undecided != "" {
				t.Errorf("lookup of a command that is not prepared = %v, %q, %v", found, undecided, err)
			}
			// The outcome may be gone already, so this is no proof that there
			// is none.
			_, err := w.lookup(t, name+"-none", ended)
			wantReason(t, err, cellatomic.ResendUndecidedReason)
			_, err = w.lookup(t, name+"-none", past)
			wantReason(t, err, cellatomic.ResendExpiredReason)
		})
	}
}

// checkKeptUntilDecideBefore prepares a request with a clock that is a second
// and a half ahead. Its outcome must outlast the Cell's own retention until
// the Cell decides the request no more.
func checkKeptUntilDecideBefore(t *testing.T, c urdr.Cell) {
	t.Parallel()
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	before := identityOf(t, c).GetDecideBefore().AsTime().Add(1500 * time.Millisecond)
	commands := map[string]windowedCommand{"one": {c, false}, "two": {c, true}}
	for id, w := range commands {
		if _, err := w.commit(t, id, true, before); err != nil {
			t.Fatal(err)
		}
	}
	// These were decided without preparing them, so their outcomes would go with
	// the retention. A prepared request finds each of them in time.
	far := before.Add(time.Hour)
	finds := map[string]func(w windowedCommand, id string) (bool, error){
		"lookup":         func(w windowedCommand, id string) (bool, error) { return w.lookup(t, id, far) },
		"commit":         func(w windowedCommand, id string) (bool, error) { return w.commit(t, id, true, far) },
		"lookup-forever": func(w windowedCommand, id string) (bool, error) { return w.lookup(t, id, time.Time{}) },
		"commit-forever": func(w windowedCommand, id string) (bool, error) { return w.commit(t, id, true, time.Time{}) },
		"twice": func(w windowedCommand, id string) (bool, error) {
			if found, err := w.lookup(t, id, far); err != nil || !found {
				return found, err
			}
			return w.lookup(t, id, before.Add(-5*time.Second)) // It takes nothing away.
		},
	}
	eachFound := func(check func(w windowedCommand, how, id string)) {
		for shape, w := range commands {
			for how := range finds {
				check(w, how, "plain-"+shape+"-"+how)
			}
		}
	}
	eachFound(func(w windowedCommand, how, id string) {
		if _, err := w.commit(t, id, false, time.Time{}); err != nil {
			t.Fatal(err)
		}
		if found, err := finds[how](w, id); err != nil || !found {
			t.Errorf("%s of a command that was not prepared = %v, %v", id, found, err)
		}
	})
	// The event of an effect can wait for longer than the retention.
	sender := newSendingCell(t, c, "kept-source")
	sent := map[string]sentCommand{
		"reaction/kept-one": {"add", "one", []string{"kept-a"}, ""},
		"reaction/kept-two": {"add", "one", []string{"kept-b", "kept-c"}, ""},
	}
	for id, s := range sent {
		if _, err := s.commit(t, sender, id); err != nil {
			t.Fatal(err)
		}
	}
	// Time is what expires an outcome, so this has to wait for it.
	time.Sleep(time.Until(before) - 500*time.Millisecond)
	for id, w := range commands {
		if replayed, err := w.commit(t, id, true, before); err != nil || !replayed {
			t.Errorf("%s before the end: replayed = %v, %v", id, replayed, err)
		}
	}
	// A Cell may store the end in whole seconds, rounded up.
	time.Sleep(time.Until(before.Truncate(time.Second)) + 1050*time.Millisecond)
	// The outcome has expired and is kept for another ClockSkew. Its request
	// still gets it, and the command ID is free for others.
	for id, w := range commands {
		if replayed, err := w.commit(t, id, true, before); err != nil || !replayed {
			t.Errorf("%s after the end: replayed = %v, %v", id, replayed, err)
		}
		if found, err := w.lookup(t, id, before); err != nil || !found {
			t.Errorf("lookup of %s after the end: %v, %v", id, found, err)
		}
		if found, _, err := w.ask(t, id, false, time.Time{}); err != nil || found {
			t.Errorf("lookup of %s after the end, not prepared: %v, %v", id, found, err)
		}
		if got := w.written(t, id); got != 1 {
			t.Errorf("%s wrote %d events, want 1", id, got)
		}
	}
	for id, s := range sent {
		if out, err := s.lookup(t, c, id, sender.source); err != nil || !out.GetReplayed() {
			t.Errorf("the lookup of %s after the retention = %v, %v", id, out, err)
		}
		s.payload = "two"
		if out, err := s.commit(t, sender, id); err != nil || !out.HasAdopted() {
			t.Errorf("%s with another payload after the retention = %v, %v", id, out, err)
		}
	}
	eachFound(func(w windowedCommand, _, id string) {
		if found, _, err := w.ask(t, id, false, time.Time{}); err != nil || !found {
			t.Errorf("the outcome of %s, which a prepared request found, is there = %v, %v", id, found, err)
		}
		if replayed, err := w.commit(t, id, true, far); err != nil || !replayed {
			t.Errorf("%s by the prepared request after the retention: replayed = %v, %v", id, replayed, err)
		}
	})
}

// Deadline is a Cell for RunDeadline.
type Deadline struct {
	Cell urdr.Cell
	// Ahead puts the clock of the Cell's storage ahead. It is nil when the
	// storage decides nothing by a clock of its own.
	Ahead func(time.Duration)
}

// RunDeadline checks that nothing is decided after the Cell said that a
// request has expired. For each subtest, open must return a fresh Cell whose
// processes read the time with clock.
//
// An attempt stops for a while after it read the clock, at each of its
// readings in turn. Meanwhile the time of the request ends, and another caller
// asks about it.
func RunDeadline(t *testing.T, open func(t *testing.T, clock func() time.Time) Deadline) {
	t.Helper()
	t.Run("firing", func(t *testing.T) { checkFiringKept(t, open) })
	t.Run("processes", func(t *testing.T) { checkProcesses(t, open) })
	for _, shape := range Shapes {
		for _, asks := range []string{"lookup", "commit"} {
			t.Run(shape.Name+"-"+asks, func(t *testing.T) {
				t.Parallel()
				clock := &stoppingClock{}
				d := open(t, clock.now)
				if err := d.Cell.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
				reading := 1
				for checkDeadline(t, d, clock, reading, shape, asks == "commit") {
					reading++
				}
				if reading == 1 {
					t.Error("an attempt never reads the clock")
				}
			})
		}
	}
}

// checkFiringKept lets the outcomes of two commands expire. That of a committed
// firing stays, because a worker can try it again at any time.
func checkFiringKept(t *testing.T, open func(t *testing.T, clock func() time.Time) Deadline) {
	clock := &stoppingClock{}
	d := open(t, clock.now)
	if err := d.Cell.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	commit := func(stream string, firing bool) bool {
		t.Helper()
		out, err := d.Cell.CommitDecision(t.Context(), v.CommitDecisionRequest_builder{
			StreamType: "cart", StreamId: stream, Command: "add", CommandId: "timer/one", Rejection: []byte("no"), EphemeralOutcome: true, Firing: firing,
		}.Build())
		if err != nil {
			t.Fatal(stream, err)
		}
		return out.GetReplayed()
	}
	for _, later := range []time.Duration{0, 0, 100 * 24 * time.Hour} {
		clock.ahead(later)
		if d.Ahead != nil {
			d.Ahead(later)
		}
		commit("other", false)
		commit("fired", true)
	}
	if !commit("fired", true) {
		t.Error("the Cell forgot the outcome of a firing")
	}
	clock.ahead(200 * 24 * time.Hour)
	if d.Ahead != nil {
		d.Ahead(200 * 24 * time.Hour)
	}
	if commit("other", false) {
		t.Error("the outcome of another command did not expire, so this test shows nothing")
	}
	if !commit("fired", true) {
		t.Error("the Cell forgot the outcome of a firing")
	}
}

// Shapes are the kinds of decisions that a prepared request can have.
var Shapes = []Shape{
	{Name: "events", streams: 1, events: 1},
	{Name: "no-events", streams: 1},
	{Name: "rejection", streams: 1, rejection: []byte("no")},
	{Name: "two-streams", streams: 2, events: 1},
	{Name: "two-streams-rejection", streams: 2, rejection: []byte("no")},
}

// Shape is one kind of decision.
type Shape struct {
	Name      string
	streams   int
	events    int
	rejection []byte
}

// Commit commits a decision of the shape for a prepared request on a new
// stream, or two.
func (s Shape) Commit(ctx context.Context, c urdr.Cell, id string, before time.Time) (replayed bool, err error) {
	var ds []*v.CommitDecisionRequest
	for n := range s.streams {
		r := v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: id + "-" + strconv.Itoa(n), Command: "add", CommandId: id,
			Prepared: true, DecideBefore: timestamppb.New(before), Rejection: s.rejection}.Build()
		if s.events > 0 {
			r.SetEvents([]*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()})
		}
		ds = append(ds, r)
	}
	if len(ds) == 1 {
		out, err := c.CommitDecision(ctx, ds[0])
		return out.GetReplayed(), err
	}
	out, err := c.CommitAtomic(ctx, v.CommitAtomicRequest_builder{Decisions: ds}.Build())
	return out.GetReplayed(), err
}

// Lookup asks for the outcome of what Commit sends.
func (s Shape) Lookup(ctx context.Context, c urdr.Cell, id string, before time.Time) (found bool, err error) {
	r := v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: id + "-0", Command: "add", CommandId: id, Prepared: true, DecideBefore: timestamppb.New(before)}.Build()
	if s.streams == 1 {
		out, err := c.LookupDecision(ctx, r)
		return out.HasOutcome(), err
	}
	out, err := c.LookupAtomic(ctx, v.LookupAtomicRequest_builder{First: r, SecondStreamType: "cart", SecondStreamId: id + "-1"}.Build())
	return out.HasOutcome(), err
}

// checkDeadline stops an attempt at a reading of the clock. It reports whether
// the attempt read the clock that often.
func checkDeadline(t *testing.T, d Deadline, clock *stoppingClock, reading int, s Shape, sends bool) bool {
	t.Helper()
	ctx := t.Context()
	id := "k" + strconv.Itoa(reading)
	before := time.Now().Add(20 * time.Second)
	if d.Ahead != nil {
		d.Ahead(0)
	}
	clock.start(reading)
	attempt := make(chan error, 1)
	go func() {
		_, err := s.Commit(ctx, d.Cell, id, before)
		attempt <- err
	}()
	select {
	case <-clock.reached:
	case err := <-attempt:
		if err != nil {
			t.Errorf("an attempt in time failed: %v", err)
		}
		return false
	}
	clock.ahead(2 * cellatomic.ClockSkew)
	if d.Ahead != nil {
		d.Ahead(2 * cellatomic.ClockSkew)
	}
	type result struct {
		found bool
		err   error
	}
	answer := make(chan result, 1)
	go func() {
		var r result
		if sends {
			r.found, r.err = s.Commit(ctx, d.Cell, id, before)
		} else {
			r.found, r.err = s.Lookup(ctx, d.Cell, id, before)
		}
		answer <- r
	}()
	// A Cell may have the caller wait for the attempt.
	var first result
	answered := false
	select {
	case first = <-answer:
		answered = true
	case <-time.After(200 * time.Millisecond):
	}
	close(clock.resume)
	err := <-attempt
	if !answered {
		first = <-answer
	}
	if first.err == nil && !first.found {
		t.Error("another caller decided the request after its time, or was told that it has no outcome")
	}
	found, last := s.Lookup(ctx, d.Cell, id, before)
	switch {
	case cellatomic.ReasonOf(first.err) == cellatomic.ResendExpiredReason && (err == nil || found):
		t.Error("the request was decided after it was reported as expired")
	case err == nil && !found:
		t.Errorf("the decision of the attempt is not found: %v", last)
	case err != nil && !found:
		wantReason(t, last, cellatomic.ResendExpiredReason)
	}
	return true
}

// stoppingClock stops the reader that takes the last of the readings left.
type stoppingClock struct {
	mu      sync.Mutex
	left    int
	offset  time.Duration
	reached chan struct{}
	resume  chan struct{}
}

func (c *stoppingClock) now() time.Time {
	c.mu.Lock()
	now, reached, resume := time.Now().Add(c.offset), c.reached, c.resume
	stop := c.left == 1
	c.left = max(c.left-1, 0)
	c.mu.Unlock()
	if stop {
		close(reached)
		<-resume
	}
	return now
}

func (c *stoppingClock) start(readings int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.left, c.offset, c.reached, c.resume = readings, 0, make(chan struct{}), make(chan struct{})
}

func (c *stoppingClock) ahead(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.offset = d
}

// checkProcesses records processes, some of which stop, crash or are silent for a
// while.
func checkProcesses(t *testing.T, open func(t *testing.T, clock func() time.Time) Deadline) {
	clock := &stoppingClock{}
	d := open(t, clock.now)
	ctx := t.Context()
	if err := d.Cell.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	record := func(id string, stopped bool) {
		t.Helper()
		p := v.Process_builder{Id: id, Version: "v1", Knows: []*v.KnownCases{v.KnownCases_builder{StreamType: "cart", Numbers: []int32{1, 3}}.Build()}}.Build()
		if _, err := d.Cell.RecordProcess(ctx, v.RecordProcessRequest_builder{SourceEpoch: d.Cell.Epoch(), Process: p, Stopped: stopped}.Build()); err != nil {
			t.Fatal(id, err)
		}
	}
	has := func(want ...string) {
		t.Helper()
		out, err := d.Cell.ListProcesses(ctx, &v.ListProcessesRequest{})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, p := range out.GetProcesses() {
			got = append(got, p.GetId())
			if k := p.GetKnows(); p.GetVersion() != "v1" || !p.HasSeenAt() || len(k) != 1 || k[0].GetStreamType() != "cart" || !slices.Equal(k[0].GetNumbers(), []int32{1, 3}) {
				t.Errorf("the record is %v", p)
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("the processes are %q, want %q", got, want)
		}
	}
	at := func(after time.Duration) {
		clock.ahead(after)
		if d.Ahead != nil {
			d.Ahead(after)
		}
	}
	has()
	record("a", false)
	record("b", false)
	record("c", false)
	has("a", "b", "c")
	record("b", true)
	record("b", true)
	has("a", "c")
	at(40 * time.Second)
	record("a", false)
	has("a", "c")
	at(70 * time.Second)
	has("a") // Nobody has heard of c for more than a minute.
	record("c", false)
	has("a", "c")
	at(3 * time.Minute)
	record("d", false)
	has("d")
	if _, err := d.Cell.ListProcesses(ctx, v.ListProcessesRequest_builder{Forget: true}.Build()); err != nil {
		t.Fatal(err)
	}
	has("d")
	entries, err := d.Cell.ScanState(ctx, v.ScanStateRequest_builder{Prefix: "process/", Limit: 10}.Build())
	if err != nil || len(entries.GetEntries()) != 1 {
		t.Errorf("the Cell keeps the records %v, %v", entries, err)
	}
	// A process that comes back is not removed with its former record.
	for i := range 20 {
		at(3*time.Minute + time.Duration(2*i+2)*time.Minute)
		var wg sync.WaitGroup
		wg.Go(func() {
			if _, err := d.Cell.ListProcesses(ctx, v.ListProcessesRequest_builder{Forget: true}.Build()); err != nil {
				t.Error(err)
			}
		})
		record("d", false)
		wg.Wait()
		has("d")
	}
	if _, err := d.Cell.RecordProcess(ctx, v.RecordProcessRequest_builder{SourceEpoch: d.Cell.Epoch(), Process: &v.Process{}}.Build()); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("a process without an ID: %v", err)
	}
}
