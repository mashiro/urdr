package celltest

import (
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// RunRetention checks how long a Cell keeps the outcome of a command. For each
// subtest, open must return a fresh Cell that keeps the outcomes of commands with
// an ID for the retention, or forever when it is 0.
func RunRetention(t *testing.T, open func(t *testing.T, retention time.Duration) urdr.Cell) {
	t.Helper()
	t.Run("forever", func(t *testing.T) {
		c := open(t, 0)
		if err := c.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		checkReplayed(t, c)
	})
	t.Run("expires", func(t *testing.T) { checkExpires(t, open(t, 10*time.Second)) })
}

// checkReplayed commits a command on one stream and one on two, each twice.
func checkReplayed(t *testing.T, c urdr.Cell) {
	t.Helper()
	for _, pair := range []bool{false, true} {
		for _, again := range []bool{false, true} {
			if replayed, err := commitWithID(t, c, pair, 0); err != nil || replayed != again {
				t.Errorf("on two streams = %v, sent again = %v: replayed = %v, %v", pair, again, replayed, err)
			}
		}
	}
}

// commitWithID commits the only command on a stream of its own, or on two. The
// streams are at the version expected.
func commitWithID(t *testing.T, c urdr.Cell, pair bool, expected uint64) (replayed bool, err error) {
	t.Helper()
	d := func(stream string) *v.CommitDecisionRequest {
		return v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: stream, Command: "add", CommandId: "k", ExpectedVersion: expected,
			Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()}}.Build()
	}
	if !pair {
		out, err := c.CommitDecision(t.Context(), d("one"))
		return out.GetReplayed(), err
	}
	out, err := c.CommitAtomic(t.Context(), v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{d("first"), d("second")}}.Build())
	return out.GetReplayed(), err
}

// checkExpires waits until the outcomes of commands have expired. The same command
// ID is then a new command. The outcome of an effect stays, because its event can
// wait for longer than the retention.
func checkExpires(t *testing.T, c urdr.Cell) {
	t.Parallel()
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	checkReplayed(t, c)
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
	// Time is what expires an outcome, so this has to wait for it. A Cell may
	// store the end in whole seconds, rounded up.
	time.Sleep(11 * time.Second)
	for _, pair := range []bool{false, true} {
		if replayed, err := commitWithID(t, c, pair, 1); err != nil || replayed {
			t.Errorf("after the retention, on two streams = %v: replayed = %v, %v", pair, replayed, err)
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
}

// Clocked is a Cell for RunClock.
type Clocked struct {
	Cell urdr.Cell
	// Ahead puts the clock of the Cell's storage ahead. It is nil when the
	// storage decides nothing by a clock of its own.
	Ahead func(time.Duration)
}

// RunClock checks what a Cell forgets as time passes: the outcomes of commands,
// but not those of firings, and the processes that are silent. For each subtest,
// open must return a fresh Cell whose processes read the time with clock.
func RunClock(t *testing.T, open func(t *testing.T, clock func() time.Time) Clocked) {
	t.Helper()
	t.Run("firing", func(t *testing.T) { checkFiringKept(t, open) })
	t.Run("processes", func(t *testing.T) { checkProcesses(t, open) })
}

// checkFiringKept lets the outcomes of two commands expire. That of a committed
// firing stays, because a worker can try it again at any time.
func checkFiringKept(t *testing.T, open func(t *testing.T, clock func() time.Time) Clocked) {
	clock := &leadingClock{}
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

// leadingClock is a clock that a test puts ahead.
type leadingClock struct{ lead atomic.Int64 }

func (c *leadingClock) now() time.Time { return time.Now().Add(time.Duration(c.lead.Load())) }

func (c *leadingClock) ahead(d time.Duration) { c.lead.Store(int64(d)) }

// checkProcesses records processes, some of which stop, crash or are silent for a
// while.
func checkProcesses(t *testing.T, open func(t *testing.T, clock func() time.Time) Clocked) {
	clock := &leadingClock{}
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
