package celltest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/celltail"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

// Storage is one storage that the tests open several times, back up and
// restore. Its methods register any cleanup on the test they were made for.
type Storage interface {
	// Open opens the storage as another process does.
	Open(ctx context.Context) (urdr.Cell, error)
	Recover(ctx context.Context) (recovery.Storage, error)
	// Backup copies the contents. Each call of restore puts the copy into
	// another storage. Nothing writes during the call.
	Backup(t *testing.T) (restore func() Storage)
}

// RunRestore checks what a Cell keeps and refuses after its storage was
// restored. For each subtest, open must return a new and empty Storage.
func RunRestore(t *testing.T, open func(*testing.T) Storage) {
	t.Helper()
	t.Run("reuse", func(t *testing.T) { checkEpochReuse(t, open(t)) })
	t.Run("twice", func(t *testing.T) { checkRestoredTwice(t, open(t)) })
	t.Run("isolated", func(t *testing.T) { checkIsolated(t, open(t)) })
	t.Run("chain", func(t *testing.T) { checkRestoreChain(t, open(t)) })
	t.Run("names", func(t *testing.T) { checkRestoredNames(t, open(t)) })
	t.Run("copies", func(t *testing.T) { checkRestoredCopies(t, open(t)) })
	t.Run("damaged marker", func(t *testing.T) { checkDamagedMarker(t, open(t)) })
	t.Run("schedules", func(t *testing.T) { checkRestoredSchedules(t, open(t)) })
	t.Run("evidence", func(t *testing.T) { checkRestoredEvidence(t, open(t)) })
	t.Run("polls", func(t *testing.T) { checkStalePolls(t, open(t)) })
	t.Run("deletions", func(t *testing.T) { checkRestoredDeletions(t, open(t)) })
	t.Run("steps", func(t *testing.T) { checkRestoredSteps(t, open(t)) })
	t.Run("sends", func(t *testing.T) { checkRestoredSends(t, open(t)) })
	t.Run("work gaps", func(t *testing.T) { checkRestoredWorkGaps(t, open(t)) })
	t.Run("fixed sends", func(t *testing.T) { checkRestoredFixedSends(t, open(t)) })
	t.Run("fixed erasure", func(t *testing.T) { checkRestoredFixedErasure(t, open(t)) })
	t.Run("interrupted deletions", func(t *testing.T) { checkInterruptedDeletions(t, open(t)) })
	t.Run("erasures", func(t *testing.T) { checkRestoredErasures(t, open(t)) })
	t.Run("foreign ledger", func(t *testing.T) { checkForeignLedger(t, open(t)) })
	t.Run("erased work", func(t *testing.T) { checkRestoredWork(t, open(t)) })
	t.Run("overlapping erasures", func(t *testing.T) { checkOverlappingLedger(t, open(t)) })
	t.Run("emission", func(t *testing.T) { checkRestoredEmission(t, open(t)) })
	t.Run("handover", func(t *testing.T) { checkRestoredHandover(t, open(t)) })
	t.Run("concurrent", func(t *testing.T) { checkIsolateConcurrent(t, open(t)) })
}

// restored is a storage under test with the test's helpers.
type restored struct {
	Storage
	t *testing.T
}

func (r restored) open() *writer {
	r.t.Helper()
	c, err := r.Open(r.t.Context())
	if err != nil {
		r.t.Fatal(err)
	}
	return newWriter(r.t, c)
}

func (r restored) recovery() recovery.Storage {
	r.t.Helper()
	s, err := r.Recover(r.t.Context())
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() {
		if err := s.Close(); err != nil {
			r.t.Error(err)
		}
	})
	return s
}

// approve answers every question of the report.
func approve(r *recovery.Report) recovery.Approval {
	a := recovery.Approval{Epoch: r.Epoch, Digest: r.Digest(), Operator: "test", Evidence: map[recovery.Question]string{}}
	for _, q := range r.Questions {
		a.Evidence[q] = "nothing was lost"
	}
	return a
}

// restart isolates and resumes the storage in a new epoch.
func (r restored) restart() (*recovery.Report, string) { r.t.Helper(); return r.restartWith(nil) }

// restartWith compares the timers with the ledger too.
func (r restored) restartWith(l recovery.TimerLedger) (*recovery.Report, string) {
	r.t.Helper()
	s, epoch := r.recovery(), recovery.NewEpoch()
	if err := s.Isolate(r.t.Context(), epoch); err != nil {
		r.t.Fatal(err)
	}
	report, err := s.Inspect(r.t.Context())
	if err != nil {
		r.t.Fatal(err)
	}
	approval := approve(report)
	if l != nil {
		if approval.Timers, _, err = recovery.ReviewTimers(r.t.Context(), s, l); err != nil {
			r.t.Fatal(err)
		}
	}
	if err := s.Resume(r.t.Context(), approval); err != nil {
		r.t.Fatal(err)
	}
	return report, epoch
}

func wantCode(t *testing.T, what string, err error, want connect.Code) {
	t.Helper()
	if connect.CodeOf(err) != want {
		t.Errorf("%s: %v, want %v", what, err, want)
	}
}

func wantRestored(t *testing.T, what string, err error) {
	t.Helper()
	if !cellatomic.IsRestored(err) || connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("%s: %v, want the refusal of a process from before the restore", what, err)
	}
}

// wantAnswer accepts an answer, also that the request can have none.
func wantAnswer(t *testing.T, what string, err error) {
	t.Helper()
	if err != nil && connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("%s in a current process: %v", what, err)
	}
}

// records reads a stream and checks what every reader says about its events.
func (w *writer) records(id string) []*v.ClusterRecord {
	w.t.Helper()
	h, err := w.ReadHistory(w.t.Context(), v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: id}.Build())
	if err != nil {
		w.t.Fatal(err)
	}
	before := ""
	for _, rec := range h.GetRecords() {
		at := rec.GetPosition()
		got, err := w.ReadEvent(w.t.Context(), v.ReadEventRequest_builder{Position: at}.Build())
		if err != nil || got.GetRecord().GetPosition() != at || string(got.GetRecord().GetEvent().GetData()) != string(rec.GetEvent().GetData()) {
			w.t.Fatal(at, got, err)
		}
		if cmp, ok := w.ComparePositions(before, at); before != "" && (!ok || cmp != -1) {
			w.t.Fatal("order in the log", before, at, cmp, ok)
		}
		before = at
	}
	return h.GetRecords()
}

func positions(records []*v.ClusterRecord) []string {
	out := make([]string, len(records))
	for i, r := range records {
		out[i] = r.GetPosition()
	}
	return out
}

func epochOf(t *testing.T, position string) string {
	t.Helper()
	p, err := store.ParsePosition(position)
	if err != nil {
		t.Fatal(err)
	}
	return p.Epoch
}

// replayed returns the positions of a replay of the whole log.
func (w *writer) replayed() map[string]bool {
	w.t.Helper()
	out := map[string]bool{}
	cuts, err := w.CaptureReplay(w.t.Context(), v.CaptureReplayRequest_builder{StreamType: "cart"}.Build())
	if err != nil {
		w.t.Fatal(err)
	}
	for _, cut := range cuts.GetCuts() {
		after := ""
		for {
			page, err := w.ReadReplay(w.t.Context(), v.ReadReplayRequest_builder{StreamType: "cart", Source: cut.GetSource(), Shard: cut.GetShard(), AfterPosition: after, EndPosition: cut.GetEndPosition(), Limit: 2}.Build())
			if err != nil {
				w.t.Fatal(err)
			}
			for _, rec := range page.GetRecords() {
				out[rec.GetPosition()] = true
			}
			if page.GetDone() {
				break
			}
			after = page.GetNextPosition()
		}
	}
	return out
}

func (w *writer) resume(name string) {
	w.t.Helper()
	if _, err := w.PauseSubscriber(w.t.Context(), v.PauseSubscriberRequest_builder{Subscriber: name, Actor: "test"}.Build()); err != nil {
		w.t.Fatal(err)
	}
}

// drain acknowledges every event and returns the positions.
func (w *writer) drain(name string) []string {
	w.t.Helper()
	var out []string
	for {
		g, err := pullGrant(w.t.Context(), w, name)
		if err != nil {
			w.t.Fatal(err)
		}
		if g.GetGrantId() == "" {
			return out
		}
		out = append(out, positions(g.GetRecords())...)
		if _, err := w.Ack(w.t.Context(), v.AckRequest_builder{Subscriber: name, GrantId: g.GetGrantId()}.Build()); err != nil {
			w.t.Fatal(err)
		}
	}
}

// checkEpochReuse forces the same name on two restores. Neither an old
// backup nor one taken in isolation may put an opened epoch back in use.
func checkEpochReuse(t *testing.T, s Storage) {
	ctx := t.Context()
	r := restored{s, t}
	r.open().commit(writes{"account", 1})
	before := s.Backup(t)
	epoch := recovery.NewEpoch()
	if err := r.recovery().Isolate(ctx, epoch); err != nil {
		t.Fatal(err)
	}
	during := s.Backup(t)
	db := r.recovery()
	report, err := db.Inspect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	approval := approve(report)
	if err := db.Resume(ctx, approval); err != nil {
		t.Fatal(err)
	}
	same := restored{during(), t}
	wantCode(t, "resume a copy in an opened epoch", same.recovery().Resume(ctx, approval), connect.CodeFailedPrecondition)
	older := restored{before(), t}
	wantCode(t, "reuse an epoch absent from the backup", older.recovery().Isolate(ctx, epoch), connect.CodeFailedPrecondition)
	older.restart()
}

// checkRestoredTwice restores one backup two times and commits different events
// at the same place. Whatever one of them says must not hold for the other.
func checkRestoredTwice(t *testing.T, s Storage) {
	ctx := t.Context()
	first := restored{s, t}.open()
	source, begin := first.PositionInfo().GetSource(), first.Epoch()
	const kept, sub = "kept", "list"
	keptRequest := first.request(writes{kept, 2})
	committed, err := first.CommitAtomic(ctx, keptRequest)
	if err != nil {
		t.Fatal(err)
	}
	old := positions(first.records(kept))
	first.start(sub, v.StartSubscriberRequest_builder{})
	first.ack(sub, 1)
	grant, err := pullGrant(ctx, first, sub)
	if err != nil || len(grant.GetRecords()) != 1 {
		t.Fatal(grant, err)
	}
	log := celltail.New(first, false, nil)
	if _, err := log.Open(ctx, "", 0); err != nil {
		t.Fatal(err)
	}
	stop := errors.New("one event")
	var cursor string
	if err := log.Follow(ctx, func(_ store.Record, at string) error { cursor = at; return stop }); !errors.Is(err, stop) {
		t.Fatal(err)
	}
	restore := s.Backup(t)
	// The restores remove this event. The copy can end older connections.
	first = restored{s, t}.open()
	first.heads, first.next = map[string]uint64{kept: 2}, 100
	removed := first.commit(writes{kept, 1})
	gone := first.records(kept)[2].GetPosition()

	type branch struct {
		*writer
		token, position string
	}
	var branches []branch
	for _, name := range []string{"left", "right"} {
		copied := restored{restore(), t}
		report, epoch := copied.restart()
		w := copied.open()
		w.heads = map[string]uint64{kept: 2}
		if report.Source != source || report.Previous != begin || report.Events != 2 || len(report.Problems) != 0 || w.PositionInfo().GetSource() != source || w.Epoch() != epoch || epoch == begin {
			t.Fatalf("%s: report %+v, epoch %q", name, report, w.Epoch())
		}
		out, err := w.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: kept, Command: "add", CommandId: name, ExpectedVersion: 2,
			Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte(name)}.Build()}}.Build())
		if err != nil {
			t.Fatal(err)
		}
		got := w.records(kept)
		if len(got) != 3 || got[0].GetPosition() != old[0] || got[1].GetPosition() != old[1] {
			t.Fatalf("%s: positions %q, want them to start with %q", name, positions(got), old)
		}
		if epochOf(t, old[1]) != begin || epochOf(t, got[2].GetPosition()) != epoch {
			t.Fatalf("%s: epochs of %q", name, positions(got))
		}
		replay := w.replayed()
		if len(replay) != 3 || !replay[old[0]] || !replay[old[1]] || !replay[got[2].GetPosition()] {
			t.Fatalf("%s: replay %v", name, replay)
		}
		branches = append(branches, branch{w, out.GetToken(), got[2].GetPosition()})
	}
	left, right := branches[0], branches[1]
	if left.position == right.position || left.position == gone || right.position == gone {
		t.Fatalf("different events have the IDs %q, %q and %q", gone, left.position, right.position)
	}
	for _, b := range branches {
		// The restored checkpoint is before the second event.
		b.resume(sub)
		if got := b.drain(sub); len(got) != 2 || got[0] != old[1] || got[1] != b.position {
			t.Fatalf("delivered %q", got)
		}
		wantPassed(t, b, sub, b.token, passed)
		for _, at := range []string{old[0], b.position} {
			if got, err := b.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: sub, Position: at}.Build()); err != nil || !got.GetPassed() {
				t.Fatal("a kept or new event", at, got, err)
			}
		}
		other := left
		if b.token == left.token {
			other = right
		}
		for name, token := range map[string]string{"the other restore": other.token, "before the restore": committed.GetToken(), "a removed event": removed} {
			got, err := b.Passed(ctx, v.PassedRequest_builder{Subscriber: sub, Token: token}.Build())
			if connect.CodeOf(err) != connect.CodeInvalidArgument || !cellatomic.IsTokenRestored(err) {
				t.Errorf("the token of %s: %v, %v", name, got, err)
			}
		}
		for _, at := range []string{other.position, gone} {
			_, err := b.ReadEvent(ctx, v.ReadEventRequest_builder{Position: at}.Build())
			wantCode(t, "reading an event of another history", err, connect.CodeInvalidArgument)
			_, err = b.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: sub, Position: at}.Build())
			wantCode(t, "asking about an event of another history", err, connect.CodeInvalidArgument)
			_, err = b.ReadReplay(ctx, v.ReadReplayRequest_builder{Source: source, EndPosition: at}.Build())
			wantCode(t, "a replay to an event of another history", err, connect.CodeInvalidArgument)
			if _, err := b.ShardOf(at); connect.CodeOf(err) != connect.CodeInvalidArgument {
				t.Error("the shard of an event of another history", err)
			}
			if _, ok := b.ComparePositions(old[0], at); ok {
				t.Error("compared events of two histories")
			}
		}
		checkRestoredCursors(t, b.writer, []string{old[0], old[1], b.position}, []string{other.position, gone})
		_, err := b.Ack(ctx, v.AckRequest_builder{Subscriber: sub, GrantId: grant.GetGrantId()}.Build())
		wantCode(t, "a grant from before the restore", err, connect.CodeAborted)
		_, err = b.RenewGrant(ctx, v.RenewGrantRequest_builder{Subscriber: sub, GrantId: grant.GetGrantId()}.Build())
		wantCode(t, "renewing a grant from before the restore", err, connect.CodeAborted)
		_, err = celltail.New(b, false, nil).Open(ctx, cursor, 0)
		if connect.CodeOf(err) != connect.CodeInvalidArgument || !cellatomic.IsCursorRestored(err) {
			t.Error("a cursor from before the restore", err)
		}
		// The outcome is kept, and with it the first answer.
		again, err := b.CommitAtomic(ctx, keptRequest)
		if err != nil || !again.GetReplayed() || again.GetToken() != committed.GetToken() {
			t.Error("a command from before the restore", again, err)
		}
	}
}

// checkRestoredCursors reads on from every event of the only stream, across the
// restore. Neither the events that another history has at the same places nor
// keys that the storage never issues may get into a cursor.
func checkRestoredCursors(t *testing.T, c *writer, events, lost []string) {
	t.Helper()
	ctx := t.Context()
	log, err := logposition.Parse(c.PositionInfo())
	if err != nil {
		t.Fatal(err)
	}
	shard, err := log.ShardOf(events[0])
	if err != nil {
		t.Fatal(err)
	}
	resume := func(positions ...string) map[string]error {
		_, capture := c.CaptureReplay(ctx, v.CaptureReplayRequest_builder{ResumePositions: positions}.Build())
		_, latest := c.ReadLatest(ctx, v.ReadLatestRequest_builder{ResumePositions: positions}.Build())
		return map[string]error{"CaptureReplay": capture, "ReadLatest": latest}
	}
	for call, err := range resume(events...) {
		if err != nil {
			t.Errorf("%s from kept and new events: %v", call, err)
		}
	}
	for _, at := range lost {
		calls := resume(events[0], at)
		_, calls["SkipFailure"] = c.SkipFailure(ctx, v.SkipFailureRequest_builder{Subscriber: "list", Position: at}.Build())
		for call, err := range calls {
			wantCode(t, call+" with an event of another history", err, connect.CodeInvalidArgument)
		}
	}
	stop := errors.New("the last event")
	for _, operator := range []bool{false, true} {
		for i, at := range events[:len(events)-1] {
			tail := celltail.New(c, operator, nil)
			if _, err := tail.Open(ctx, log.Cursor(map[int]string{shard: at}), 0); err != nil {
				t.Errorf("a cursor at event %d: %v", i+1, err)
				continue
			}
			var got []string
			var cursor string
			err := tail.Follow(ctx, func(rec store.Record, at string) error {
				got, cursor = append(got, rec.Position), at
				if rec.Position == events[len(events)-1] {
					return stop
				}
				return nil
			})
			if !errors.Is(err, stop) || !slices.Equal(got, events[i+1:]) {
				t.Errorf("after event %d came %q, %v; want %q", i+1, got, err, events[i+1:])
			}
			if ends, err := log.DecodeCursor(cursor); err != nil || ends[shard] != events[len(events)-1] {
				t.Errorf("the last cursor has %v, %v", ends, err)
			}
		}
		for _, at := range events {
			p, err := store.ParsePosition(at)
			if err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{p.Key[:len(p.Key)-1], p.Key + "\x00", strings.Repeat("\x00", len(p.Key)), strings.Repeat("\xff", store.MaxKey)} {
				forged := log.Cursor(map[int]string{shard: log.At(shard, key)})
				for _, shards := range [][]uint32{nil, {uint32((shard + 1) % log.Shards())}} {
					_, err := celltail.New(c, operator, shards).Open(ctx, forged, 0)
					if connect.CodeOf(err) != connect.CodeInvalidArgument || cellatomic.IsCursorRestored(err) {
						t.Errorf("a cursor with the key %q for the shards %v: %v, want InvalidArgument", key, shards, err)
					}
				}
			}
		}
	}
	// A cause can be an event of any history, because nobody looks for it.
	out, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "caused", StreamId: "a", Command: "add", CommandId: "k", CausedBy: lost[0],
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()}}.Build())
	if err != nil {
		t.Fatal("a command caused by an event of another history:", err)
	}
	got, err := c.ReadEvent(ctx, v.ReadEventRequest_builder{Position: tokens.End(t, out.GetToken())}.Build())
	if err != nil || got.GetRecord().GetCausedBy() != lost[0] {
		t.Errorf("the cause became %q, %v; want %q", got.GetRecord().GetCausedBy(), err, lost[0])
	}
}

// checkIsolated covers the steps around a restore of the storage in place.
func checkIsolated(t *testing.T, s Storage) {
	ctx := t.Context()
	r := restored{s, t}
	stale := r.open()
	stale.start("list", v.StartSubscriberRequest_builder{})
	stale.start("idle", v.StartSubscriberRequest_builder{})
	stale.commit(writes{"a", 3})
	stale.ack("list", 1)
	kept := stale.request(writes{"b", 1})
	kept.SetUniques([]*v.UniqueChange{v.UniqueChange_builder{Namespace: "name", Claim: []string{"b"}}.Build()})
	out, err := stale.CommitAtomic(ctx, kept)
	if err != nil {
		t.Fatal(err)
	}
	pair := stale.request(writes{"b", 0}, writes{"a", 0})
	if _, err := stale.CommitAtomic(ctx, pair); err != nil {
		t.Fatal(err)
	}
	refused := stale.request(writes{"b", 0})
	refused.GetDecisions()[0].SetRejection([]byte("no"))
	if _, err := stale.CommitAtomic(ctx, refused); err != nil {
		t.Fatal(err)
	}
	grant, err := pullGrant(ctx, stale, "list")
	if err != nil {
		t.Fatal(err)
	}
	old := staleCalls{pair: pair, refused: refused, grant: grant.GetGrantId(), committed: kept, token: out.GetToken(), eventless: stale.commit(writes{"b", 0}), end: positions(stale.records("a"))[2]}
	checkQueries(t, stale, old, wantAnswer)
	begin, storage, epoch := stale.Epoch(), r.recovery(), recovery.NewEpoch()

	_, err = storage.Inspect(ctx)
	wantCode(t, "inspecting before Isolate", err, connect.CodeFailedPrecondition)
	wantCode(t, "resuming before Isolate", storage.Resume(ctx, recovery.Approval{Epoch: begin}), connect.CodeFailedPrecondition)
	wantCode(t, "isolating in the current epoch", storage.Isolate(ctx, begin), connect.CodeFailedPrecondition)
	wantCode(t, "isolating without an epoch", storage.Isolate(ctx, "bad epoch"), connect.CodeInvalidArgument)
	if err := stale.Check(ctx); err != nil {
		t.Fatal("a refused call changed the storage", err)
	}
	// A lost answer makes an operator repeat the call.
	for range 2 {
		if err := r.recovery().Isolate(ctx, epoch); err != nil {
			t.Fatal(err)
		}
	}
	checkStale(t, stale, old)
	if _, err := s.Open(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition || cellatomic.IsRestored(err) {
		t.Error("opened an isolated storage", err)
	}
	report, err := storage.Inspect(ctx)
	if err != nil || report.Epoch != epoch || report.Previous != begin || report.Events != 4 || len(report.Problems) != 0 || fmt.Sprint(report.Subscribers) != "[idle list]" {
		t.Fatalf("report %+v, %v", report, err)
	}
	if again, err := storage.Inspect(ctx); err != nil || again.Digest() != report.Digest() {
		t.Fatal("another report about the same storage", again, err)
	}
	full := approve(report)
	wantCode(t, "no approval", storage.Resume(ctx, recovery.Approval{Epoch: epoch, Digest: report.Digest()}), connect.CodeFailedPrecondition)
	other := full
	other.Digest = "another"
	wantCode(t, "the approval of another report", storage.Resume(ctx, other), connect.CodeFailedPrecondition)
	if _, err := s.Open(ctx); err == nil {
		t.Fatal("a refused approval opened the storage")
	}
	for range 2 {
		if err := r.recovery().Resume(ctx, full); err != nil {
			t.Fatal(err)
		}
	}
	other.Digest, other.Operator = full.Digest, "somebody else"
	wantCode(t, "another approval afterwards", storage.Resume(ctx, other), connect.CodeFailedPrecondition)
	wantCode(t, "the same epoch again", storage.Isolate(ctx, epoch), connect.CodeFailedPrecondition)
	wantCode(t, "the first epoch again", storage.Isolate(ctx, begin), connect.CodeFailedPrecondition)
	_, err = storage.Inspect(ctx)
	wantCode(t, "inspecting an open storage", err, connect.CodeFailedPrecondition)
	checkStale(t, stale, old)

	w := r.open()
	// A remote Cell is as old as its client, also behind a new server.
	checkStale(t, stale, old)
	w.heads = map[string]uint64{"a": 3, "b": 1}
	w.next = 100
	fresh := w.issue("a")
	fresh.known = old.end
	for what, err := range fresh.uses(t, w) {
		if err != nil && connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("%s in the process that issued it: %v", what, err)
		}
	}
	// To the stale process these look like the ones from before a restore.
	for what, err := range fresh.uses(t, stale) {
		wantRestored(t, what+" in a process from before it was issued", err)
	}
	// The epoch of the new event is unknown there, so no position is right.
	_, err = stale.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: "a"}.Build())
	wantRestored(t, "reading a stream with a new event", err)
	control, err := w.GetState(ctx, v.GetStateRequest_builder{Subscriber: "list"}.Build())
	if err != nil || !control.GetPaused() {
		t.Fatal("the retries of a paused subscriber", control, err)
	}
	progress, err := w.SubscriberProgress(ctx, []string{"list", "idle"})
	if err != nil || !progress[0].Paused || !progress[1].Paused || progress[0].Behind != 4 {
		t.Fatal(progress, err)
	}
	if got := w.drain("list"); len(got) != 0 {
		t.Fatalf("a paused subscriber got %q", got)
	}
	w.resume("list")
	if got := w.drain("list"); len(got) != 4 {
		t.Fatalf("delivered %q", got)
	}
	if got := w.drain("idle"); len(got) != 0 {
		t.Fatalf("another subscriber got %q", got)
	}

	// The stale process cannot use what the storage grants now either.
	w.resume("idle")
	current, err := pullGrant(ctx, w, "idle")
	if err != nil || current.GetGrantId() == "" {
		t.Fatal(current, err)
	}
	checkStaleGrant(t, stale, "idle", current.GetGrantId(), current.GetRecords()[0].GetPosition())
	checkStaleGrant(t, stale, "idle", current.GetGrantId(), fresh.position)
	if _, err := w.RenewGrant(ctx, v.RenewGrantRequest_builder{Subscriber: "idle", GrantId: current.GetGrantId()}.Build()); err != nil {
		t.Fatal("the stale process changed a grant", err)
	}
	left, err := w.GetState(ctx, v.GetStateRequest_builder{Subscriber: "late", Keys: []string{"stale"}}.Build())
	if err != nil || left.GetEntries()[0].GetVersion() != 0 || left.GetGeneration() != 0 {
		t.Fatal("the stale process changed the state", left, err)
	}
	progress, err = w.SubscriberProgress(ctx, []string{"idle", "late"})
	if err != nil || progress[0].Behind != 5 || progress[1].Behind != 5 {
		t.Fatal("the stale process acknowledged events", progress, err)
	}

	// Only a current process can tell that something is from before a restore.
	// One that gets no answer from the storage does not know.
	log, err := logposition.Parse(stale.PositionInfo())
	if err != nil {
		t.Fatal(err)
	}
	before := issued{token: old.token, cursor: log.Cursor(map[int]string{fresh.shard: old.end})}
	closed, cancel := context.WithCancel(ctx)
	cancel()
	for what, err := range before.uses(t, w) {
		if connect.CodeOf(err) != connect.CodeInvalidArgument || !urdr.BeforeRestore(err) || cellatomic.IsRestored(err) {
			t.Errorf("%s from before the restore: %v", what, err)
		}
	}
	for what, err := range before.usesIn(closed, t, w) {
		if err == nil || urdr.BeforeRestore(err) {
			t.Errorf("%s without an answer from the storage: %v", what, err)
		}
	}
	// The next restore makes this process stale too, before anybody resumes.
	if err := r.recovery().Isolate(ctx, recovery.NewEpoch()); err != nil {
		t.Fatal(err)
	}
	for what, err := range before.uses(t, w) {
		wantRestored(t, what+" from two epochs ago in a stale process", err)
	}
}

// issued is what a client got from a Cell.
type issued struct {
	token, cursor string
	// position is empty when only the token and the cursor are used. known is an
	// earlier one on the same shard, from before the restore.
	position, known string
	shard           int
}

// issue commits an event and returns what names it.
func (w *writer) issue(id string) issued {
	w.t.Helper()
	token := w.commit(writes{id, 1})
	log, err := logposition.Parse(w.PositionInfo())
	if err != nil {
		w.t.Fatal(err)
	}
	at := tokens.End(w.t, token)
	shard, err := log.ShardOf(at)
	if err != nil {
		w.t.Fatal(err)
	}
	return issued{token: token, cursor: log.Cursor(map[int]string{shard: at}), position: at, shard: shard}
}

// uses passes what was issued to every call of c that takes it.
func (i issued) uses(t *testing.T, c *writer) map[string]error { return i.usesIn(t.Context(), t, c) }

func (i issued) usesIn(ctx context.Context, t *testing.T, c *writer) map[string]error {
	t.Helper()
	out := map[string]error{}
	for _, name := range []string{"list", "unknown"} {
		_, out["Passed of "+name] = c.Passed(ctx, v.PassedRequest_builder{Subscriber: name, Token: i.token}.Build())
	}
	for _, operator := range []bool{false, true} {
		for _, shards := range [][]uint32{nil, {uint32((i.shard + 1) % c.Shards())}} {
			_, out[fmt.Sprintf("a cursor, operator %v, shards %v", operator, shards)] = celltail.New(c, operator, shards).Open(ctx, i.cursor, 0)
		}
	}
	if i.position == "" {
		return out
	}
	source, shard := c.PositionInfo().GetSource(), int32(i.shard)
	for _, name := range []string{"list", "unknown"} {
		_, out["PassedEvent of "+name] = c.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: name, Position: i.position}.Build())
		_, out["SkipFailure of "+name] = c.SkipFailure(ctx, v.SkipFailureRequest_builder{Subscriber: name, Position: i.position}.Build())
	}
	_, out["ReadEvent"] = c.ReadEvent(ctx, v.ReadEventRequest_builder{Position: i.position}.Build())
	_, out["CaptureReplay"] = c.CaptureReplay(ctx, v.CaptureReplayRequest_builder{ResumePositions: []string{i.position}}.Build())
	_, out["ReadLatest"] = c.ReadLatest(ctx, v.ReadLatestRequest_builder{ResumePositions: []string{i.position}}.Build())
	for what, r := range map[string]*v.ReadReplayRequest{
		"to it":           v.ReadReplayRequest_builder{Source: source, Shard: shard, EndPosition: i.position}.Build(),
		"after it":        v.ReadReplayRequest_builder{Source: source, Shard: shard, AfterPosition: i.position, EndPosition: i.position}.Build(),
		"that it is past": v.ReadReplayRequest_builder{Source: source, Shard: shard, AfterPosition: i.position, EndPosition: i.known}.Build(),
	} {
		_, out["a replay "+what] = c.ReadReplay(ctx, r)
		_, out["an operator's replay "+what] = c.ReadLatest(ctx, v.ReadLatestRequest_builder{Page: r}.Build())
	}
	return out
}

// staleCalls is what a process kept from before the restore.
type staleCalls struct {
	grant            string
	committed        *v.CommitAtomicRequest
	pair, refused    *v.CommitAtomicRequest
	token, eventless string
	// end is the position of the last event of stream a, at version 3.
	end string
}

// checkStale makes every call to the storage in a process that opened it before
// the restore. An answer, also an empty one, would describe a history that is
// not the current one.
func checkStale(t *testing.T, c *writer, old staleCalls) {
	t.Helper()
	ctx := t.Context()
	stage := v.EmissionStage_builder{SourceEpoch: c.Epoch(), OperationId: "stale", Number: 1}.Build()
	wantRestored(t, "Check", c.Check(ctx))
	wantRestored(t, "Migrate", c.Migrate(ctx))
	// A request from this process still has the epoch it expects. It must
	// check the storage before replaying the decision or recording a new one.
	for _, req := range []*v.CommitAtomicRequest{proto.CloneOf(old.committed), proto.CloneOf(old.pair), c.request(writes{"pending", 1})} {
		for _, d := range req.GetDecisions() {
			d.SetSource(c.PositionInfo().GetSource())
			d.SetEpoch(c.Epoch())
		}
		if len(req.GetDecisions()) == 1 {
			_, err := c.CommitDecision(ctx, req.GetDecisions()[0])
			wantRestored(t, "CommitDecision with epoch", err)
		}
		_, err := c.CommitAtomic(ctx, req)
		wantRestored(t, "CommitAtomic with epoch", err)
	}
	for name, call := range map[string]func() error{
		"CommitAtomic": func() error { _, err := c.CommitAtomic(ctx, c.request(writes{"stale", 1})); return err },
		"CommitDecision": func() error {
			_, err := c.CommitDecision(ctx, c.request(writes{"stale", 1}).GetDecisions()[0])
			return err
		},
		"a pair": func() error {
			_, err := c.CommitAtomic(ctx, c.request(writes{"stale", 1}, writes{"stale2", 1}))
			return err
		},
		"a command sent again":      func() error { _, err := c.CommitAtomic(ctx, old.committed); return err },
		"a decision sent again":     func() error { _, err := c.CommitDecision(ctx, old.committed.GetDecisions()[0]); return err },
		"a pair sent again":         func() error { _, err := c.CommitAtomic(ctx, old.pair); return err },
		"a rejection sent again":    func() error { _, err := c.CommitAtomic(ctx, old.refused); return err },
		"a decision without events": func() error { _, err := c.CommitAtomic(ctx, c.request(writes{"stale", 0})); return err },
		"DeleteStream": func() error {
			_, err := c.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: "a", IgnoredSubscribers: []string{"list", "idle"}}.Build())
			return err
		},
		"StartSubscriber": func() error {
			_, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "late"}.Build())
			return err
		},
		"PauseSubscriber": func() error {
			_, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: "list"}.Build())
			return err
		},
		"SetHandlerVersion": func() error {
			_, err := c.SetHandlerVersion(ctx, v.SetHandlerVersionRequest_builder{Subscriber: "list", HandlerVersion: 7}.Build())
			return err
		},
		"PullDelivery":                    func() error { _, err := pullGrant(ctx, c, "list"); return err },
		"PullDelivery of an unknown name": func() error { _, err := pullGrant(ctx, c, "unknown"); return err },
		"ApplyState":                      func() error { return cellstate.Apply(ctx, c, 0, cellstate.Put("stale", 1, cellstate.Any)) },
		"SweepUnique":                     func() error { _, err := c.SweepUnique(ctx, &v.SweepUniqueRequest{}); return err },
		"Ack": func() error {
			_, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "list", GrantId: old.grant}.Build())
			return err
		},
		"ExtendEmission": func() error {
			_, err := c.ExtendEmission(ctx, v.ExtendEmissionRequest_builder{SourceEpoch: c.Epoch(), Declared: declare(orders())}.Build())
			return err
		},
		"BeginEmissionChange": func() error {
			_, err := c.BeginEmissionChange(ctx, v.BeginEmissionChangeRequest_builder{SourceEpoch: c.Epoch(), OperationId: "stale", Declared: declare(orders())}.Build())
			return err
		},
		"RebuildClaims": func() error {
			_, err := c.RebuildClaims(ctx, v.RebuildClaimsRequest_builder{Stage: stage, Done: true}.Build())
			return err
		},
		"ActivateEmission": func() error {
			_, err := c.ActivateEmission(ctx, v.ActivateEmissionRequest_builder{Stage: stage}.Build())
			return err
		},
		"AbortEmission": func() error {
			_, err := c.AbortEmission(ctx, v.AbortEmissionRequest_builder{Stage: stage}.Build())
			return err
		},
	} {
		wantRestored(t, name, call())
	}
	for _, name := range []string{"list", "unknown"} {
		_, err := c.SkipFailure(ctx, v.SkipFailureRequest_builder{Subscriber: name, Position: old.end}.Build())
		wantRestored(t, "SkipFailure of "+name, err)
	}
	checkStaleGrant(t, c, "list", old.grant, old.end)
	checkQueries(t, c, old, wantRestored)
}

// checkQueries passes the result of every kind of query to check.
func checkQueries(t *testing.T, c *writer, old staleCalls, check func(t *testing.T, what string, err error)) {
	t.Helper()
	ctx := t.Context()
	source := c.PositionInfo().GetSource()
	shard, err := c.ShardOf(old.end)
	if err != nil {
		t.Fatal(err)
	}
	for name, call := range map[string]func() error{
		"Identity":                           func() error { _, err := c.Identity(ctx, &v.IdentityRequest{}); return err },
		"ReadEmission":                       func() error { _, err := c.ReadEmission(ctx, &v.ReadEmissionRequest{}); return err },
		"ReadAudit":                          func() error { _, err := c.ReadAudit(ctx, &v.ReadAuditRequest{}); return err },
		"ReadOperations":                     func() error { _, err := c.ReadOperations(ctx, &v.ReadOperationsRequest{}); return err },
		"SubscriberProgress":                 func() error { _, err := c.SubscriberProgress(ctx, []string{"list"}); return err },
		"SubscriberProgress of nobody":       func() error { _, err := c.SubscriberProgress(ctx, nil); return err },
		"SubscriberProgress of unknown ones": func() error { _, err := c.SubscriberProgress(ctx, []string{"unknown"}); return err },
		"CaptureReplay":                      func() error { _, err := c.CaptureReplay(ctx, &v.CaptureReplayRequest{}); return err },
		"CaptureReplay from an event": func() error {
			_, err := c.CaptureReplay(ctx, v.CaptureReplayRequest_builder{ResumePositions: []string{old.end}}.Build())
			return err
		},
		"ReadLatest from an event": func() error {
			_, err := c.ReadLatest(ctx, v.ReadLatestRequest_builder{ResumePositions: []string{old.end}}.Build())
			return err
		},
		"ReadActivity": func() error {
			_, err := c.ReadActivity(ctx, v.ReadActivityRequest_builder{BucketNanos: int64(time.Hour), Limit: 1}.Build())
			return err
		},
		"ReadActivity without a limit": func() error {
			_, err := c.ReadActivity(ctx, v.ReadActivityRequest_builder{BucketNanos: int64(time.Hour)}.Build())
			return err
		},
	} {
		check(t, name, call())
	}
	for what, r := range map[string]*v.ReadHistoryRequest{
		"the whole stream":      v.ReadHistoryRequest_builder{StreamId: "a"}.Build(),
		"no new event":          v.ReadHistoryRequest_builder{StreamId: "a", AfterVersion: 3}.Build(),
		"more than its version": v.ReadHistoryRequest_builder{StreamId: "a", AfterVersion: 4}.Build(),
		"a fixed version":       v.ReadHistoryRequest_builder{StreamId: "a", AfterVersion: 1, ThroughVersion: 2}.Build(),
		"an unknown stream":     v.ReadHistoryRequest_builder{StreamId: "unknown"}.Build(),
		"a snapshot":            v.ReadHistoryRequest_builder{StreamId: "a", SnapshotStateVersion: "s"}.Build(),
	} {
		r.SetStreamType("cart")
		_, err := c.ReadHistory(ctx, r)
		check(t, "ReadHistory of "+what, err)
	}
	for what, r := range map[string]*v.ReadStreamPageRequest{
		"a stream":          v.ReadStreamPageRequest_builder{StreamId: "a"}.Build(),
		"the newest events": v.ReadStreamPageRequest_builder{StreamId: "a", Reverse: true, Limit: 1}.Build(),
		"no new event":      v.ReadStreamPageRequest_builder{StreamId: "a", AfterVersion: 3}.Build(),
		"an empty range":    v.ReadStreamPageRequest_builder{StreamId: "a", AfterVersion: 2, BeforeVersion: 2}.Build(),
		"an unknown stream": v.ReadStreamPageRequest_builder{StreamId: "unknown"}.Build(),
	} {
		r.SetStreamType("cart")
		_, err := c.ReadStreamPage(ctx, r)
		check(t, "ReadStreamPage of "+what, err)
	}
	for what, commit := range map[string]*v.CommitAtomicRequest{"a command": old.committed, "a rejection": old.refused, "a pair": old.pair,
		"an unknown command": c.request(writes{"unknown", 1}), "an unknown pair": c.request(writes{"unknown", 1}, writes{"unknown2", 1})} {
		d := commit.GetDecisions()[0]
		r := v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: d.GetStreamId(), Command: d.GetCommand(), CommandId: d.GetCommandId(), Payload: d.GetPayload()}.Build()
		_, err := c.LookupDecision(ctx, r)
		check(t, "LookupDecision of "+what, err)
		r.SetHistoryAfterVersion(0)
		_, err = c.LookupDecision(ctx, r)
		check(t, "LookupDecision with the history of "+what, err)
		both := v.LookupAtomicRequest_builder{First: r}.Build()
		if ds := commit.GetDecisions(); len(ds) == 2 {
			both.SetSecondStreamType(ds[1].GetStreamType())
			both.SetSecondStreamId(ds[1].GetStreamId())
		}
		_, err = c.LookupAtomic(ctx, both)
		check(t, "LookupAtomic of "+what, err)
		r.SetSource(source)
		r.SetEpoch(c.Epoch())
		_, err = c.LookupAtomic(ctx, both)
		check(t, "LookupAtomic with epoch of "+what, err)
		_, err = c.LookupDecision(ctx, r)
		check(t, "LookupDecision with epoch of "+what, err)
	}
	for _, value := range []string{"b", "unknown"} {
		_, err := c.LookupUnique(ctx, v.LookupUniqueRequest_builder{Namespace: "name", Value: value}.Build())
		check(t, "LookupUnique of "+value, err)
	}
	_, err = c.ReadEvent(ctx, v.ReadEventRequest_builder{Position: old.end}.Build())
	check(t, "ReadEvent", err)
	for _, typ := range []string{"cart", "unknown"} {
		_, err := c.ListStreams(ctx, v.Inspection_ListStreamsRequest_builder{StreamType: typ, Limit: 1}.Build())
		check(t, "ListStreams of "+typ, err)
	}
	replay := v.ReadReplayRequest_builder{StreamType: "cart", Source: source, Shard: int32(shard), EndPosition: old.end, Limit: 2}.Build()
	for what, r := range map[string]*v.ReadLatestRequest{
		"events":      v.ReadLatestRequest_builder{Limit: 1}.Build(),
		"only cuts":   {},
		"a type":      v.ReadLatestRequest_builder{Limit: 1, StreamType: "unknown"}.Build(),
		"a page":      v.ReadLatestRequest_builder{Page: replay}.Build(),
		"a last page": v.ReadLatestRequest_builder{Page: v.ReadReplayRequest_builder{Source: source, Shard: int32(shard), AfterPosition: old.end, EndPosition: old.end}.Build()}.Build(),
	} {
		_, err := c.ReadLatest(ctx, r)
		check(t, "ReadLatest of "+what, err)
		if r.HasPage() {
			_, err = c.ReadReplay(ctx, r.GetPage())
			check(t, "ReadReplay of "+what, err)
		}
	}
	for what, r := range map[string]*v.GetStateRequest{
		"a subscriber":   v.GetStateRequest_builder{Subscriber: "list"}.Build(),
		"an unknown key": v.GetStateRequest_builder{Keys: []string{"unknown"}}.Build(),
		"nothing":        {},
	} {
		_, err := c.GetState(ctx, r)
		check(t, "GetState of "+what, err)
	}
	for what, r := range map[string]*v.ScanStateRequest{
		"everything":     v.ScanStateRequest_builder{Limit: 1}.Build(),
		"an empty range": v.ScanStateRequest_builder{Prefix: "a", After: "b", Limit: 1}.Build(),
		"nothing":        {},
	} {
		_, err := c.ScanState(ctx, r)
		check(t, "ScanState of "+what, err)
	}
	for _, name := range []string{"list", "unknown"} {
		for _, token := range []string{old.token, old.eventless} {
			_, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: name, Token: token}.Build())
			check(t, "Passed of "+name, err)
		}
		_, err := c.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: name, Position: old.end}.Build())
		check(t, "PassedEvent of "+name, err)
		_, err = c.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: name}.Build())
		check(t, "ReadFailure of "+name, err)
		_, err = c.ListParked(ctx, v.ListParkedRequest_builder{Subscriber: name}.Build())
		check(t, "ListParked of "+name, err)
	}
}

// checkStaleGrant uses a grant in a process that opened the storage before the
// restore. The epoch refuses it, whether the grant is still valid or not.
func checkStaleGrant(t *testing.T, c *writer, name, id, through string) {
	t.Helper()
	_, err := c.RenewGrant(t.Context(), v.RenewGrantRequest_builder{Subscriber: name, GrantId: id}.Build())
	wantRestored(t, "RenewGrant", err)
	_, err = c.RecordEffect(t.Context(), effectRequest(name, id, through, c.Epoch()))
	wantRestored(t, "RecordEffect", err)
	report := v.RecordFixedSendsRequest_builder{Subscriber: name, SourceEpoch: c.Epoch(), Position: through, ProcessingId: "send", GrantId: &id}.Build()
	_, err = c.RecordFixedSends(t.Context(), report)
	wantRestored(t, "RecordFixedSends", err)
	report.SetOperator(v.RecordFixedSendsRequest_Operator_builder{ContractId: "any"}.Build())
	_, err = c.RecordFixedSends(t.Context(), report)
	wantRestored(t, "RecordFixedSends of an operator", err)
	_, err = c.ReadDelivered(t.Context(), v.ReadDeliveredRequest_builder{Subscriber: name}.Build())
	wantRestored(t, "ReadDelivered", err)
	_, err = c.ReleaseGrant(t.Context(), v.ReleaseGrantRequest_builder{Subscriber: name, GrantId: id}.Build())
	wantRestored(t, "ReleaseGrant", err)
	for what, r := range map[string]*v.AckRequest{
		"everything": {},
		"a part":     v.AckRequest_builder{ThroughPosition: through}.Build(),
		"a failure":  v.AckRequest_builder{Blocked: v.ParkedEvent_builder{Position: through, Error: "stale"}.Build()}.Build(),
	} {
		r.SetSubscriber(name)
		r.SetGrantId(id)
		_, err := c.Ack(t.Context(), r)
		wantRestored(t, "Ack of "+what, err)
	}
}

// held checks that nothing reaches the subscriber, and that an operator sees
// why.
func (w *writer) held(name string) {
	w.t.Helper()
	if got := w.drain(name); len(got) != 0 {
		w.t.Fatalf("subscriber %q got %q before anybody resumed it", name, got)
	}
	control, err := w.GetState(w.t.Context(), v.GetStateRequest_builder{Subscriber: name}.Build())
	if err != nil || !control.GetPaused() {
		w.t.Fatalf("the state of subscriber %q: %v, %v; want it paused", name, control, err)
	}
	progress, err := w.SubscriberProgress(w.t.Context(), []string{name})
	if err != nil || !progress[0].Paused {
		w.t.Fatalf("the progress of subscriber %q: %+v, %v; want it paused", name, progress, err)
	}
	_, err = w.PauseSubscriber(w.t.Context(), v.PauseSubscriberRequest_builder{Subscriber: name, Paused: true}.Build())
	wantCode(w.t, "pausing "+name+" again", err, connect.CodeFailedPrecondition)
}

// checkRestoredNames restores a storage that does not know every subscriber.
// One that was first deployed after the backup may already have sent something,
// so it waits for its own resume like those of the backup.
func checkRestoredNames(t *testing.T, s Storage) {
	ctx := t.Context()
	r := restored{s, t}
	w := r.open()
	w.commit(writes{"a", 2})
	// Nothing changes before the first restore: a new subscriber runs.
	w.start("known", v.StartSubscriberRequest_builder{})
	if got := w.drain("known"); len(got) != 2 {
		t.Fatalf("a new subscriber got %q", got)
	}
	if got := w.drain("unregistered"); len(got) != 2 {
		t.Fatalf("a subscriber without a registration got %q", got)
	}
	r.restart()
	w = r.open()
	w.heads, w.next = map[string]uint64{"a": 2}, 100
	w.commit(writes{"a", 1})

	starts := map[string]v.StartSubscriberRequest_builder{
		"known":    {},
		"new":      {},
		"from-now": {FromNow: proto.Bool(true)},
		"release":  {HandlerVersion: 3},
	}
	pull := func(name string) ([]string, error) {
		d, err := w.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name, HandlerVersion: starts[name].HandlerVersion}.Build())
		return positions(d.GetGrant().GetRecords()), err
	}
	for name, b := range starts {
		for range 2 { // Two processes start it, or one restarts.
			w.start(name, b)
			if got, err := pull(name); err != nil || len(got) != 0 {
				t.Fatalf("subscriber %q got %q, %v before anybody resumed it", name, got, err)
			}
		}
		if name != "release" {
			w.held(name)
		}
	}
	view := v.GroupContract_builder{View: true, Handlers: []*v.GroupHandler{v.GroupHandler_builder{StreamType: "cart", EventUnion: "test.v1.Cart", Cases: []string{"added"}}.Build()}}.Build()
	registered, err := w.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "view", Contract: view}.Build())
	if err != nil {
		t.Fatal(err)
	}
	viewGrant := func() *v.PullResponse {
		t.Helper()
		d, err := w.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "view", ContractId: registered.GetContractId()}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return d.GetGrant()
	}
	if g := viewGrant(); g.GetGrantId() != "" {
		t.Fatal("a new View got", g)
	}
	w.held("unregistered")
	w.held("never seen")

	// Each one needs its own resume, which can come before the first start.
	w.commit(writes{"a", 1})
	resumed := map[string]int{"known": 2, "new": 4, "from-now": 1, "planned": 4, "unregistered": 2}
	for name, want := range resumed {
		w.resume(name)
		w.start(name, starts[name])
		if got := w.drain(name); len(got) != want {
			t.Fatalf("subscriber %q got %q after its resume, want %d events", name, got, want)
		}
		w.held("never seen")
	}
	// A later start does not hold them again.
	w.commit(writes{"a", 1})
	for name := range resumed {
		w.start(name, starts[name])
		if got := w.drain(name); len(got) != 1 {
			t.Fatalf("subscriber %q got %q after a restart, want one event", name, got)
		}
	}
	w.resume("release")
	if got, err := pull("release"); err != nil || len(got) == 0 {
		t.Fatalf("a new release got %q, %v after its resume", got, err)
	}
	w.resume("view")
	if g := viewGrant(); len(g.GetRecords()) == 0 {
		t.Fatal("a View got nothing after its resume")
	}

	// Another restore ends every one of these decisions.
	report, _ := r.restart()
	// A Cell can also list a name that a worker only asked for.
	for _, name := range []string{"from-now", "known", "new", "planned", "release", "unregistered", "view"} {
		if !slices.Contains(report.Subscribers, name) {
			t.Fatalf("the report does not have subscriber %q: %q", name, report.Subscribers)
		}
	}
	w = r.open()
	for _, name := range []string{"known", "new", "from-now", "planned", "unregistered", "never seen"} {
		w.held(name)
	}
	if got, err := pull("release"); err != nil || len(got) != 0 {
		t.Fatalf("a release got %q, %v after another restore", got, err)
	}
	if g := viewGrant(); g.GetGrantId() != "" {
		t.Fatal("a View got", g, "after another restore")
	}
}

// checkDamagedMarker restores a storage where nobody can read whether a
// subscriber runs. Isolate must finish, and only a resume lets it go on.
func checkDamagedMarker(t *testing.T, s Storage) {
	ctx := t.Context()
	r := restored{s, t}
	w := r.open()
	w.commit(writes{"a", 2})
	for _, name := range []string{"list", "mail"} {
		w.start(name, v.StartSubscriberRequest_builder{})
		if _, err := w.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: name, Paused: true}.Build()); err != nil {
			t.Fatal(err)
		}
		w.resume(name)
	}
	if err := cellstate.Apply(ctx, w, 0, cellstate.Put(cellstate.GenerationKey("list"), "damaged", cellstate.Any)); err != nil {
		t.Fatal(err)
	}
	state := func(name string) error {
		_, err := w.GetState(ctx, v.GetStateRequest_builder{Subscriber: name}.Build())
		return err
	}
	// Outside a restore nothing hides the damage.
	wantCode(t, "a damaged marker", state("list"), connect.CodeDataLoss)
	r.restart()
	w = r.open()
	w.heads, w.next = map[string]uint64{"a": 2}, 100
	for _, name := range []string{"list", "mail"} {
		w.start(name, v.StartSubscriberRequest_builder{})
		w.held(name)
		w.resume(name)
		if got := w.drain(name); len(got) != 2 {
			t.Fatalf("subscriber %q got %q after its resume, want 2 events", name, got)
		}
	}
}

// checkRestoredCopies starts subscribers from others after a restore. The
// decision to resume one name says nothing about another.
func checkRestoredCopies(t *testing.T, s Storage) {
	r := restored{s, t}
	w := r.open()
	w.commit(writes{"a", 3})
	w.start("relay", v.StartSubscriberRequest_builder{})
	w.ack("relay", 1)
	r.restart()
	w = r.open()
	copied := func(from string) v.StartSubscriberRequest_builder {
		return v.StartSubscriberRequest_builder{FromSubscriber: &from}
	}
	w.start("of a held one", copied("relay"))
	w.held("of a held one")
	w.held("relay")
	w.resume("relay")
	w.start("of a running one", copied("relay"))
	w.start("of a held one", copied("relay"))
	w.held("of a running one")
	w.held("of a held one")
	for _, name := range []string{"relay", "of a held one", "of a running one"} {
		if name != "relay" {
			w.resume(name)
		}
		if got := w.drain(name); len(got) != 2 {
			t.Fatalf("subscriber %q got %q, want the two events after the copied position", name, got)
		}
	}
}

// checkRestoreChain restores the same storage again and again, also one that
// nobody resumed in between.
func checkRestoreChain(t *testing.T, s Storage) {
	r := restored{s, t}
	w := r.open()
	var want []string
	var epochs []string
	for i := range 4 {
		w.next = i * 100
		w.heads = map[string]uint64{"a": uint64(i), "b": 0}
		w.commit(writes{"a", 1})
		if i == 1 {
			w.commit(writes{"b", 1})
		}
		got := positions(w.records("a"))
		if len(got) != i+1 || fmt.Sprint(got[:i]) != fmt.Sprint(want) {
			t.Fatalf("after %d restores: positions %q, want them to start with %q", i, got, want)
		}
		want, epochs = got, append(epochs, w.Epoch())
		for j, at := range got {
			if epochOf(t, at) != epochs[j] {
				t.Fatalf("event %d has epoch %q, want %q", j+1, epochOf(t, at), epochs[j])
			}
		}
		if i == 2 {
			if err := r.recovery().Isolate(t.Context(), recovery.NewEpoch()); err != nil {
				t.Fatal(err)
			}
		}
		r.restart()
		w = r.open()
	}
	if got := w.replayed(); len(got) != 5 {
		t.Fatalf("replay %v", got)
	}
	w.start("late", v.StartSubscriberRequest_builder{})
	w.held("late")
	w.resume("late")
	if got := w.drain("late"); len(got) != 5 {
		t.Fatalf("delivered %q", got)
	}
}

// checkRestoredSchedules keeps the schedules and firings of the backup without
// running them, because each could have run before the restore. An operator
// decides about each of them.
func checkRestoredSchedules(t *testing.T, s Storage) {
	ctx := t.Context()
	r := restored{s, t}
	ledger := recovery.TimerDirectory(t.TempDir())
	w := timerCaller{ops.RecordTimers(r.open().Cell, ledger)}
	if err := w.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	src, former := source(t, w), w.Epoch()
	due := time.Now().Add(-time.Minute)
	schedule := func(c timerCaller, name string) error {
		_, err := c.schedule(ctx, name, "A", 0, due)
		return err
	}
	for _, name := range []string{"firing", "closed"} {
		if err := schedule(w, name); err != nil {
			t.Fatal(err)
		}
	}
	if got := w.fire(t, false); len(got) != 2 {
		t.Fatal(got)
	}
	for _, name := range []string{"early", "canceled"} {
		if err := schedule(w, name); err != nil {
			t.Fatal(err)
		}
	}
	report, _ := r.restartWith(ledger)
	if report.Schedules != 4 {
		t.Fatalf("report %+v", report)
	}
	w = timerCaller{ops.RecordTimers(r.open().Cell, ledger)}
	fired := func() []string {
		t.Helper()
		keys := w.fire(t, true)
		for j := range w.Shards() {
			if n, err := cellstate.Overdue(ctx, w, j, time.Now()); err != nil || n != 0 {
				t.Fatal("overdue", n, err)
			}
		}
		return keys
	}
	if got := fired(); len(got) != 0 {
		t.Fatalf("ran %q from before the restore", got)
	}
	held, err := cellstate.Schedules(ctx, w, store.ScheduleFilter{})
	if err != nil || len(held) != 4 {
		t.Fatal(held, err)
	}
	for _, sc := range held {
		if !sc.Held || sc.Firing != (sc.Timer.ID == "firing" || sc.Timer.ID == "closed") {
			t.Fatalf("%+v", sc)
		}
	}
	wantCode(t, "a new reservation of a held name", schedule(w, "early"), connect.CodeAborted)
	_, err = w.cancel(ctx, "early", former, "A")
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || urdr.ReasonOf(err) == urdr.ReasonOutcomeUnknown {
		t.Fatal("a cancellation of a reservation that is held:", err)
	}
	_, err = w.cancel(ctx, "unknown", former, "A")
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || urdr.ReasonOf(err) != urdr.ReasonOutcomeUnknown {
		t.Fatal(err)
	}
	lookup := func(name, epoch string) *v.TimerBooking {
		t.Helper()
		b, err := cellstate.LookupReservation(ctx, w, src, directTimer(name), v.TimerReservation_builder{Epoch: epoch, ReservationId: "A", Schedule: scheduledRequest("a", due)}.Build())
		if err != nil {
			t.Fatal(name, err)
		}
		return b
	}
	if b := lookup("early", former); b.GetState() != v.TimerBooking_STATE_SCHEDULED || !b.GetHeld() {
		t.Fatal(b)
	}
	decide := func(name string, kind v.TimerDecision_Kind) string {
		t.Helper()
		key, err := cellstate.Decide(ctx, w, cellstate.ReservationOperation(src, former, directTimer(name), "A"), func(store.Scheduled) (*v.TimerDecision, error) {
			return v.TimerDecision_builder{Kind: kind, Actor: "ops", Evidence: "ticket"}.Build(), nil
		})
		if err != nil {
			t.Fatal(name, err)
		}
		return key
	}
	decide("canceled", v.TimerDecision_KIND_CANCEL)
	decide("closed", v.TimerDecision_KIND_LINK)
	_, err = w.rebook(ctx, cellstate.ReservationOperation(src, former, directTimer("firing"), "A"))
	wantCode(t, "rebooking a firing that a worker ran", err, connect.CodeFailedPrecondition)
	decide("firing", v.TimerDecision_KIND_GIVE_UP)
	early := decide("early", v.TimerDecision_KIND_REBOOK)
	for name, state := range map[string]v.TimerBooking_State{"canceled": v.TimerBooking_STATE_CANCELED, "closed": v.TimerBooking_STATE_FIRED, "early": v.TimerBooking_STATE_REBOOKED, "firing": v.TimerBooking_STATE_GIVEN_UP} {
		b := lookup(name, former)
		if b.GetState() != state || (state == v.TimerBooking_STATE_REBOOKED) != (b.GetRebookedEpoch() == w.Epoch()) {
			t.Fatalf("%s: %v", name, b)
		}
	}
	if got := fired(); !slices.Equal(got, []string{early}) {
		t.Fatalf("ran %q, want the one that was rebooked: %q", got, early)
	}
	if b := lookup("early", w.Epoch()); b.GetState() != v.TimerBooking_STATE_FIRED {
		t.Fatal(b)
	}
	requests, _, err := cellstate.Requests(ctx, w, cellstate.RequestFilter{})
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[cellstate.RequestKind]int{}
	for _, r := range requests {
		kinds[r.Kind]++
	}
	if kinds[cellstate.RequestUnschedule] != 1 || kinds[cellstate.RequestGiveUpFiring] != 1 || kinds[cellstate.RequestRebook] != 2 {
		t.Fatal(kinds)
	}
}

// afterScan runs then between the scan of due timers and their claim.
type afterScan struct {
	urdr.Cell
	then func()
}

func (s afterScan) ScanState(ctx context.Context, r *v.ScanStateRequest) (*v.ScanStateResponse, error) {
	out, err := s.Cell.ScanState(ctx, r)
	if len(out.GetEntries()) > 0 {
		s.then()
	}
	return out, err
}

// checkStalePolls restores under a process that polls for work. A poll can find
// nothing without asking the storage, so for a while it may say so instead of
// failing. It must not do any work.
func checkStalePolls(t *testing.T, s Storage) {
	ctx := t.Context()
	r := restored{s, t}
	stale, w := r.open(), r.open()
	poll := v.SweepUniqueRequest_builder{Poll: true}.Build()
	if out, err := stale.SweepUnique(ctx, poll); err != nil || out.GetProgress() {
		t.Fatal(out, err)
	}
	for _, op := range []*v.UniqueChange{v.UniqueChange_builder{Namespace: "name", Claim: []string{"x"}}.Build(), v.UniqueChange_builder{Namespace: "name", ReleaseAll: true}.Build()} {
		req := w.request(writes{"a", 1})
		req.SetUniques([]*v.UniqueChange{op})
		if _, err := w.CommitAtomic(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := (timerCaller{w}).schedule(ctx, "due", "A", 0, time.Now().Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}

	isolated, fired := false, 0
	var refused error
	fire := func(c cellstate.Storage, j int) error {
		return cellstate.FireDue(ctx, c, j, timerWorker("old", func(store.Scheduled) bool { fired++; return true }), new(cellstate.DueSweep), func(int) {})
	}
	for j := range stale.Shards() {
		refused = errors.Join(refused, fire(afterScan{stale.Cell, func() { isolated = true; r.restart() }}, j))
	}
	if !isolated || fired != 0 {
		t.Fatalf("isolated %v and fired %d timers", isolated, fired)
	}
	wantRestored(t, "the claim of a timer found before the restore", refused)
	for range 3 {
		for j := range stale.Shards() {
			if err := fire(stale, j); err != nil {
				wantRestored(t, "a poll for timers", err)
			}
		}
		out, err := stale.SweepUnique(ctx, poll)
		if err != nil {
			wantRestored(t, "a poll for released claims", err)
		}
		if out.GetProgress() || fired != 0 {
			t.Fatalf("an old process swept (%v) or fired %d timers", out.GetProgress(), fired)
		}
	}
	if out, err := r.open().SweepUnique(ctx, poll); err != nil || !out.GetProgress() {
		t.Fatal("the released claim is gone before the new process swept it:", out, err)
	}
}

// checkRestoredDeletions restores a log with deleted events in it.
func checkRestoredDeletions(t *testing.T, s Storage) {
	ctx := t.Context()
	r := restored{s, t}
	w := r.open()
	a, b, _ := w.streams()
	w.commit(writes{a, 1})
	w.commit(writes{b, 2})
	w.commit(writes{a, 1})
	gone := w.records(b)[1].GetPosition()
	if _, err := w.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: b}.Build()); err != nil {
		t.Fatal(err)
	}
	if report, _ := r.restart(); report.Events != 4 || len(report.Problems) != 0 {
		t.Fatalf("report %+v", report)
	}
	w = r.open()
	w.heads, w.next = map[string]uint64{a: 2}, 100
	w.commit(writes{a, 1})
	got := positions(w.records(a))
	if len(got) != 3 || epochOf(t, got[1]) == epochOf(t, got[2]) {
		t.Fatalf("positions %q", got)
	}
	_, err := w.ReadEvent(ctx, v.ReadEventRequest_builder{Position: gone}.Build())
	wantCode(t, "a deleted event", err, connect.CodeNotFound)
	_, err = w.CommitAtomic(ctx, w.request(writes{b, 1}))
	wantCode(t, "writing to a deleted stream", err, connect.CodeFailedPrecondition)
	if replay := w.replayed(); len(replay) != 3 || replay[gone] {
		t.Fatalf("replay %v", replay)
	}
}

// step records what a handler did for the event at a position.
func (w *writer) step(shard int, position, value string) error {
	return cellstate.Apply(w.t.Context(), w, shard, cellstate.Put(stepKey(position), value, cellstate.Any))
}

func stepKey(position string) string { return cellstate.StepPrefix("mail", position) + "sent" }

// steps returns the values of the steps on a shard by their keys.
func (w *writer) steps(shard int) map[string]string {
	w.t.Helper()
	entries, err := cellstate.Scan(w.t.Context(), w, shard, "step/", "", 100)
	if err != nil {
		w.t.Fatal(err)
	}
	out := map[string]string{}
	for _, e := range entries {
		var value string
		if err := cellstate.Decode(e, &value); err != nil {
			w.t.Fatal(err)
		}
		out[e.GetKey()] = value
	}
	return out
}

// checkRestoredSteps deletes a stream with events from before and after a
// restore. Only the steps of its own events go with it.
func checkRestoredSteps(t *testing.T, s Storage) {
	ctx := t.Context()
	first := restored{s, t}.open()
	a, b, _ := first.streams()
	shard := store.Shard(store.StreamRef{Type: "cart", ID: a}, first.Shards())
	record := func(w *writer, position, value string) {
		t.Helper()
		if err := w.step(shard, position, value); err != nil {
			t.Fatal(value, err)
		}
	}
	first.commit(writes{a, 1})
	first.commit(writes{b, 1})
	liveOld, goneOld := first.records(a)[0].GetPosition(), first.records(b)[0].GetPosition()
	record(first, liveOld, "live")
	record(first, goneOld, "gone")
	restore := s.Backup(t)
	// The restore removes these events. A later one can take their place.
	first = restored{s, t}.open()
	first.heads, first.next = map[string]uint64{a: 1}, 100
	first.commit(writes{a, 3})
	removed := positions(first.records(a))[1:]
	record(first, removed[0], "removed")

	r := restored{restore(), t}
	stale := r.open()
	r.restart()
	w := r.open()
	w.heads, w.next = map[string]uint64{b: 1}, 200
	w.commit(writes{b, 1})
	goneNew := w.records(b)[1].GetPosition()
	want := map[string]string{stepKey(liveOld): "live", stepKey(goneOld): "gone"}
	expect := func(when string) {
		t.Helper()
		if got := w.steps(shard); !maps.Equal(got, want) {
			t.Fatalf("steps %s: %q, want %q", when, got, want)
		}
	}
	expect("after the restore")

	wantRestored(t, "a step of an old process", stale.step(shard, liveOld, "stale"))
	_, err := stale.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: b}.Build())
	wantRestored(t, "a deletion of an old process", err)
	expect("after an old process")

	record(w, goneNew, "gone")
	want[stepKey(goneNew)] = "gone"
	// None of these belongs to an event of the log, so they are state like any
	// other. The first one has the place of an event in another epoch.
	at, err := store.ParsePosition(goneNew)
	if err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*store.Position){
		"another epoch":  func(p *store.Position) { p.Epoch = first.Epoch() },
		"another source": func(p *store.Position) { p.Source = "elsewhere" },
		"a short key":    func(p *store.Position) { p.Key = "\xff" },
		"a long key":     func(p *store.Position) { p.Key = strings.Repeat("\xff", 100) },
	} {
		p := at
		change(&p)
		record(w, p.String(), name)
		want[stepKey(p.String())] = name
	}
	for _, position := range []string{"notes", removed[0]} {
		record(w, position, position)
		want[stepKey(position)] = position
	}
	expect("before the deletion")
	// This one could be of an event, but the log has none there. The same place
	// on another shard has nothing to do with this one.
	at, err = store.ParsePosition(removed[2])
	if err != nil {
		t.Fatal(err)
	}
	at.Epoch = w.Epoch()
	record(w, at.String(), "nowhere")
	at.Shard = (shard + 1) % w.Shards()
	record(w, at.String(), "another shard")
	want[stepKey(at.String())] = "another shard"
	expect("without an event")

	if _, err := w.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: b}.Build()); err != nil {
		t.Fatal(err)
	}
	delete(want, stepKey(goneOld))
	delete(want, stepKey(goneNew))
	expect("after the deletion")
	for _, position := range []string{goneOld, goneNew, liveOld} {
		record(w, position, "later")
	}
	want[stepKey(liveOld)] = "later"
	expect("of a worker that goes on")
}

// checkInterruptedDeletions isolates the storage while it deletes streams and a
// worker records their steps. A process of the new epoch finishes what the
// restore refused.
func checkInterruptedDeletions(t *testing.T, s Storage) {
	ctx := t.Context()
	r := restored{s, t}
	w := r.open()
	const streams = 12
	var ids, at []string
	for i := range streams {
		id := strconv.Itoa(i)
		// More than one page of the cleanup.
		w.commit(writes{id, 40})
		ids, at = append(ids, id), append(at, w.records(id)[0].GetPosition())
	}
	shard := func(i int) int { return store.Shard(store.StreamRef{Type: "cart", ID: ids[i]}, w.Shards()) }
	remove := func(w *writer, i int) error {
		_, err := w.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: ids[i]}.Build())
		return err
	}
	errs := make([]error, streams)
	var pending sync.WaitGroup
	halfway := make(chan struct{})
	pending.Go(func() {
		for i := range ids {
			if i == streams/2 {
				close(halfway)
			}
			errs[i] = remove(w, i)
		}
	})
	pending.Go(func() {
		for i := range ids {
			if err := w.step(shard(i), at[i], "sent"); err != nil && !cellatomic.IsRestored(err) {
				t.Error("step:", err)
			}
		}
	})
	<-halfway
	report, _ := r.restart()
	pending.Wait()
	if len(report.Problems) != 0 || report.Events != 40*streams {
		t.Fatalf("report %+v", report)
	}
	next := r.open()
	for i, err := range errs {
		if err != nil {
			wantRestored(t, "an interrupted deletion", err)
		}
		if err := remove(next, i); err != nil {
			t.Fatal(err)
		}
		if left := next.steps(shard(i))[stepKey(at[i])]; left != "" {
			t.Errorf("a step of the deleted stream %s is left after %v", ids[i], err)
		}
		_, err := next.ReadEvent(ctx, v.ReadEventRequest_builder{Position: at[i]}.Build())
		wantCode(t, "a deleted event", err, connect.CodeNotFound)
		wantRestored(t, "a late step", w.step(shard(i), at[i], "late"))
	}
	if err := next.Check(ctx); err != nil {
		t.Error(err)
	}
}

// checkIsolateConcurrent isolates the storage while commands commit. Each of
// them is in the history that the report counts, or was refused.
func checkIsolateConcurrent(t *testing.T, s Storage) {
	ctx := t.Context()
	r := restored{s, t}
	const writers = 4
	started, committed := make(chan struct{}, writers*8), make([]uint64, writers)
	var wg sync.WaitGroup
	t.Cleanup(wg.Wait)
	var resumed atomic.Bool
	for i := range writers {
		c := r.open()
		wg.Go(func() {
			for {
				id, late := strconv.Itoa(i), resumed.Load()
				n := committed[i]
				_, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: id, Command: "add", CommandId: strconv.FormatUint(n, 10), ExpectedVersion: n,
					Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()}}.Build())
				switch {
				case ctx.Err() != nil:
					return
				case err == nil && late:
					t.Error("committed after the restore")
					return
				case err == nil:
					committed[i]++
					if n < 8 {
						started <- struct{}{}
					}
				case cellatomic.IsRestored(err):
					return
				case connect.CodeOf(err) != connect.CodeUnavailable && connect.CodeOf(err) != connect.CodeAborted:
					t.Error(err)
					return
				}
			}
		})
	}
	for range writers {
		<-started
	}
	report, _ := r.restart()
	resumed.Store(true)
	wg.Wait()
	w := r.open()
	var total uint64
	for i, n := range committed {
		total += n
		if got := w.records(strconv.Itoa(i)); n <= 256 && uint64(len(got)) != n {
			t.Errorf("stream %d has %d events, but %d were committed", i, len(got), n)
		}
	}
	if report.Events != total {
		t.Errorf("the report has %d events, but %d were committed", report.Events, total)
	}
}

// CheckTokenExpiry lets the query period of a command end. open returns a Cell
// whose tokens live for lifetime, which must cover the calls right after it.
func CheckTokenExpiry(t *testing.T, c urdr.Cell, lifetime time.Duration) {
	w := newWriter(t, c)
	ctx := t.Context()
	request := w.request(writes{"a", 1})
	first, err := w.CommitAtomic(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	none := w.commit(writes{"a", 0})
	wantPassed(t, c, "list", first.GetToken(), waiting)
	w.start("list", v.StartSubscriberRequest_builder{})
	w.drain("list")
	wantPassed(t, c, "list", first.GetToken(), passed)
	position := w.records("a")[0].GetPosition()

	deadline := time.Now().Add(lifetime + 10*time.Second)
	for _, token := range []string{first.GetToken(), none} {
		for {
			_, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: "list", Token: token}.Build())
			if cellatomic.IsTokenExpired(err) && connect.CodeOf(err) == connect.CodeFailedPrecondition {
				break
			}
			if err != nil || time.Now().After(deadline) {
				t.Fatal("after the query period:", err)
			}
		}
	}
	// The outcome outlives the token, and neither a replay nor a new query
	// extends the period.
	again, err := w.CommitAtomic(ctx, request)
	if err != nil || !again.GetReplayed() || again.GetToken() != first.GetToken() {
		t.Fatal("sent again:", again, err)
	}
	if _, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: "list", Token: again.GetToken()}.Build()); !cellatomic.IsTokenExpired(err) {
		t.Fatal("the token of a replay:", err)
	}
	// An event ID has no query period.
	if got, err := c.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: "list", Position: position}.Build()); err != nil || !got.GetPassed() {
		t.Fatal("the event of the command:", got, err)
	}
}
