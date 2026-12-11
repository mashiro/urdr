package storetest

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// stopOn records that projection stopped on key.
func (e *env) stopOn(name string, key store.EventKey, cause string) store.Failure {
	e.Helper()
	got, _, err := e.s.ReportFailure(e.ctx, "", store.Failure{Name: name, Key: key, Error: cause, Stopped: true})
	if err != nil {
		e.Fatalf("ReportFailure: %v", err)
	}
	if got.Name == "" {
		e.Fatalf("ReportFailure(%s, %v) recorded nothing", name, key)
	}
	return got
}

// pauseWhileReacting pauses a reactor, through s, while it has a batch of
// events on one shard: once with a write callback, once with nil write.
func (e *env) pauseWhileReacting(s store.Store) {
	e.Helper()
	recs, sh := e.sameShard("pausable", 5)
	keys := eventKeys(recs)
	for _, reactor := range []string{"writes", "records"} {
		calls := 0
		read, done, paused, err := s.ReactShard(e.ctx, reactor, sh, 10, func(ctx context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			if calls++; calls > 1 {
				return len(rs), nil, nil
			}
			if err := s.Pause(ctx, reactor, "ops"); err != nil {
				return 0, nil, err
			}
			if reactor == "records" {
				return 2, nil, nil
			}
			return 2, func(ctx context.Context, tx store.Writer) error {
				return see(ctx, tx, reactor, rs[0].Key(), rs[1].Key())
			}, nil
		})
		if err != nil || read != 5 || done != 2 || !paused || calls != 1 {
			e.Fatalf("%s: ReactShard paused mid-batch = read %d, done %d, paused %v, %v, calls %d; want 5, 2, true, nil, 1", reactor, read, done, paused, err, calls)
		}
		if !e.reached(reactor, keys[1]) || e.reached(reactor, keys[2]) {
			e.Errorf("%s is not at the second event", reactor)
		}
		if read, done, paused, err := s.ReactShard(e.ctx, reactor, sh, 10, func(context.Context, []store.Record, []store.Step) (int, func(context.Context, store.Writer) error, error) {
			e.Errorf("%s: react was called for a paused reactor", reactor)
			return 0, nil, nil
		}); err != nil || read != 0 || done != 0 || !paused {
			e.Errorf("%s: next ReactShard = read %d, done %d, paused %v, %v; want 0, 0, true", reactor, read, done, paused, err)
		}
	}
	if got := e.seen("writes"); !slices.Equal(got, keys[:2]) {
		e.Errorf("the reactions wrote %v, want %v", got, keys[:2])
	}
}

var followersTests = map[string]func(*env){
	"FollowerPositionsReflectCommittedBounds": func(e *env) {
		rs, sh := e.sameShard("positions", 2)
		p, err := e.s.FollowerPositions(e.ctx, "positions", []int16{sh, sh, -1})
		if err != nil || len(p) != 1 || p[0].Head != 2 || p[0].Seq != 0 {
			e.Fatalf("initial progress %v, %v", p, err)
		}
		if _, err := e.s.AdvanceShard(e.ctx, "positions", sh, 1, false, versionless(none)); err != nil {
			e.Fatal(err)
		}
		p, err = e.s.FollowerPositions(e.ctx, "positions", []int16{sh})
		if err != nil || len(p) != 1 || p[0].Seq != rs[0].Seq || p[0].Paused {
			e.Fatalf("committed progress %v, %v", p, err)
		}
		if err := e.s.Pause(e.ctx, "positions", "operator"); err != nil {
			e.Fatal(err)
		}
		p, err = e.s.FollowerPositions(e.ctx, "positions", []int16{sh})
		if err != nil || len(p) != 1 || !p[0].Paused || p[0].Seq != rs[0].Seq {
			e.Fatalf("progress of a paused follower %v, %v; want it paused where it was", p, err)
		}
		if got, err := e.s.FollowerPositions(e.ctx, "positions", nil); err != nil || len(got) != 0 {
			e.Fatalf("empty progress %v %v", got, err)
		}
	},

	"WorkerMembershipIsScopedAndCanWithdrawGroups": func(e *env) {
		a := store.Worker{ID: "a"}
		b := store.Worker{ID: "b", Disabled: []int{1}}
		first, err := e.s.HeartbeatWorker(e.ctx, "view", a, time.Minute)
		if err != nil || len(first) != 1 {
			e.Fatalf("first member: %v %v", first, err)
		}
		both, err := e.h.Open().HeartbeatWorker(e.ctx, "view", b, time.Minute)
		if err != nil || len(both) != 2 || both[1].ID != "b" || !slices.Equal(both[1].Disabled, []int{1}) {
			e.Fatalf("members: %v %v", both, err)
		}
		scoped, err := e.s.HeartbeatWorker(e.ctx, "other", a, time.Minute)
		if err != nil || len(scoped) != 1 {
			e.Fatalf("scope: %v %v", scoped, err)
		}
		left, err := e.s.HeartbeatWorker(e.ctx, "view", a, 0)
		if err != nil || len(left) != 1 || left[0].ID != "b" {
			e.Fatalf("leave: %v %v", left, err)
		}
	},

	"PassShardMovesAReactorFromWhereItIs": func(e *env) {
		// One stream, so one shard.
		w := store.Write{Stream: ref("picky"), Expected: 0}
		for i := range 6 {
			w.Events = append(w.Events, store.NewEvent{Case: "withdrawn", Data: []byte{byte(i + 1)}})
		}
		recs, err := e.s.Append(e.ctx, store.Append{Writes: []store.Write{w}}, nil)
		if err != nil || len(recs) != 6 {
			e.Fatalf("Append = %v, %v", recs, err)
		}
		sh, keys := recs[0].Shard, eventKeys(recs)
		pass := func(from, to uint64) bool {
			e.Helper()
			ok, err := e.s.PassShard(e.ctx, "picky", sh, from, to)
			if err != nil {
				e.Fatalf("PassShard: %v", err)
			}
			return ok
		}
		round := func(limit int) {
			e.Helper()
			react := func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
				return len(rs), nil, nil
			}
			if read, done, _, err := e.s.ReactShard(e.ctx, "picky", sh, limit, react); err != nil || read != limit || done != limit {
				e.Fatalf("ReactShard = read %d, done %d, %v; want %d", read, done, err, limit)
			}
		}
		// A reactor with no position on the shard is at none.
		if pass(0, keys[1].Seq) || e.reached("picky", keys[0]) {
			e.Fatal("a reactor with no position on the shard was passed on")
		}
		round(2)
		// Not from a position it is not at, before it or after it.
		if pass(keys[0].Seq, keys[3].Seq) || pass(keys[2].Seq, keys[3].Seq) || e.reached("picky", keys[2]) {
			e.Fatal("the reactor was passed on from a position it is not at")
		}
		// A failure recorded for an event it passes goes with it.
		if _, _, err := e.s.ReportFailure(e.ctx, "picky", store.Failure{Name: "picky", Key: keys[2], Error: "boom"}); err != nil {
			e.Fatal(err)
		}
		if !pass(keys[1].Seq, keys[3].Seq) || !e.reached("picky", keys[3]) || e.reached("picky", keys[4]) {
			e.Fatal("the reactor was not passed on from its position to the one given")
		}
		if fs, err := e.s.Failures(e.ctx); err != nil || len(fs) != 0 {
			e.Fatalf("Failures after the pass = %v, %v; want none", fs, err)
		}
		// A round goes on from there.
		round(1)
		if !e.reached("picky", keys[4]) || e.reached("picky", keys[5]) {
			e.Fatal("the round after a pass did not begin at the position passed to")
		}
		// Not while the reactor is paused.
		if err := e.s.Pause(e.ctx, "picky", "ops"); err != nil {
			e.Fatal(err)
		}
		if pass(keys[4].Seq, keys[5].Seq) || e.reached("picky", keys[5]) {
			e.Fatal("a paused reactor was passed on")
		}
		if err := e.s.Unpause(e.ctx, "picky", "ops"); err != nil {
			e.Fatal(err)
		}
		if !pass(keys[4].Seq, keys[5].Seq) || !e.reached("picky", keys[5]) {
			e.Fatal("the reactor was not passed on once it was resumed")
		}
	},

	"ARoundRecordsNothingOnceItsReactorWasPassedOn": func(e *env) {
		// PassShard moves the position outside a round's transaction: a round
		// that read the position before loses to it, as to another round.
		w := store.Write{Stream: ref("raced"), Expected: 0}
		for i := range 4 {
			w.Events = append(w.Events, store.NewEvent{Case: "withdrawn", Data: []byte{byte(i + 1)}})
		}
		recs, err := e.s.Append(e.ctx, store.Append{Writes: []store.Write{w}}, nil)
		if err != nil || len(recs) != 4 {
			e.Fatalf("Append = %v, %v", recs, err)
		}
		sh, keys := recs[0].Shard, eventKeys(recs)
		first := func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			return len(rs), nil, nil
		}
		if _, done, _, err := e.s.ReactShard(e.ctx, "raced", sh, 1, first); err != nil || done != 1 {
			e.Fatalf("the first round = done %d, %v", done, err)
		}
		wrote := false
		raced := func(ctx context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			if ok, err := e.s.PassShard(ctx, "raced", sh, keys[0].Seq, keys[2].Seq); err != nil || !ok {
				e.Fatalf("PassShard during a round = %t, %v", ok, err)
			}
			return len(rs), func(ctx context.Context, w store.Writer) error {
				wrote = true
				return e.s.Skip(ctx, w, "raced", rs[0].Key(), "ops")
			}, nil
		}
		read, done, _, err := e.s.ReactShard(e.ctx, "raced", sh, 1, raced)
		if err != nil || read != 1 || done != 0 || !wrote {
			e.Fatalf("the round whose reactor was passed on = read %d, done %d, %v (wrote %t); want one event read and none done", read, done, err, wrote)
		}
		if !e.reached("raced", keys[2]) || e.reached("raced", keys[3]) {
			e.Fatal("the position is not where PassShard moved it")
		}
		if skipped, err := e.s.Skipped(e.ctx, "raced"); err != nil || len(skipped) != 0 {
			e.Fatalf("Skipped = %v, %v; want nothing of the round that lost", skipped, err)
		}
	},

	"ReactRecordsReactsToTheEventsItIsGivenFromThePositionGiven": func(e *env) {
		w := store.Write{Stream: ref("given"), Expected: 0}
		for i := range 5 {
			w.Events = append(w.Events, store.NewEvent{Case: "deposited", Data: []byte{byte(i + 1)}})
		}
		recs, err := e.s.Append(e.ctx, store.Append{Writes: []store.Write{w}}, nil)
		if err != nil || len(recs) != 5 {
			e.Fatalf("Append = %v, %v", recs, err)
		}
		sh, keys := recs[0].Shard, eventKeys(recs)
		var got []store.EventKey
		var stepsGiven int
		all := func(_ context.Context, rs []store.Record, steps []store.Step) (int, func(context.Context, store.Writer) error, error) {
			got = append(got, eventKeys(rs)...)
			stepsGiven += len(steps)
			return len(rs), nil, nil
		}
		// A step recorded for an event is not read: the caller gives events
		// no reaction was begun for.
		if _, err := e.s.RecordStep(e.ctx, store.Step{Reactor: "given", Key: keys[0], Name: "mail", Type: "t", Data: []byte("x")}); err != nil {
			e.Fatal(err)
		}
		if done, paused, err := e.s.ReactRecords(e.ctx, "given", sh, 0, recs[:2], all); err != nil || done != 2 || paused || stepsGiven != 0 {
			e.Fatalf("ReactRecords from the beginning = done %d, paused %t, %v, with %d steps; want two done and no step", done, paused, err, stepsGiven)
		}
		if !slices.Equal(got, keys[:2]) || !e.reached("given", keys[1]) || e.reached("given", keys[2]) {
			e.Fatalf("reacted to %v, want the two events given and the position after them", got)
		}
		// From a position the reactor is not at, the reaction runs and
		// nothing is recorded, as in a round whose position another moved.
		got = nil
		wrote := false
		lost := func(ctx context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			return len(rs), func(ctx context.Context, w store.Writer) error {
				wrote = true
				return e.s.Skip(ctx, w, "given", rs[0].Key(), "ops")
			}, nil
		}
		if done, _, err := e.s.ReactRecords(e.ctx, "given", sh, keys[0].Seq, recs[1:3], lost); err != nil || done != 0 || !wrote {
			e.Fatalf("ReactRecords from a position the reactor is not at = done %d, %v (wrote %t); want none done", done, err, wrote)
		}
		if e.reached("given", keys[2]) {
			e.Fatal("the position moved from one the reactor was not at")
		}
		if skipped, err := e.s.Skipped(e.ctx, "given"); err != nil || len(skipped) != 0 {
			e.Fatalf("Skipped = %v, %v; want nothing of the reaction that recorded nothing", skipped, err)
		}
		// Events the reaction is not done with stay.
		some := func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			return 1, nil, errors.New("boom")
		}
		if done, _, err := e.s.ReactRecords(e.ctx, "given", sh, keys[1].Seq, recs[2:4], some); err == nil || done != 1 {
			e.Fatalf("ReactRecords with a reaction that fails on the second event = done %d, %v; want one done and the error", done, err)
		}
		if !e.reached("given", keys[2]) || e.reached("given", keys[3]) {
			e.Fatal("the position is not after the one event done")
		}
		// A pause before the progress is told with it; ReactShard reads
		// nothing after.
		if err := e.s.Pause(e.ctx, "given", "ops"); err != nil {
			e.Fatal(err)
		}
		if done, paused, err := e.s.ReactRecords(e.ctx, "given", sh, keys[2].Seq, recs[3:4], all); err != nil || !paused || done != 1 {
			e.Fatalf("ReactRecords of a paused reactor = done %d, paused %t, %v; want the pause told", done, paused, err)
		}
		if read, _, paused, err := e.s.ReactShard(e.ctx, "given", sh, 10, all); err != nil || !paused || read != 0 {
			e.Fatalf("ReactShard of the paused reactor = read %d, paused %t, %v", read, paused, err)
		}
	},

	"MultiShardBatchesTellWhetherEventsAreLeft": func(e *env) {
		a, b := e.findDifferentShardStreams()
		ra, rb := e.append(a.ID, 0, 3), e.append(b.ID, 0, 3)
		shards := []int16{ra[0].Shard, rb[0].Shard}
		advance := func(name string, shards []int16, limit int) (int, bool) {
			n, more, err := e.s.AdvanceShards(e.ctx, name, shards, limit, false, versionless(seeRecords(name)))
			if err != nil {
				e.Fatal(err)
			}
			return n, more
		}
		// A batch that leaves events tells of them; the rounds end with one
		// that tells of none, and by then every event was applied.
		applied, rounds := 0, 0
		for more := true; more; rounds++ {
			var n int
			n, more = advance("some", shards, 4)
			if applied += n; rounds == 0 && !more {
				e.Fatalf("a batch of %d of six events told of none left", n)
			}
			if rounds > 6 {
				e.Fatal("the batches never told of no events left")
			}
		}
		if applied != 6 {
			e.Fatalf("applied %d events when a batch told of none left, want all six", applied)
		}
		if n, more := advance("some", shards, 4); n != 0 || more {
			e.Fatalf("a batch after the last = %d, %v; want no events and none left", n, more)
		}
		if n, more := advance("all", shards, 100); n != 6 || more {
			e.Fatalf("a batch with room for every event = %d, %v; want six and none left", n, more)
		}
		// One shard goes the same way.
		if n, more := advance("one", shards[:1], 2); n != 2 || !more {
			e.Fatalf("a batch of two of a shard's three events = %d, %v; want two and more left", n, more)
		}
		if n, more := advance("one", shards[:1], 2); n != 1 || more {
			e.Fatalf("a batch of a shard's last event = %d, %v; want one and none left", n, more)
		}
	},

	"MultiShardBatchesAreAtomicAndBounded": func(e *env) {
		a, b := e.findDifferentShardStreams()
		ra, rb := e.append(a.ID, 0, 3), e.append(b.ID, 0, 3)
		shards := []int16{ra[0].Shard, rb[0].Shard}
		boom := errors.New("rollback all shards")
		n, _, err := e.s.AdvanceShards(e.ctx, "batch", shards, 4, false, func(ctx context.Context, tx store.Tx, rs []store.Record, _ *store.ProjectionVersion) error {
			if len(rs) > 4 {
				e.Errorf("unbounded batch: %d", len(rs))
			}
			if err := seeRecords("batch")(ctx, tx, rs); err != nil {
				return err
			}
			return boom
		})
		if n != 0 || !errors.Is(err, boom) {
			e.Fatalf("failed batch = %d, %v", n, err)
		}
		if len(e.seen("batch")) != 0 || e.reached("batch", ra[0].Key()) || e.reached("batch", rb[0].Key()) {
			e.Fatal("partial batch committed")
		}
		var wg sync.WaitGroup
		for range 2 {
			wg.Go(func() {
				s := e.h.Open()
				for {
					n, _, err := s.AdvanceShards(e.ctx, "batch", shards, 4, false, versionless(seeRecords("batch")))
					if err != nil {
						e.Error(err)
						return
					}
					if n == 0 {
						return
					}
					if n > 4 {
						e.Errorf("unbounded batch: %d", n)
					}
				}
			})
		}
		wg.Wait()
		got := e.seen("batch")
		if len(got) != 6 {
			e.Fatalf("applied %v, want six events exactly once", got)
		}
		seen := map[store.EventKey]bool{}
		for _, k := range got {
			if seen[k] {
				e.Errorf("duplicate %v", k)
			}
			seen[k] = true
		}
		if !e.reached("batch", ra[2].Key(), rb[2].Key()) {
			e.Fatal("checkpoints did not commit")
		}
	},

	// BehindShards reports lagging shards, AdvanceShard moves the cursor in
	// its transaction, Progress and Reached reflect progress across shards.
	"BehindShardsAndAdvanceShard": func(e *env) {
		if behind, err := e.s.BehindShards(e.ctx, "ledger", nil); err != nil || len(behind) != 0 {
			e.Fatalf("BehindShards on empty log = %v, %v", behind, err)
		}
		if n, err := e.s.AdvanceShard(e.ctx, "ledger", 0, 10, false, versionless(seeRecords("ledger"))); err != nil || n != 0 {
			e.Fatalf("AdvanceShard on empty shard = %d, %v", n, err)
		}
		if !e.reached("ledger") {
			e.Error("Reached with empty keys should be true")
		}

		recs, sh := e.sameShard("acc", 5)
		keys := eventKeys(recs)
		if behind, err := e.s.BehindShards(e.ctx, "ledger", nil); err != nil || !slices.Equal(behind, []int16{sh}) {
			e.Fatalf("BehindShards = %v, %v; want [%d]", behind, err, sh)
		}
		// Subset filter excludes other shards.
		if e.s.Shards() > 1 {
			otherShard := (sh + 1) % int16(e.s.Shards())
			if behind, err := e.s.BehindShards(e.ctx, "ledger", []int16{otherShard}); err != nil || len(behind) != 0 {
				e.Errorf("BehindShards(other shard) = %v, %v; want empty", behind, err)
			}
			if behind, err := e.s.BehindShards(e.ctx, "ledger", []int16{otherShard, sh}); err != nil || !slices.Equal(behind, []int16{sh}) {
				e.Errorf("BehindShards(subset) = %v, %v; want [%d]", behind, err, sh)
			}
		}

		if p, err := e.s.Progress(e.ctx, "ledger"); err != nil || p.TotalEvents != 0 || p.Behind != 5 || p.Oldest.IsZero() {
			e.Errorf("Progress before advancing = %+v, %v; want TotalEvents=0, Behind=5, Oldest non-zero", p, err)
		}
		if n, err := e.s.AdvanceShard(e.ctx, "ledger", sh, 2, false, versionless(seeRecords("ledger"))); err != nil || n != 2 {
			e.Fatalf("AdvanceShard(2) = %d, %v", n, err)
		}
		if got := e.seen("ledger"); !slices.Equal(got, keys[:2]) {
			e.Fatalf("applied %v, want %v", got, keys[:2])
		}
		if p, err := e.s.Progress(e.ctx, "ledger"); err != nil || p.TotalEvents != 2 || p.Behind != 3 {
			e.Errorf("Progress = %+v, %v; want TotalEvents=2, Behind=3", p, err)
		}
		if !e.reached("ledger", keys[1]) || e.reached("ledger", keys[2]) {
			e.Error("Reached does not say ledger passed the second event and not the third")
		}
		if _, err := e.s.Reached(e.ctx, "ledger", []store.EventKey{{Shard: sh, Seq: keys[4].Seq + 1000}}); !errors.Is(err, store.ErrUnknownPosition) {
			e.Errorf("Reached an unknown key = %v, want ErrUnknownPosition", err)
		}

		// Failing apply rolls back writes and does not advance the cursor.
		unlucky := errors.New("unlucky")
		n, err := e.s.AdvanceShard(e.ctx, "ledger", sh, 2, false, func(ctx context.Context, tx store.Tx, rs []store.Record, _ *store.ProjectionVersion) error {
			if err := see(ctx, tx, "ledger", eventKeys(rs)...); err != nil {
				return err
			}
			return unlucky
		})
		if !errors.Is(err, unlucky) || n != 0 {
			e.Fatalf("AdvanceShard = %d, %v; want 0 and unlucky", n, err)
		}
		if got := e.seen("ledger"); !slices.Equal(got, keys[:2]) || e.reached("ledger", keys[2]) {
			e.Fatalf("after handler failed, applied = %v and reached[2] = %v", got, e.reached("ledger", keys[2]))
		}

		// Another process finishes the shard; another projection starts at 0.
		other := e.h.Open()
		if n, err := other.AdvanceShard(e.ctx, "ledger", sh, 100, false, versionless(seeRecords("ledger"))); err != nil || n != 3 {
			e.Fatalf("AdvanceShard in another process = %d, %v; want 3", n, err)
		}
		if got := e.seen("ledger"); !slices.Equal(got, keys) {
			e.Errorf("applied %v, want %v", got, keys)
		}
		if behind, err := e.s.BehindShards(e.ctx, "ledger", nil); err != nil || len(behind) != 0 {
			e.Errorf("BehindShards after catching up = %v, %v; want empty", behind, err)
		}
		if n, err := e.s.AdvanceShard(e.ctx, "ledger", sh, 100, false, versionless(seeRecords("ledger"))); err != nil || n != 0 {
			e.Errorf("AdvanceShard with nothing left = %d, %v", n, err)
		}
		if n, err := e.s.AdvanceShard(e.ctx, "other", sh, 100, false, versionless(seeRecords("other"))); err != nil || n != 5 {
			e.Errorf("AdvanceShard of another projection = %d, %v; want 5", n, err)
		}
		if p, err := e.s.Progress(e.ctx, "ledger"); err != nil || p.TotalEvents != 5 || p.Behind != 0 || !p.Oldest.IsZero() {
			e.Errorf("Progress at end = %+v, %v; want TotalEvents=5, Behind=0, Oldest=0", p, err)
		}

		// Multi-shard Reached requires every shard key to be passed.
		a, b := e.findDifferentShardStreams()
		if a != b && store.Shard(a, e.s.Shards()) != store.Shard(b, e.s.Shards()) {
			ra, err := e.s.Append(e.ctx, store.Append{Writes: []store.Write{
				{Stream: a, Events: []store.NewEvent{{Case: "x", Data: []byte{1}}}},
				{Stream: b, Events: []store.NewEvent{{Case: "y", Data: []byte{2}}}},
			}}, nil)
			if err != nil || len(ra) != 2 {
				e.Fatalf("Append 2 shards: %v", err)
			}
			if n, err := e.s.AdvanceShard(e.ctx, "multi", ra[0].Shard, 100, false, versionless(none)); err != nil || n == 0 {
				e.Fatalf("AdvanceShard(multi, shard %d) = %d, %v", ra[0].Shard, n, err)
			}
			if e.reached("multi", ra[0].Key(), ra[1].Key()) {
				e.Error("Reached returned true when only one of two shards advanced")
			}
			if n, err := e.s.AdvanceShard(e.ctx, "multi", ra[1].Shard, 100, false, versionless(none)); err != nil || n == 0 {
				e.Fatalf("AdvanceShard(multi, shard %d) = %d, %v", ra[1].Shard, n, err)
			}
			if !e.reached("multi", ra[0].Key(), ra[1].Key()) {
				e.Error("Reached returned false after both shards advanced")
			}
		}
	},

	// Concurrent AdvanceShard calls across multiple processes on the same shard
	// commit each event exactly once in strictly ascending seq order.
	"ConcurrentAdvanceShardAppliesEachEventOnce": func(e *env) {
		const total = 24
		recs, sh := e.sameShard("contended", total)
		want := eventKeys(recs)
		var wg sync.WaitGroup
		for i := range 4 {
			s := e.h.Open()
			wg.Go(func() {
				for {
					n, err := s.AdvanceShard(e.ctx, "ledger", sh, 1+i, false, versionless(seeRecords("ledger")))
					if err != nil {
						e.Errorf("AdvanceShard: %v", err)
						return
					}
					if n == 0 {
						return
					}
				}
			})
		}
		wg.Wait()
		if got := e.seen("ledger"); !slices.Equal(got, want) {
			e.Errorf("applied %v, want %v", got, want)
		}
	},

	// ReactShard passes the reactor its next events on a shard outside a write
	// tx, commits what react reports done together with write, and loops until
	// the batch is done.
	"ReactShardRecordsWhatTheReactionIsDoneWith": func(e *env) {
		recs, sh := e.sameShard("acc", 5)
		keys := eventKeys(recs)
		var calls [][]store.EventKey
		read, done, paused, err := e.s.ReactShard(e.ctx, "mailer", sh, 4, func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			calls = append(calls, eventKeys(rs))
			switch len(calls) {
			case 1:
				return 1, func(ctx context.Context, tx store.Writer) error { return see(ctx, tx, "mailer", rs[0].Key()) }, nil
			case 2:
				return 2, nil, nil
			}
			return 1, func(ctx context.Context, tx store.Writer) error { return see(ctx, tx, "mailer", rs[0].Key()) }, nil
		})
		if err != nil || read != 4 || done != 4 || paused {
			e.Fatalf("ReactShard = read %d, done %d, paused %v, %v; want 4, 4, false", read, done, paused, err)
		}
		wantCalls := [][]store.EventKey{keys[:4], keys[1:4], keys[3:4]}
		if len(calls) != 3 || !slices.Equal(calls[0], wantCalls[0]) || !slices.Equal(calls[1], wantCalls[1]) || !slices.Equal(calls[2], wantCalls[2]) {
			e.Errorf("react was passed %v, want %v", calls, wantCalls)
		}
		if got := e.seen("mailer"); !slices.Equal(got, []store.EventKey{keys[0], keys[3]}) {
			e.Errorf("the reactions wrote %v, want keys[0] and keys[3]", got)
		}
		if !e.reached("mailer", keys[3]) || e.reached("mailer", keys[4]) {
			e.Error("reactor is not at the fourth event")
		}
		if p, err := e.s.Progress(e.ctx, "mailer"); err != nil || p.TotalEvents != 4 || p.Behind != 1 {
			e.Errorf("Progress = %+v, %v; want TotalEvents=4, Behind=1", p, err)
		}
		if read, done, _, err := e.s.ReactShard(e.ctx, "mailer", sh, 10, func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			return len(rs), nil, nil
		}); err != nil || read != 1 || done != 1 {
			e.Errorf("ReactShard of remainder = read %d, done %d, %v; want 1, 1", read, done, err)
		}
		if read, done, _, err := e.s.ReactShard(e.ctx, "mailer", sh, 10, func(context.Context, []store.Record, []store.Step) (int, func(context.Context, store.Writer) error, error) {
			e.Error("react was called with nothing to read")
			return 0, nil, nil
		}); err != nil || read != 0 || done != 0 {
			e.Errorf("ReactShard with nothing left = read %d, done %d, %v", read, done, err)
		}
	},

	// A failing reaction commits what it was done with before the error, and a
	// failing write rolls back its events.
	"AFailingReactionKeepsWhatWasDone": func(e *env) {
		recs, sh := e.sameShard("acc", 3)
		keys := eventKeys(recs)
		unlucky := errors.New("unlucky")
		read, done, _, err := e.s.ReactShard(e.ctx, "mailer", sh, 10, func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			return 2, func(ctx context.Context, tx store.Writer) error {
				return see(ctx, tx, "mailer", rs[0].Key(), rs[1].Key())
			}, unlucky
		})
		if !errors.Is(err, unlucky) || read != 3 || done != 2 {
			e.Fatalf("ReactShard = read %d, done %d, %v; want 3, 2, unlucky", read, done, err)
		}
		if got := e.seen("mailer"); !slices.Equal(got, keys[:2]) || !e.reached("mailer", keys[1]) || e.reached("mailer", keys[2]) {
			e.Errorf("wrote %v, want %v and cursor at keys[1]", got, keys[:2])
		}
		// Failing on first event records nothing.
		read, done, _, err = e.s.ReactShard(e.ctx, "mailer", sh, 10, func(context.Context, []store.Record, []store.Step) (int, func(context.Context, store.Writer) error, error) {
			return 0, nil, unlucky
		})
		if !errors.Is(err, unlucky) || read != 1 || done != 0 || e.reached("mailer", keys[2]) {
			e.Errorf("ReactShard = read %d, done %d, %v; want 1, 0, unlucky", read, done, err)
		}
		// Failing write rolls back its writes and cursor.
		read, done, _, err = e.s.ReactShard(e.ctx, "mailer", sh, 10, func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			return 1, func(ctx context.Context, tx store.Writer) error {
				if err := see(ctx, tx, "mailer", rs[0].Key()); err != nil {
					return err
				}
				return unlucky
			}, nil
		})
		if !errors.Is(err, unlucky) || read != 1 || done != 0 {
			e.Errorf("ReactShard whose write fails = read %d, done %d, %v; want 1, 0, unlucky", read, done, err)
		}
		if got := e.seen("mailer"); !slices.Equal(got, keys[:2]) || e.reached("mailer", keys[2]) {
			e.Errorf("after write failed, wrote %v and reached[2]=%v", got, e.reached("mailer", keys[2]))
		}
	},

	// Completed reactions are committed even when the caller's context ends
	// mid-reaction (shutdown grace via store.RecordTimeout).
	"ReactShardRecordsAfterItsContextEnded": func(e *env) {
		recs, sh := e.sameShard("acc", 1)
		keys := eventKeys(recs)
		ctx, cancel := context.WithCancel(e.ctx)
		defer cancel()
		_, done, _, err := e.s.ReactShard(ctx, "mailer", sh, 10, func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			cancel()
			return 1, func(ctx context.Context, tx store.Writer) error { return see(ctx, tx, "mailer", rs[0].Key()) }, nil
		})
		if err != nil || done != 1 {
			e.Fatalf("ReactShard after ctx cancel = done %d, %v; want 1, nil", done, err)
		}
		if got := e.seen("mailer"); !slices.Equal(got, keys) || !e.reached("mailer", keys[0]) {
			e.Errorf("wrote %v, reached=%v; want %v, true", got, e.reached("mailer", keys[0]), keys)
		}
	},

	// A slow reaction does not hold up appends, log readers, projections, or
	// other reactors.
	"ASlowReactionHoldsUpNothingElse": func(e *env) {
		recs, sh := e.sameShard("acc", 1)
		reacting, release := make(chan struct{}), make(chan struct{})
		slow := make(chan error, 1)
		go func() {
			_, _, _, err := e.s.ReactShard(e.ctx, "slow", sh, 10, func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
				close(reacting)
				<-release
				return len(rs), nil, nil
			})
			slow <- err
		}()
		finish := sync.OnceFunc(func() { close(release) })
		defer finish()
		select {
		case <-reacting:
		case err := <-slow:
			e.Fatalf("ReactShard returned %v before reacting", err)
		case <-time.After(wait):
			e.Fatal("ReactShard did not start reacting")
		}
		other := e.h.Open()
		ctx, cancel := context.WithTimeout(e.ctx, wait)
		defer cancel()
		if _, err := other.Append(ctx, events("acc", 1, 1), nil); err != nil {
			e.Errorf("Append while reaction runs: %v", err)
		}
		if _, done, _, err := other.ReactShard(ctx, "quick", sh, 10, func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			return len(rs), nil, nil
		}); err != nil || done != 2 {
			e.Errorf("ReactShard of another reactor = done %d, %v; want 2", done, err)
		}
		if n, err := other.AdvanceShard(ctx, "ledger", sh, 10, false, versionless(none)); err != nil || n != 2 {
			e.Errorf("AdvanceShard while reaction runs = %d, %v; want 2", n, err)
		}
		finish()
		if err := <-slow; err != nil {
			e.Fatalf("ReactShard: %v", err)
		}
		_ = recs
	},

	// AcquireLease gives a named lease to one holder at a time across multiple
	// Open() stores until released, closes Lost() on release, and stale
	// releases do not steal a newly acquired lease.
	"AcquireLeaseIsExclusiveUntilReleased": func(e *env) {
		a, b := e.s, e.h.Open()
		held, ok, err := a.AcquireLease(e.ctx, "group-0")
		if err != nil || !ok {
			e.Fatalf("AcquireLease: ok=%v, err=%v", ok, err)
		}
		select {
		case <-held.Lost():
			e.Fatal("newly acquired lease is already lost")
		default:
		}
		for label, s := range map[string]store.Store{"other process": b, "same process": a} {
			if _, ok, err := s.AcquireLease(e.ctx, "group-0"); err != nil || ok {
				e.Fatalf("AcquireLease(%s) while held = %v, %v; want false, nil", label, ok, err)
			}
		}
		// Another lease name is independent.
		other, ok, err := b.AcquireLease(e.ctx, "group-1")
		if err != nil || !ok {
			e.Fatalf("AcquireLease(group-1): %v, %v", ok, err)
		}
		defer func() { _ = other.Release(context.Background()) }()

		if err := held.Release(e.ctx); err != nil {
			e.Fatalf("Release: %v", err)
		}
		select {
		case <-held.Lost():
		case <-time.After(wait):
			e.Fatal("released lease did not close Lost()")
		}

		taken, ok, err := b.AcquireLease(e.ctx, "group-0")
		if err != nil || !ok {
			e.Fatalf("AcquireLease after release: %v, %v", ok, err)
		}
		defer func() { _ = taken.Release(context.Background()) }()

		// Stale release on held must not release taken.
		if err := held.Release(e.ctx); err != nil {
			e.Fatalf("stale Release: %v", err)
		}
		if _, ok, err := a.AcquireLease(e.ctx, "group-0"); err != nil || ok {
			e.Fatalf("AcquireLease after stale Release = %v, %v; want false", ok, err)
		}

		// Concurrent AcquireLease across processes: exactly 1 winner.
		const callers = 12
		var acquired atomic.Int64
		leases := make(chan coord.Lease, callers)
		var wg sync.WaitGroup
		for i := range callers {
			s := a
			if i%2 == 1 {
				s = b
			}
			wg.Go(func() {
				l, ok, err := s.AcquireLease(e.ctx, "contended-lease")
				if err != nil {
					e.Errorf("AcquireLease: %v", err)
					return
				}
				if ok {
					acquired.Add(1)
					leases <- l
				}
			})
		}
		wg.Wait()
		close(leases)
		for l := range leases {
			_ = l.Release(context.Background())
		}
		if n := acquired.Load(); n != 1 {
			e.Errorf("%d of %d concurrent AcquireLease calls succeeded, want 1", n, callers)
		}
	},

	// Skipped events are kept until retried, rolled back if the tx fails, and
	// forgotten if the event's stream was deleted.
	"ASkippedEventIsKeptUntilRetried": func(e *env) {
		recs, sh := e.sameShard("acc", 3)
		n, err := e.s.AdvanceShard(e.ctx, "ledger", sh, 10, false, func(ctx context.Context, tx store.Tx, rs []store.Record, _ *store.ProjectionVersion) error {
			if err := e.s.Skip(ctx, tx, "ledger", rs[2].Key(), "later"); err != nil {
				return err
			}
			return e.s.Skip(ctx, tx, "ledger", rs[1].Key(), "broken")
		})
		if err != nil || n != 3 {
			e.Fatalf("AdvanceShard = %d, %v", n, err)
		}
		skipped, err := e.s.Skipped(e.ctx, "ledger")
		if err != nil || len(skipped) != 2 || skipped[0].RecordedAt.IsZero() {
			e.Fatalf("Skipped = %+v, %v; want 2", skipped, err)
		}
		// Check both skipped entries are present with their errors.
		byKey := map[store.EventKey]string{}
		for _, sk := range skipped {
			byKey[sk.Key] = sk.Error
		}
		if byKey[recs[1].Key()] != "broken" || byKey[recs[2].Key()] != "later" {
			e.Fatalf("Skipped = %+v, want recs[1]=broken and recs[2]=later", skipped)
		}
		if got, err := e.s.Skipped(e.ctx, "other"); err != nil || len(got) != 0 {
			e.Errorf("Skipped(other) = %+v, %v", got, err)
		}

		// A Skip in a rolled-back transaction is not kept.
		unlucky := errors.New("unlucky")
		more := e.append("acc", 3, 1)[0]
		_, err = e.s.AdvanceShard(e.ctx, "ledger", sh, 10, false, func(ctx context.Context, tx store.Tx, rs []store.Record, _ *store.ProjectionVersion) error {
			if err := e.s.Skip(ctx, tx, "ledger", rs[0].Key(), "unlucky"); err != nil {
				return err
			}
			return unlucky
		})
		if !errors.Is(err, unlucky) {
			e.Fatalf("AdvanceShard = %v, want unlucky", err)
		}
		if got, _ := e.s.Skipped(e.ctx, "ledger"); len(got) != 2 {
			e.Errorf("Skipped after rollback = %+v, want 2", got)
		}

		// Retry of non-skipped event returns ErrNotSkipped without calling apply.
		called := false
		apply := func(ctx context.Context, tx store.Tx, r store.Record) error {
			called = true
			return see(ctx, tx, "retried", r.Key())
		}
		for _, k := range []store.EventKey{recs[0].Key(), more.Key()} {
			if err := e.s.Retry(e.ctx, "ledger", k, apply); !errors.Is(err, store.ErrNotSkipped) || called {
				e.Errorf("Retry(%v) = %v (called=%v), want ErrNotSkipped", k, err, called)
			}
		}

		// Failing Retry leaves event skipped and rolls back writes.
		err = e.s.Retry(e.ctx, "ledger", recs[1].Key(), func(ctx context.Context, tx store.Tx, r store.Record) error {
			if err := see(ctx, tx, "retried", r.Key()); err != nil {
				return err
			}
			return unlucky
		})
		if !errors.Is(err, unlucky) {
			e.Fatalf("Retry = %v, want unlucky", err)
		}
		if got, _ := e.s.Skipped(e.ctx, "ledger"); len(got) != 2 || len(e.seen("retried")) != 0 {
			e.Errorf("after failed Retry: skipped=%+v, retried=%v", got, e.seen("retried"))
		}

		// Succeeding Retry forgets the skipped entry and passes the record.
		var retried store.Record
		if err := e.s.Retry(e.ctx, "ledger", recs[1].Key(), func(ctx context.Context, tx store.Tx, r store.Record) error {
			retried = r
			return see(ctx, tx, "retried", r.Key())
		}); err != nil {
			e.Fatalf("Retry: %v", err)
		}
		if retried.Key() != recs[1].Key() || retried.Stream != recs[1].Stream || string(retried.Data) != string(recs[1].Data) {
			e.Errorf("Retry passed %+v, want %+v", retried, recs[1])
		}
		if got := e.seen("retried"); !slices.Equal(got, []store.EventKey{recs[1].Key()}) {
			e.Errorf("Retry wrote %v", got)
		}
		if err := e.s.Retry(e.ctx, "ledger", recs[1].Key(), apply); !errors.Is(err, store.ErrNotSkipped) {
			e.Errorf("Retry again = %v, want ErrNotSkipped", err)
		}
		if got, _ := e.s.Skipped(e.ctx, "ledger"); len(got) != 1 || got[0].Key != recs[2].Key() {
			e.Errorf("Skipped = %+v, want only recs[2]", got)
		}

		// Deleted stream's skipped event is forgotten without calling apply.
		if err := e.s.Delete(e.ctx, recs[2].Stream, nil); err != nil {
			e.Fatal(err)
		}
		called = false
		if err := e.s.Retry(e.ctx, "ledger", recs[2].Key(), apply); err != nil || called {
			e.Errorf("Retry of deleted stream event = %v (called=%v), want nil, false", err, called)
		}
		if got, _ := e.s.Skipped(e.ctx, "ledger"); len(got) != 0 {
			e.Errorf("Skipped = %+v, want empty", got)
		}
	},

	// RetryReaction reacts to a skipped event outside a write tx and forgets it
	// atomically with write.
	"RetryReactionReactsAgain": func(e *env) {
		log := e.log(2)
		skip := func(r store.Record) {
			e.Helper()
			e.inTx(func(ctx context.Context, tx store.Tx) error { return e.s.Skip(ctx, tx, "mailer", r.Key(), "down") })
		}
		skip(log[0])
		skip(log[1])
		unlucky := errors.New("unlucky")
		if err := e.s.RetryReaction(e.ctx, "mailer", log[0].Key(), func(context.Context, store.Record) (func(context.Context, store.Writer) error, error) {
			return nil, unlucky
		}); !errors.Is(err, unlucky) {
			e.Fatalf("RetryReaction = %v, want unlucky", err)
		}
		if got, _ := e.s.Skipped(e.ctx, "mailer"); len(got) != 2 {
			e.Fatalf("Skipped after failure = %+v, want 2", got)
		}
		var got store.Record
		if err := e.s.RetryReaction(e.ctx, "mailer", log[0].Key(), func(_ context.Context, r store.Record) (func(context.Context, store.Writer) error, error) {
			got = r
			return func(ctx context.Context, tx store.Writer) error { return see(ctx, tx, "mailer", r.Key()) }, nil
		}); err != nil {
			e.Fatalf("RetryReaction: %v", err)
		}
		if got.Key() != log[0].Key() || got.Stream != log[0].Stream {
			e.Errorf("RetryReaction passed %+v, want %+v", got, log[0])
		}
		if seen := e.seen("mailer"); !slices.Equal(seen, []store.EventKey{log[0].Key()}) {
			e.Errorf("retried reaction wrote %v", seen)
		}
		// With nil write.
		if err := e.s.RetryReaction(e.ctx, "mailer", log[1].Key(), func(context.Context, store.Record) (func(context.Context, store.Writer) error, error) {
			return nil, nil
		}); err != nil {
			e.Fatalf("RetryReaction(nil write): %v", err)
		}
		if got, _ := e.s.Skipped(e.ctx, "mailer"); len(got) != 0 {
			e.Errorf("Skipped = %+v, want empty", got)
		}
		if err := e.s.RetryReaction(e.ctx, "mailer", log[0].Key(), func(context.Context, store.Record) (func(context.Context, store.Writer) error, error) {
			e.Error("react was called for non-skipped event")
			return nil, nil
		}); !errors.Is(err, store.ErrNotSkipped) {
			e.Errorf("RetryReaction(not skipped) = %v, want ErrNotSkipped", err)
		}
		// Deleted stream's event is forgotten without calling react.
		skip(log[1])
		if err := e.s.Delete(e.ctx, log[1].Stream, nil); err != nil {
			e.Fatal(err)
		}
		if err := e.s.RetryReaction(e.ctx, "mailer", log[1].Key(), func(context.Context, store.Record) (func(context.Context, store.Writer) error, error) {
			e.Error("react was called for deleted stream event")
			return nil, nil
		}); err != nil {
			e.Errorf("RetryReaction(deleted) = %v", err)
		}
		if got, _ := e.s.Skipped(e.ctx, "mailer"); len(got) != 0 {
			e.Errorf("Skipped = %+v, want empty", got)
		}
	},

	// Of multiple processes retrying a skipped event concurrently, exactly one
	// applies it and the rest get ErrNotSkipped.
	"ConcurrentRetriesApplyOnce": func(e *env) {
		log := e.log(1)
		e.inTx(func(ctx context.Context, tx store.Tx) error {
			return e.s.Skip(ctx, tx, "ledger", log[0].Key(), "down")
		})
		const retries = 6
		var wg sync.WaitGroup
		errs := make([]error, retries)
		for i := range retries {
			s := e.h.Open()
			wg.Go(func() {
				errs[i] = s.Retry(e.ctx, "ledger", log[0].Key(), func(ctx context.Context, tx store.Tx, r store.Record) error {
					return see(ctx, tx, "retried", r.Key())
				})
			})
		}
		wg.Wait()
		applied := 0
		for _, err := range errs {
			switch {
			case err == nil:
				applied++
			case !errors.Is(err, store.ErrNotSkipped):
				e.Errorf("losing Retry = %v, want ErrNotSkipped", err)
			}
		}
		if applied != 1 || len(e.seen("retried")) != 1 {
			e.Errorf("%d retries succeeded, %d rows written; want 1 and 1", applied, len(e.seen("retried")))
		}
	},

	// A failure is recorded on the event a projection fails on until the
	// projection passes it.
	"AFailureIsRecordedUntilTheEventIsPassed": func(e *env) {
		recs, sh := e.sameShard("acc", 2)
		first, second := recs[0].Key(), recs[1].Key()
		e.advanceShard("p", sh, 1, none)

		if got, _, err := e.s.ReportFailure(e.ctx, "", store.Failure{Name: "p", Key: first, Error: "late", Stopped: true}); err != nil || got.Name != "" {
			e.Errorf("ReportFailure on passed event = %+v, %v; want empty", got, err)
		}
		retrying, _, err := e.s.ReportFailure(e.ctx, "", store.Failure{Name: "p", Key: second, Error: "a", Stopped: false})
		if err != nil || retrying.Name != "p" || retrying.Key != second || retrying.Stopped || retrying.Since.IsZero() || retrying.UpdatedAt.IsZero() {
			e.Fatalf("ReportFailure = %+v, %v", retrying, err)
		}
		if stopped := e.stopOn("p", second, "b"); !stopped.Stopped || stopped.Error != "b" || !stopped.Since.Equal(retrying.Since) {
			e.Errorf("ReportFailure stopping = %+v; want stopped, Since kept (%v)", stopped, retrying.Since)
		}
		if got, _, err := e.s.ReportFailure(e.ctx, "", store.Failure{Name: "p", Key: second, Error: "c", Stopped: false}); err != nil || got.Name != "" {
			e.Errorf("ReportFailure retrying over stop = %+v, %v; want empty", got, err)
		}
		if failures, err := e.s.Failures(e.ctx); err != nil || len(failures) != 1 || !failures[0].Stopped || failures[0].Error != "b" {
			e.Errorf("Failures = %+v, %v; want stopped failure b", failures, err)
		}

		e.advanceShard("p", sh, 1, none)
		if failures, err := e.s.Failures(e.ctx); err != nil || len(failures) != 0 {
			e.Errorf("Failures after passing event = %+v, %v; want none", failures, err)
		}
		if err := e.s.Resume(e.ctx, "p", "ops"); !errors.Is(err, store.ErrNotStopped) {
			e.Errorf("Resume = %v, want ErrNotStopped", err)
		}
		if rs := e.requests(store.RequestFilter{}); len(rs) != 0 {
			e.Errorf("Requests = %+v; want none", rs)
		}
	},

	// A failure whose event is still ahead on the shard is kept when an earlier
	// event is passed, and cleared when its event is passed.
	"AFailureAheadIsKept": func(e *env) {
		recs, sh := e.sameShard("acc", 3)
		if _, _, err := e.s.ReportFailure(e.ctx, "r", store.Failure{Name: "r", Key: recs[1].Key(), Error: "down"}); err != nil {
			e.Fatal(err)
		}
		e.reactShard(e.s, "r", sh, 1)
		if f, ok := e.failure("r"); !ok || f.Key != recs[1].Key() {
			e.Errorf("failure after passing earlier event = %+v (%v), want kept", f, ok)
		}
		e.reactShard(e.s, "r", sh, 1)
		if f, ok := e.failure("r"); ok {
			e.Errorf("failure after passing its event = %+v, want none", f)
		}
	},

	// Resume clears stopped failures for a projection, records RequestResume,
	// and does not advance the cursor.
	"ResumeForgetsAStop": func(e *env) {
		recs, _ := e.sameShard("acc", 1)
		k := recs[0].Key()
		if _, _, err := e.s.ReportFailure(e.ctx, "", store.Failure{Name: "p", Key: k, Error: "retrying"}); err != nil {
			e.Fatal(err)
		}
		if err := e.s.Resume(e.ctx, "p", "ops"); !errors.Is(err, store.ErrNotStopped) {
			e.Errorf("Resume of retrying projection = %v, want ErrNotStopped", err)
		}
		e.stopOn("p", k, "boom")
		if err := e.s.Resume(e.ctx, "p", "ops"); err != nil {
			e.Fatalf("Resume: %v", err)
		}
		if failures, err := e.s.Failures(e.ctx); err != nil || len(failures) != 0 {
			e.Errorf("Failures after Resume = %+v, %v; want none", failures, err)
		}
		rs := e.requests(store.RequestFilter{})
		if len(rs) != 1 || rs[0].Kind != store.RequestResume || rs[0].Name != "p" || rs[0].Key != k ||
			rs[0].Actor != "ops" || rs[0].State != store.RequestSucceeded || rs[0].FinishedAt.IsZero() {
			e.Errorf("Requests = %+v; want RequestResume by ops at %v", rs, k)
		}
		if err := e.s.Resume(e.ctx, "p", "ops"); !errors.Is(err, store.ErrNotStopped) {
			e.Errorf("Resume again = %v, want ErrNotStopped", err)
		}
		if e.reached("p", k) {
			e.Error("Resume moved the projection past the event")
		}
	},

	// SkipFailed skips the event a projection fails on (with explicit or zero
	// key), records Skipped and RequestSkipFailed, and advances the shard cursor.
	"SkipFailedSkipsTheEventAProjectionFailsOn": func(e *env) {
		recs, _ := e.sameShard("acc", 2)
		first, second := recs[0].Key(), recs[1].Key()

		if err := e.s.SkipFailed(e.ctx, "p", store.EventKey{}, "ops"); !errors.Is(err, store.ErrNotFailing) {
			e.Errorf("SkipFailed without failure = %v, want ErrNotFailing", err)
		}
		stopped := e.stopOn("p", first, "w")
		if again := e.stopOn("p", first, "x"); again.Error != "x" || !again.Since.Equal(stopped.Since) {
			e.Errorf("stopping again = %+v, want error x since %v", again, stopped.Since)
		}
		if err := e.s.SkipFailed(e.ctx, "p", second, "ops"); !errors.Is(err, store.ErrNotFailing) {
			e.Errorf("SkipFailed on wrong key = %v, want ErrNotFailing", err)
		}
		if rs := e.requests(store.RequestFilter{}); len(rs) != 0 {
			e.Errorf("Requests = %+v; want none", rs)
		}
		if err := e.s.SkipFailed(e.ctx, "p", store.EventKey{}, "ops"); err != nil {
			e.Fatal(err)
		}
		rs := e.requests(store.RequestFilter{})
		if len(rs) != 1 || rs[0].Kind != store.RequestSkipFailed || rs[0].Name != "p" || rs[0].Key != first ||
			rs[0].Actor != "ops" || rs[0].State != store.RequestSucceeded || rs[0].FinishedAt.IsZero() {
			e.Errorf("Requests = %+v; want RequestSkipFailed by ops at %v", rs, first)
		}
		skipped, err := e.s.Skipped(e.ctx, "p")
		if err != nil || len(skipped) != 1 || skipped[0].Key != first || skipped[0].Error != "x" {
			e.Errorf("Skipped = %+v, %v; want %v with error x", skipped, err, first)
		}
		if failures, err := e.s.Failures(e.ctx); err != nil || len(failures) != 0 {
			e.Errorf("Failures after skip = %+v, %v; want none", failures, err)
		}
		if !e.reached("p", first) || e.reached("p", second) {
			e.Error("projection is not at the skipped event")
		}
		// Retrying failure can also be skipped with explicit key.
		if _, _, err := e.s.ReportFailure(e.ctx, "", store.Failure{Name: "p", Key: second, Error: "down"}); err != nil {
			e.Fatal(err)
		}
		if err := e.s.SkipFailed(e.ctx, "p", second, "ops"); err != nil {
			e.Fatalf("SkipFailed of retrying event: %v", err)
		}
		if !e.reached("p", second) {
			e.Error("projection is not past the skipped event")
		}
	},

	// SkipReaction skips a failing event for a reactor on its shard and refuses
	// when paused or already passed.
	"SkipReactionSkipsTheEventAReactorFailsOn": func(e *env) {
		recs, _ := e.sameShard("acc", 3)
		failing, after := recs[1].Key(), recs[2].Key()

		if err := e.s.SkipReaction(e.ctx, "r", store.EventKey{}, "ops"); !errors.Is(err, store.ErrNotFailing) {
			e.Errorf("SkipReaction without failure = %v, want ErrNotFailing", err)
		}
		if _, _, err := e.s.ReportFailure(e.ctx, "r", store.Failure{Name: "r", Key: failing, Error: "down"}); err != nil {
			e.Fatal(err)
		}
		if err := e.s.SkipReaction(e.ctx, "r", after, "ops"); !errors.Is(err, store.ErrNotFailing) {
			e.Errorf("SkipReaction on wrong key = %v, want ErrNotFailing", err)
		}
		if err := e.s.SkipReaction(e.ctx, "r", store.EventKey{}, "ops"); err != nil {
			e.Fatal(err)
		}
		skipped, err := e.s.Skipped(e.ctx, "r")
		if err != nil || len(skipped) != 1 || skipped[0].Key != failing || skipped[0].Error != "down" {
			e.Errorf("Skipped = %+v, %v; want %v with error down", skipped, err, failing)
		}
		rs := e.requests(store.RequestFilter{})
		if len(rs) != 1 || rs[0].Kind != store.RequestSkipFailed || rs[0].Name != "r" || rs[0].Key != failing ||
			rs[0].Actor != "ops" || rs[0].State != store.RequestSucceeded {
			e.Errorf("Requests = %+v; want RequestSkipFailed for r", rs)
		}
		if failures, err := e.s.Failures(e.ctx); err != nil || len(failures) != 0 {
			e.Errorf("Failures after skip = %+v, %v; want none", failures, err)
		}
		if !e.reached("r", failing) || e.reached("r", after) {
			e.Error("reactor is not at the skipped event")
		}
		// Failure on an already-passed event is ignored.
		if _, _, err := e.s.ReportFailure(e.ctx, "r", store.Failure{Name: "r", Key: failing, Error: "late"}); err != nil {
			e.Fatal(err)
		}
		if err := e.s.SkipReaction(e.ctx, "r", failing, "ops"); !errors.Is(err, store.ErrNotFailing) {
			e.Errorf("SkipReaction on passed event = %v, want ErrNotFailing", err)
		}
	},

	// Seed seeds each of several reactors as it does one, and leaves a
	// reactor that has cursors where it is.
	"SeveralReactorsAreSeededTogether": func(e *env) {
		if err := e.s.Seed(e.ctx, nil); err != nil {
			e.Fatalf("Seed of none: %v", err)
		}
		recs, sh := e.sameShard("acc", 3)
		keys := eventKeys(recs)
		e.reactShard(e.s, "existing", sh, 1)
		for range 2 {
			if err := e.s.Seed(e.ctx, map[string]bool{"fresh": true, "whole": false, "existing": true}); err != nil {
				e.Fatalf("Seed of several: %v", err)
			}
		}
		if p, err := e.s.Progress(e.ctx, "fresh"); err != nil || p.TotalEvents != 3 || p.Behind != 0 {
			e.Errorf("Progress(fresh) = %+v, %v; want TotalEvents=3, Behind=0", p, err)
		}
		if p, err := e.s.Progress(e.ctx, "whole"); err != nil || p.TotalEvents != 0 || p.Behind != 3 {
			e.Errorf("Progress(whole) = %+v, %v; want TotalEvents=0, Behind=3", p, err)
		}
		if !e.reached("existing", keys[0]) || e.reached("existing", keys[1]) {
			e.Error("Seed of several moved the existing reactor")
		}
	},

	// Seed initializes a new reactor's cursors at 0 (newEventsOnly=false) or at
	// current shard heads (newEventsOnly=true), and is a no-op once recorded.
	"SeedInitializesReactorCursors": func(e *env) {
		if err := e.s.Seed(e.ctx, map[string]bool{"early": true}); err != nil {
			e.Fatalf("Seed(early): %v", err)
		}
		recs, sh := e.sameShard("acc", 3)
		keys := eventKeys(recs)
		e.reactShard(e.s, "existing", sh, 1)

		if err := e.s.Seed(e.ctx, map[string]bool{"fresh": true}); err != nil {
			e.Fatalf("Seed(fresh): %v", err)
		}
		if err := e.s.Seed(e.ctx, map[string]bool{"whole": false}); err != nil {
			e.Fatalf("Seed(whole): %v", err)
		}
		// Seeding an already-recorded reactor does nothing.
		if err := e.s.Seed(e.ctx, map[string]bool{"existing": true}); err != nil {
			e.Fatalf("Seed(existing): %v", err)
		}
		if err := e.s.Seed(e.ctx, map[string]bool{"fresh": false}); err != nil {
			e.Fatalf("Seed(fresh again): %v", err)
		}
		if err := e.s.Seed(e.ctx, map[string]bool{"early": true}); err != nil {
			e.Fatalf("Seed(early again): %v", err)
		}

		if p, err := e.s.Progress(e.ctx, "fresh"); err != nil || p.TotalEvents != 3 || p.Behind != 0 {
			e.Errorf("Progress(fresh) = %+v, %v; want TotalEvents=3, Behind=0", p, err)
		}
		if p, err := e.s.Progress(e.ctx, "whole"); err != nil || p.TotalEvents != 0 || p.Behind != 3 {
			e.Errorf("Progress(whole) = %+v, %v; want TotalEvents=0, Behind=3", p, err)
		}
		if p, err := e.s.Progress(e.ctx, "early"); err != nil || p.TotalEvents != 0 || p.Behind != 3 {
			e.Errorf("Progress(early) = %+v, %v; want TotalEvents=0, Behind=3", p, err)
		}
		if !e.reached("existing", keys[0]) || e.reached("existing", keys[1]) {
			e.Error("Seed moved existing reactor")
		}

		// Events appended after Seed(fresh, true) are reacted to.
		after := eventKeys(e.append("acc", 3, 2))
		var got []store.EventKey
		_, done, _, err := e.s.ReactShard(e.ctx, "fresh", sh, 10, func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			got = append(got, eventKeys(rs)...)
			return len(rs), nil, nil
		})
		if err != nil || done != 2 || !slices.Equal(got, after) {
			e.Errorf("fresh reacted to %v (done=%d, err=%v), want %v", got, done, err, after)
		}
	},

	// A paused reactor reads nothing in any process and resumes where it was
	// after Unpause; requests record pause and resume with actors.
	"APausedReactorReadsNothingUntilItIsResumed": func(e *env) {
		recs, sh := e.sameShard("acc", 4)
		keys := eventKeys(recs)
		e.reactShard(e.s, "mailer", sh, 1)
		other := e.h.Open()

		if paused, err := e.s.Paused(e.ctx); err != nil || len(paused) != 0 {
			e.Fatalf("Paused before any pause = %v, %v", paused, err)
		}
		if err := e.s.Unpause(e.ctx, "mailer", "ops"); !errors.Is(err, store.ErrNotPaused) {
			e.Errorf("Unpause of non-paused reactor = %v, want ErrNotPaused", err)
		}
		if err := e.s.Pause(e.ctx, "mailer", "alice"); err != nil {
			e.Fatalf("Pause: %v", err)
		}
		if err := other.Pause(e.ctx, "mailer", "bob"); !errors.Is(err, store.ErrPaused) {
			e.Errorf("Pause again = %v, want ErrPaused", err)
		}
		if err := other.Pause(e.ctx, "later", "alice"); err != nil {
			e.Fatalf("Pause(later): %v", err)
		}
		for _, s := range []store.Store{e.s, other} {
			if paused, err := s.Paused(e.ctx); err != nil || !slices.Equal(paused, []string{"later", "mailer"}) {
				e.Errorf("Paused = %v, %v; want [later mailer]", paused, err)
			}
			read, done, paused, err := s.ReactShard(e.ctx, "mailer", sh, 10, func(context.Context, []store.Record, []store.Step) (int, func(context.Context, store.Writer) error, error) {
				e.Error("react was called for a paused reactor")
				return 0, nil, nil
			})
			if err != nil || read != 0 || done != 0 || !paused {
				e.Errorf("ReactShard while paused = %d, %d, %v, %v; want 0, 0, true, nil", read, done, paused, err)
			}
		}
		if !e.reached("mailer", keys[0]) || e.reached("mailer", keys[1]) {
			e.Error("pausing moved the reactor")
		}
		// Other reactors (including prefix-similar "mailers") are unaffected.
		for _, name := range []string{"sms", "mailers"} {
			if read, done, paused, err := e.s.ReactShard(e.ctx, name, sh, 10, func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
				return len(rs), nil, nil
			}); err != nil || read != 4 || done != 4 || paused {
				e.Errorf("ReactShard(%s) = %d, %d, %v, %v; want 4, 4, false", name, read, done, paused, err)
			}
		}

		if err := other.Unpause(e.ctx, "mailer", "bob"); err != nil {
			e.Fatalf("Unpause: %v", err)
		}
		if err := e.s.Unpause(e.ctx, "mailer", "bob"); !errors.Is(err, store.ErrNotPaused) {
			e.Errorf("Unpause again = %v, want ErrNotPaused", err)
		}
		if paused, err := e.s.Paused(e.ctx); err != nil || !slices.Equal(paused, []string{"later"}) {
			e.Errorf("Paused after Unpause = %v, %v; want [later]", paused, err)
		}
		var got []store.EventKey
		read, done, paused, err := e.s.ReactShard(e.ctx, "mailer", sh, 10, func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			got = append(got, eventKeys(rs)...)
			return len(rs), nil, nil
		})
		if err != nil || read != 3 || done != 3 || paused || !slices.Equal(got, keys[1:]) {
			e.Errorf("ReactShard after Unpause = %d, %d, %v, %v, got %v; want %v", read, done, paused, err, got, keys[1:])
		}
		rs := e.requests(store.RequestFilter{Name: "mailer"})
		if len(rs) != 2 || rs[0].Kind != store.RequestResume || rs[0].Actor != "bob" || rs[1].Kind != store.RequestPause || rs[1].Actor != "alice" {
			e.Fatalf("Requests(mailer) = %+v; want resume(bob), pause(alice)", rs)
		}
		for _, r := range rs {
			if !r.Key.IsZero() || r.State != store.RequestSucceeded || r.FinishedAt.IsZero() {
				e.Errorf("request %+v; want succeeded with zero key", r)
			}
		}
	},

	// Pausing while reacting stops the batch after the done chunk.
	"APauseWhileReactingStopsTheBatch": func(e *env) {
		e.pauseWhileReacting(e.s)
	},

	// Pausing from another process mid-batch stops the batch after the done chunk.
	"APauseInAnotherProcessStopsTheBatch": func(e *env) {
		recs, sh := e.sameShard("acc", 5)
		keys := eventKeys(recs)
		other := e.h.Open()
		calls := 0
		read, done, paused, err := e.s.ReactShard(e.ctx, "mailer", sh, 10, func(ctx context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			if calls++; calls > 1 {
				return len(rs), nil, nil
			}
			if err := other.Pause(ctx, "mailer", "ops"); err != nil {
				return 0, nil, err
			}
			return 2, nil, nil
		})
		if err != nil || read != 5 || done != 2 || !paused || calls != 1 {
			e.Fatalf("ReactShard paused by other process = read %d, done %d, paused %v, %v, calls %d", read, done, paused, err, calls)
		}
		if !e.reached("mailer", keys[1]) || e.reached("mailer", keys[2]) {
			e.Error("reactor is not at the second event")
		}
	},

	// Pausing clears the reactor's failures (leaving others alone), suppresses
	// failure recording while paused, and starts fresh after Unpause.
	"PausingForgetsTheReactorsFailuresAndNoneIsRecordedMeanwhile": func(e *env) {
		recs, _ := e.sameShard("acc", 1)
		k := recs[0].Key()
		report := func(reactor, name string) time.Time {
			e.Helper()
			f, paused, err := e.s.ReportFailure(e.ctx, reactor, store.Failure{Name: name, Key: k, Error: "down"})
			if err != nil || paused || f.Name != name {
				e.Fatalf("ReportFailure(%s) = %+v, paused %v, %v", name, f, paused, err)
			}
			return f.Since
		}
		failing := func() []string {
			e.Helper()
			failures, err := e.s.Failures(e.ctx)
			if err != nil {
				e.Fatalf("Failures: %v", err)
			}
			names := make([]string, len(failures))
			for i, f := range failures {
				names[i] = f.Name
			}
			return names
		}
		before := report("mailer", "mailer")
		report("mailers", "mailers")
		report("", "ledger")
		if err := e.s.Pause(e.ctx, "mailer", "ops"); err != nil {
			e.Fatalf("Pause: %v", err)
		}
		if got := failing(); !slices.Equal(got, []string{"ledger", "mailers"}) {
			e.Errorf("Failures after pausing mailer = %v, want [ledger mailers]", got)
		}
		for _, s := range []store.Store{e.s, e.h.Open()} {
			f, paused, err := s.ReportFailure(e.ctx, "mailer", store.Failure{Name: "mailer", Key: k, Error: "down"})
			if err != nil || !paused || f.Name != "" {
				e.Errorf("ReportFailure while paused = %+v, paused %v, %v; want empty, true, nil", f, paused, err)
			}
		}
		report("mailers", "mailers")
		report("", "ledger")
		if err := e.s.Unpause(e.ctx, "mailer", "ops"); err != nil {
			e.Fatalf("Unpause: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
		if after := report("mailer", "mailer"); !after.After(before) {
			e.Errorf("failure after resume began at %v, want after %v", after, before)
		}
		if got := failing(); !slices.Equal(got, []string{"ledger", "mailer", "mailers"}) {
			e.Errorf("Failures after resume = %v, want [ledger mailer mailers]", got)
		}
	},

	// Pause forgets failures so SkipReaction returns ErrNotFailing while paused
	// and after unpause until the reactor fails again.
	"ASkipOfAPausedReactorsEventIsNotFailing": func(e *env) {
		recs, _ := e.sameShard("acc", 2)
		k0, k1 := recs[0].Key(), recs[1].Key()
		if _, _, err := e.s.ReportFailure(e.ctx, "r", store.Failure{Name: "r", Key: k0, Error: "down"}); err != nil {
			e.Fatal(err)
		}
		if err := e.s.Pause(e.ctx, "r", "ops"); err != nil {
			e.Fatalf("Pause: %v", err)
		}
		check := func(when string) {
			e.Helper()
			for _, s := range []store.Store{e.s, e.h.Open()} {
				for _, key := range []store.EventKey{{}, k0} {
					if err := s.SkipReaction(e.ctx, "r", key, "ops"); !errors.Is(err, store.ErrNotFailing) {
						e.Errorf("SkipReaction(%v) %s = %v, want ErrNotFailing", key, when, err)
					}
				}
			}
			if e.reached("r", k0) {
				e.Errorf("reactor passed event %s", when)
			}
			if skipped, err := e.s.Skipped(e.ctx, "r"); err != nil || len(skipped) != 0 {
				e.Errorf("Skipped %s = %+v, %v; want empty", when, skipped, err)
			}
			if rs := e.requests(store.RequestFilter{}); slices.ContainsFunc(rs, func(r store.Request) bool { return r.Kind == store.RequestSkipFailed }) {
				e.Errorf("Requests %s = %+v; want no skip", when, rs)
			}
		}
		check("while paused")
		if err := e.s.Unpause(e.ctx, "r", "ops"); err != nil {
			e.Fatalf("Unpause: %v", err)
		}
		check("after unpause before failing again")
		if _, _, err := e.s.ReportFailure(e.ctx, "r", store.Failure{Name: "r", Key: k0, Error: "down"}); err != nil {
			e.Fatal(err)
		}
		if err := e.s.SkipReaction(e.ctx, "r", k0, "ops"); err != nil {
			e.Fatalf("SkipReaction after unpause: %v", err)
		}
		if !e.reached("r", k0) || e.reached("r", k1) {
			e.Error("reactor is not at skipped event after unpause")
		}
	},
}
