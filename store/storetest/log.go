package storetest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/mashiro/urdr/store"
)

// readLog reads the entire log across shards a page at a time via ReadAfter,
// round-tripping the opaque cursor through Encode/DecodeCursor on every page.
func readLog(ctx context.Context, s store.Store, shards []int16, page int) ([]store.Record, store.Cursor, error) {
	var out []store.Record
	cursor := store.Cursor{}
	for {
		enc := cursor.Encode()
		dec, err := store.DecodeCursor(enc)
		if err != nil {
			return nil, nil, err
		}
		recs, next, err := s.ReadAfter(ctx, dec, shards, page)
		if err != nil {
			return nil, nil, err
		}
		if len(recs) == 0 {
			return out, next, nil
		}
		out = append(out, recs...)
		cursor = next
	}
}

var logTests = map[string]func(*env){
	"NonpositivePageDoesNotConsumeEvents": func(e *env) {
		_, sh := e.sameShard("page", 2)
		for _, limit := range []int{0, -1} {
			if rs, err := e.s.ReadShardAfter(e.ctx, sh, 0, limit); err != nil || len(rs) != 0 {
				e.Errorf("read shard: %d, %v", len(rs), err)
			}
			if rs, c, err := e.s.ReadAfter(e.ctx, store.Cursor{sh: 1}, nil, limit); err != nil || len(rs) != 0 || c[sh] != 1 {
				e.Errorf("page: %d, %v, %v", len(rs), c, err)
			}
			if rs, c, err := e.s.ReadLatest(e.ctx, limit); err != nil || len(rs) != 0 || c[sh] != 2 {
				e.Errorf("latest: %d, %v, %v", len(rs), c, err)
			}
			if read, done, _, err := e.s.ReactShard(e.ctx, "page", sh, limit, acknowledge); err != nil || read != 0 || done != 0 {
				e.Errorf("react: %d/%d, %v", read, done, err)
			}
		}
	},
	// ShardHeads reports every shard's sequence head and ReadShardAfter reads
	// one shard's contiguous sequence log in ascending order.
	"ShardHeadsAndReadShardAfter": func(e *env) {
		heads, err := e.s.ShardHeads(e.ctx)
		if err != nil || len(heads) != e.s.Shards() {
			e.Fatalf("ShardHeads = %v, %v; want len %d", heads, err, e.s.Shards())
		}
		for sh, h := range heads {
			if h != 0 {
				e.Fatalf("empty shard %d head = %d, want 0", sh, h)
			}
		}

		recs, sh := e.sameShard("s1", 5)
		e.append("s2", 0, 2)
		heads, err = e.s.ShardHeads(e.ctx)
		if err != nil {
			e.Fatalf("ShardHeads: %v", err)
		}
		var sum uint64
		for _, h := range heads {
			sum += h
		}
		if sum != 7 || heads[sh] < 5 {
			e.Errorf("ShardHeads = %v (sum %d), want sum 7 and shard %d >= 5", heads, sum, sh)
		}

		// ReadShardAfter paginates in strict ascending Seq order.
		var got []store.Record
		var after uint64
		for {
			page, err := e.s.ReadShardAfter(e.ctx, sh, after, 2)
			if err != nil {
				e.Fatalf("ReadShardAfter: %v", err)
			}
			if len(page) == 0 {
				break
			}
			got = append(got, page...)
			after = page[len(page)-1].Seq
		}
		if uint64(len(got)) != heads[sh] {
			e.Fatalf("ReadShardAfter read %d events, want shard head %d", len(got), heads[sh])
		}
		for i, r := range got {
			if r.Shard != sh || r.Seq != uint64(i+1) {
				e.Errorf("record %d = %v, want shard %d seq %d", i, r.Key(), sh, i+1)
			}
		}
		if got[0].Key() != recs[0].Key() {
			e.Errorf("first record = %v, want %v", got[0].Key(), recs[0].Key())
		}
	},

	// ReadAfter paginates across shards with an opaque Cursor, filters by
	// shard subset, rejects cursors ahead of shard heads, and ReadLatest
	// returns the most recent events with a cursor at the current heads.
	"ReadAfterReadsPagesAndFiltersShards": func(e *env) {
		if recs, cur, err := e.s.ReadAfter(e.ctx, nil, nil, 10); err != nil || len(recs) != 0 || len(cur) != 0 {
			e.Fatalf("ReadAfter of empty log = %v, %v, %v", recs, cur, err)
		}
		if recs, cur, err := e.s.ReadLatest(e.ctx, 10); err != nil || len(recs) != 0 || len(cur) != 0 {
			e.Fatalf("ReadLatest of empty log = %v, %v, %v", recs, cur, err)
		}

		all := e.log(7)
		allKeys := eventKeys(all)
		for _, page := range []int{1, 3, 7, 100} {
			got, next, err := readLog(e.ctx, e.s, nil, page)
			if err != nil {
				e.Fatalf("ReadAfter(page=%d): %v", page, err)
			}
			if len(got) != len(allKeys) {
				e.Fatalf("ReadAfter(page=%d) returned %d events, want %d", page, len(got), len(allKeys))
			}
			// Every event appears exactly once, and within each shard seq is ascending.
			seen := map[store.EventKey]bool{}
			lastSeq := map[int16]uint64{}
			for _, r := range got {
				if seen[r.Key()] {
					e.Errorf("page=%d: duplicate event %v", page, r.Key())
				}
				seen[r.Key()] = true
				if r.Seq <= lastSeq[r.Shard] {
					e.Errorf("page=%d: shard %d seq %d not > %d", page, r.Shard, r.Seq, lastSeq[r.Shard])
				}
				lastSeq[r.Shard] = r.Seq
			}
			// Reading after the returned cursor yields nothing.
			if tail, _, err := e.s.ReadAfter(e.ctx, next, nil, 10); err != nil || len(tail) != 0 {
				e.Errorf("ReadAfter(end cursor) = %v, %v; want empty", eventKeys(tail), err)
			}
		}

		// Shard filtering returns only events from the requested shards.
		targetShard := all[0].Shard
		filtered, _, err := readLog(e.ctx, e.s, []int16{targetShard}, 2)
		if err != nil {
			e.Fatalf("ReadAfter(shard %d): %v", targetShard, err)
		}
		var wantFiltered []store.EventKey
		for _, r := range all {
			if r.Shard == targetShard {
				wantFiltered = append(wantFiltered, r.Key())
			}
		}
		if !slices.Equal(eventKeys(filtered), wantFiltered) {
			e.Errorf("ReadAfter(shard %d) = %v, want %v", targetShard, eventKeys(filtered), wantFiltered)
		}

		// Cursor ahead of a shard's head returns ErrUnknownPosition.
		heads, err := e.s.ShardHeads(e.ctx)
		if err != nil {
			e.Fatal(err)
		}
		if _, _, err := e.s.ReadAfter(e.ctx, store.Cursor{targetShard: heads[targetShard] + 1}, nil, 10); !errors.Is(err, store.ErrUnknownPosition) {
			e.Errorf("ReadAfter ahead of shard head = %v, want ErrUnknownPosition", err)
		}
		if _, _, err := e.s.ReadAfter(e.ctx, store.Cursor{int16(e.s.Shards() + 1): 1}, nil, 10); !errors.Is(err, store.ErrUnknownPosition) {
			e.Errorf("ReadAfter invalid shard = %v, want ErrUnknownPosition", err)
		}

		// Event metadata & payload preserved.
		if r := all[2]; r.Version != 1 || r.Case != "deposited" || len(r.Data) != 1 || r.RecordedAt.IsZero() {
			e.Errorf("unexpected record: %+v", r)
		}

		// ReadLatest returns up to n most recent events chronologically and a
		// cursor at the current shard heads.
		for _, n := range []int{1, 3, 7, 100} {
			latest, cur, err := e.s.ReadLatest(e.ctx, n)
			if err != nil {
				e.Fatalf("ReadLatest(%d): %v", n, err)
			}
			wantN := min(n, len(all))
			if len(latest) != wantN {
				e.Errorf("ReadLatest(%d) returned %d events, want %d", n, len(latest), wantN)
			}
			for i := 1; i < len(latest); i++ {
				if latest[i].RecordedAt.Before(latest[i-1].RecordedAt) {
					e.Errorf("ReadLatest(%d) not in chronological order at %d", n, i)
				}
			}
			if tail, _, err := e.s.ReadAfter(e.ctx, cur, nil, 10); err != nil || len(tail) != 0 {
				e.Errorf("ReadAfter(ReadLatest cursor) = %v, %v; want empty", eventKeys(tail), err)
			}
		}
	},

	// A stream's events appear on its shard in strictly ascending version and
	// sequence order.
	"AStreamsEventsAreInVersionOrder": func(e *env) {
		e.append("1", 0, 3)
		e.append("2", 0, 1)
		e.append("1", 3, 2)
		sh := store.Shard(ref("1"), e.s.Shards())
		recs, err := e.s.ReadShardAfter(e.ctx, sh, 0, 100)
		if err != nil {
			e.Fatalf("ReadShardAfter: %v", err)
		}
		var versions []uint64
		for _, r := range recs {
			if r.Stream == ref("1") {
				versions = append(versions, r.Version)
			}
		}
		if !slices.Equal(versions, []uint64{1, 2, 3, 4, 5}) {
			e.Errorf("shard log has stream versions %v, want [1 2 3 4 5]", versions)
		}
	},

	// Under concurrent appends across multiple processes, every shard's log is
	// gap-free (1..head), ReadAfter returns every event once, and concurrent
	// ReactShard processes apply each event once per shard in seq order.
	"ConcurrentShardedAppendsLeaveContiguousShardLogs": func(e *env) {
		const writers, each = 6, 8
		total := writers * each
		stores := []store.Store{e.s, e.h.Open(), e.h.Open()}
		ctx, stop := context.WithCancel(e.ctx)
		defer stop()

		var writing sync.WaitGroup
		for w := range writers {
			writing.Go(func() {
				s := stores[w%len(stores)]
				for i := range each {
					_, err := s.Append(ctx, events(fmt.Sprintf("%d-%d", w, i), 0, 1), func(context.Context, store.Writer, []store.Record) error {
						if (w+i)%3 == 0 {
							time.Sleep(2 * time.Millisecond)
						}
						return nil
					})
					if err != nil {
						e.Errorf("Append: %v", err)
						return
					}
				}
			})
		}

		// Two processes concurrently advance a reactor across all shards.
		var advancing sync.WaitGroup
		defer func() {
			stop()
			advancing.Wait()
		}()
		for p := range 2 {
			advancing.Go(func() {
				s := stores[p]
				for ctx.Err() == nil {
					behind, err := s.BehindShards(ctx, "ledger", nil)
					if err != nil {
						if ctx.Err() == nil {
							e.Errorf("BehindShards: %v", err)
						}
						return
					}
					didWork := false
					for _, sh := range behind {
						_, n, _, err := s.ReactShard(ctx, "ledger", sh, 1+p*3, func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
							return len(rs), func(ctx context.Context, w store.Writer) error { return e.see(ctx, w, "ledger", eventKeys(rs)...) }, nil
						})
						if err != nil {
							if ctx.Err() == nil {
								e.Errorf("ReactShard: %v", err)
							}
							return
						}
						if n > 0 {
							didWork = true
						}
					}
					if !didWork {
						time.Sleep(5 * time.Millisecond)
					}
				}
			})
		}

		writing.Wait()
		if e.Failed() {
			return
		}

		// Verify every shard has contiguous sequences 1..head and sum == total.
		heads, err := e.s.ShardHeads(e.ctx)
		if err != nil {
			e.Fatalf("ShardHeads: %v", err)
		}
		var sum uint64
		for sh, head := range heads {
			sum += head
			if head == 0 {
				continue
			}
			recs, err := e.s.ReadShardAfter(e.ctx, int16(sh), 0, int(head)+10)
			if err != nil {
				e.Fatalf("ReadShardAfter(%d): %v", sh, err)
			}
			if uint64(len(recs)) != head {
				e.Errorf("shard %d has %d events, head is %d", sh, len(recs), head)
			}
			for i, r := range recs {
				if r.Seq != uint64(i+1) {
					e.Errorf("shard %d event %d has seq %d, want %d", sh, i, r.Seq, i+1)
				}
			}
		}
		if int(sum) != total {
			e.Fatalf("sum of shard heads = %d, want %d", sum, total)
		}

		all, _, err := readLog(e.ctx, e.s, nil, 11)
		if err != nil || len(all) != total {
			e.Fatalf("readLog = %d events, %v; want %d", len(all), err, total)
		}

		e.eventually("reactor applies every event", func() bool {
			return len(e.seen("ledger")) >= total
		})
		stop()
		advancing.Wait()

		got := e.seen("ledger")
		if len(got) != total {
			e.Fatalf("reactor applied %d events, want %d", len(got), total)
		}
		// Per-shard order is strictly contiguous 1..head.
		byShard := map[int16][]uint64{}
		for _, k := range got {
			byShard[k.Shard] = append(byShard[k.Shard], k.Seq)
		}
		for sh, seqs := range byShard {
			for i, seq := range seqs {
				if seq != uint64(i+1) {
					e.Errorf("reactor shard %d seq[%d] = %d, want %d", sh, i, seq, i+1)
				}
			}
		}
		if p, err := e.s.Progress(e.ctx, "ledger"); err != nil || p.Behind != 0 || p.TotalEvents != uint64(total) {
			e.Errorf("Progress = %+v, %v; want TotalEvents=%d Behind=0", p, err, total)
		}
	},
}
