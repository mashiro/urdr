package storetest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mashiro/urdr/store"
)

// readLog reads the whole log as a reader does, a page at a time, each
// after the last event of the one before.
func readLog(ctx context.Context, s store.Store, page int) ([]uint64, error) {
	var out []uint64
	var after uint64
	for {
		records, _, err := s.ReadAfter(ctx, after, page)
		if err != nil {
			return nil, err
		}
		if len(records) == 0 {
			return out, nil
		}
		out = append(out, positions(records)...)
		after = records[len(records)-1].Position
	}
}

var logTests = map[string]func(*env){
	// ReadAfter reads the events of every stream in one order, a page
	// after another.
	"ReadAfterReadsThePagesInOrder": func(e *env) {
		if records, held, err := e.s.ReadAfter(e.ctx, 0, 10); err != nil || len(records) != 0 || held {
			e.Fatalf("ReadAfter of an empty log = %v, held %v, %v", records, held, err)
		}
		if records, err := e.s.ReadLatest(e.ctx, 10); err != nil || len(records) != 0 {
			e.Fatalf("ReadLatest of an empty log = %v, %v", records, err)
		}
		all := e.log(7)
		order := positions(all)
		for _, page := range []int{1, 3, 7, 100} {
			got, err := readLog(e.ctx, e.s, page)
			if err != nil {
				e.Fatalf("ReadAfter: %v", err)
			}
			if !slices.Equal(got, order) {
				e.Errorf("the log read %d at a time = %v, want %v", page, got, order)
			}
		}
		first, _, err := e.s.ReadAfter(e.ctx, 0, 3)
		if err != nil || !slices.Equal(positions(first), order[:3]) {
			e.Errorf("ReadAfter(0, 3) = %v, %v; want %v", positions(first), err, order[:3])
		}
		if rest, _, err := e.s.ReadAfter(e.ctx, order[6], 10); err != nil || len(rest) != 0 {
			e.Errorf("ReadAfter the last event = %v, %v; want nothing", positions(rest), err)
		}
		if _, _, err := e.s.ReadAfter(e.ctx, order[6]+1000, 10); !errors.Is(err, store.ErrUnknownPosition) {
			e.Errorf("ReadAfter a position no event has = %v, want ErrUnknownPosition", err)
		}
		// An event carries what it was appended with, as Load's does.
		if r := all[2]; r.Stream != ref("002") || r.Version != 1 || r.Case != "deposited" || len(r.Data) != 1 || r.RecordedAt.IsZero() {
			e.Errorf("the third event is %+v", r)
		}
		for _, n := range []int{1, 3, 7, 100} {
			latest, err := e.s.ReadLatest(e.ctx, n)
			if err != nil {
				e.Fatalf("ReadLatest: %v", err)
			}
			want := order[max(0, len(order)-n):]
			if !slices.Equal(positions(latest), want) {
				e.Errorf("ReadLatest(%d) = %v, want %v", n, positions(latest), want)
			}
		}
	},

	// The events of one stream are in the log in their versions' order.
	"AStreamsEventsAreInVersionOrder": func(e *env) {
		e.append("1", 0, 3)
		e.append("2", 0, 1)
		e.append("1", 3, 2)
		var versions []uint64
		for _, r := range e.readable(6) {
			if r.Stream == ref("1") {
				versions = append(versions, r.Version)
			}
		}
		if !slices.Equal(versions, []uint64{1, 2, 3, 4, 5}) {
			e.Errorf("the log has the stream's versions as %v", versions)
		}
	},

	// An event whose transaction commits after a later one's is not
	// passed over: what a reader has read stays the beginning of
	// whatever it reads later, and the late event comes after it.
	"ALateCommitIsNotPassedOver": func(e *env) {
		e.log(2)
		other := e.h.Open()
		// The first append stays open in its inline handler while a
		// second, begun after it, commits.
		entered, release := make(chan struct{}), make(chan struct{})
		late := make(chan error, 1)
		go func() {
			_, err := e.s.Append(e.ctx, events("late", 0, 1), store.Inline{Tx: func(context.Context, *sql.Tx, []store.Record) error {
				close(entered)
				<-release
				return nil
			}})
			late <- err
		}()
		select {
		case <-entered:
		case err := <-late:
			e.Fatalf("Append returned %v before its inline handler ran", err)
		case <-time.After(wait):
			e.Fatal("Append did not call its inline handler")
		}
		// The open append ends with the test, whatever fails below.
		open := sync.OnceFunc(func() { close(release) })
		defer open()
		early := make(chan error, 1)
		go func() {
			_, err := other.Append(e.ctx, events("early", 0, 1), store.Inline{})
			early <- err
		}()
		// An adapter whose database has one writer at a time makes the
		// second wait; the others commit it now.
		committed := false
		select {
		case err := <-early:
			if err != nil {
				e.Fatalf("Append: %v", err)
			}
			committed = true
		case <-time.After(quiet):
		}
		before, err := readLog(e.ctx, other, 10)
		if err != nil {
			e.Fatalf("ReadAfter: %v", err)
		}
		// A projection advances meanwhile (or waits, where the database
		// has one writer at a time).
		advanced := make(chan error, 1)
		go func() {
			_, _, err := other.Advance(e.ctx, "ledger", 100, false, versionless(seeRecords("ledger")))
			advanced <- err
		}()
		select {
		case err := <-advanced:
			advanced <- err
		case <-time.After(quiet):
		}
		open()
		if err := <-late; err != nil {
			e.Fatalf("Append: %v", err)
		}
		if err := <-advanced; err != nil {
			e.Fatalf("Advance: %v", err)
		}
		if !committed {
			if err := <-early; err != nil {
				e.Fatalf("Append: %v", err)
			}
		}
		after := positions(e.readable(4))
		if len(before) > len(after) || !slices.Equal(after[:len(before)], before) {
			e.Errorf("the log was %v while an append was open and is %v now: what was read is not its beginning", before, after)
		}
		// A projection that advanced meanwhile applies each event once,
		// in the log's order.
		e.eventually("the projection passes every event", func() bool {
			e.advanceAll(e.s, "ledger")
			return len(e.seen("ledger")) >= 4
		})
		if got := e.seen("ledger"); !slices.Equal(got, after) {
			e.Errorf("the projection applied %v, want the log's %v", got, after)
		}
	},

	// Whatever order the processes' transactions commit in, every reader
	// sees one log that only grows at its end, and projections in
	// several processes apply each event once, in that order.
	"TheLogOnlyGrowsAtItsEndUnderConcurrentAppends": func(e *env) {
		const writers, each = 6, 12
		total := writers * each
		stores := []store.Store{e.s, e.h.Open(), e.h.Open()}
		ctx, stop := context.WithCancel(e.ctx)
		defer stop()

		var appended atomic.Int64
		var writing sync.WaitGroup
		for w := range writers {
			writing.Go(func() {
				s := stores[w%len(stores)]
				for i := range each {
					// Some transactions stay open for a while, so that
					// later positions commit first.
					slow := (w+i)%3 == 0
					_, err := s.Append(ctx, events(fmt.Sprintf("%d-%d", w, i), 0, 1), store.Inline{Tx: func(context.Context, *sql.Tx, []store.Record) error {
						if slow {
							time.Sleep(3 * time.Millisecond)
						}
						return nil
					}})
					if err != nil {
						e.Errorf("Append: %v", err)
						return
					}
					appended.Add(1)
				}
			})
		}

		// Readers read the whole log again and again, and two processes
		// advance one projection, until the test is done with them,
		// however it ends.
		var reading, advancing sync.WaitGroup
		defer func() {
			stop()
			reading.Wait()
			advancing.Wait()
		}()
		for r := range 2 {
			reading.Go(func() {
				s := stores[(r+1)%len(stores)]
				var last []uint64
				for ctx.Err() == nil {
					got, err := readLog(ctx, s, 5+r*20)
					if err != nil {
						if ctx.Err() == nil {
							e.Errorf("ReadAfter: %v", err)
						}
						return
					}
					if len(got) < len(last) || !slices.Equal(got[:len(last)], last) {
						e.Errorf("a reader read %v and then %v: the log changed before its end", last, got)
						return
					}
					last = got
				}
			})
		}
		for p := range 2 {
			advancing.Go(func() {
				s := stores[p]
				for ctx.Err() == nil {
					n, _, err := s.Advance(ctx, "ledger", 1+p*4, false, versionless(seeRecords("ledger")))
					if err != nil {
						if ctx.Err() == nil {
							e.Errorf("Advance: %v", err)
						}
						return
					}
					if n == 0 {
						time.Sleep(2 * time.Millisecond)
					}
				}
			})
		}

		writing.Wait()
		if e.Failed() {
			return
		}
		log := positions(e.readable(total))
		e.eventually("the projection passes every event", func() bool {
			return e.count(`SELECT count(*) FROM storetest_seen`) >= total
		})
		stop()
		reading.Wait()
		advancing.Wait()
		if got := e.seen("ledger"); !slices.Equal(got, log) {
			e.Errorf("the projection applied %d events %v, want the log's %d in its order %v", len(got), got, len(log), log)
		}
		distinct := slices.Clone(log)
		slices.Sort(distinct)
		if len(slices.Compact(distinct)) != total {
			e.Errorf("the log has %d distinct positions, want %d", len(slices.Compact(distinct)), total)
		}
		if p, err := e.s.Progress(e.ctx, "ledger"); err != nil || p.Behind != 0 || p.Position != log[total-1] {
			e.Errorf("progress = %+v, %v; want it at the log's last event %d", p, err, log[total-1])
		}
	},
}

// advanceAll has the projection in the store pass what it can read now,
// recording it under the projection's name.
func (e *env) advanceAll(s store.Store, projection string) {
	e.Helper()
	for {
		n, _, err := s.Advance(e.ctx, projection, 100, false, versionless(seeRecords(projection)))
		if err != nil {
			e.Fatalf("Advance: %v", err)
		}
		if n == 0 {
			return
		}
	}
}
