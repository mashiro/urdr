package urdr

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// A command stores the rows of the lists that its release has. The rows of
// events from before, and of commands of other releases, are made here: by a
// reader for its page, and by App.Run for all that are left.

// listRows makes and stores the rows of a list without knowing their type.
type listRows struct {
	app        *App
	typ, name  string
	version    func() string
	mostOfPage func() int
	// repairing is set while rows are stored for the next reader.
	repairing atomic.Bool
	// row returns the row of a stream at a version, or the latest one, with the
	// version that it has. A stream without events has none.
	row func(ctx context.Context, id string, version uint64) (*v.RowChange, uint64, error)
}

// latest asks for the row of a stream as it is now.
const latest = noVersion

// rowsAtOnce limits the streams that one call reads at the same time.
const rowsAtOnce = 32

// rowsOf returns the rows of the streams.
func (l *listRows) rowsOf(ctx context.Context, streams []*v.OutdatedRow) ([]*v.StreamRow, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	rows := make([]*v.StreamRow, len(streams))
	free := make(chan struct{}, rowsAtOnce)
	var wg sync.WaitGroup
	for i, s := range streams {
		free <- struct{}{}
		wg.Go(func() {
			defer func() { <-free }()
			row, version, err := l.row(ctx, s.GetStreamId(), s.GetVersion())
			if err != nil {
				cancel(err)
				return
			}
			rows[i] = v.StreamRow_builder{StreamId: s.GetStreamId(), Version: version, Row: row}.Build()
		})
	}
	wg.Wait()
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	return rows, nil
}

// batch limits the rows that one transaction takes. It has fewer of them while
// other transactions get in its way.
type batch struct{ most int }

// of returns how many of the first rows go into the next transaction.
func (b *batch) of(rows []*v.StreamRow) int {
	values, copies := 0, 0
	for i, r := range rows {
		values += len(r.GetRow().GetIndexes())
		copies += cellatomic.RowCopies(r.GetRow())
		if i > 0 && (i == b.most || values > cellatomic.MaxClaims || copies > cellatomic.MaxRowCopies) {
			return i
		}
	}
	return len(rows)
}

// smaller tells whether the n rows that failed with err can go in more than one
// transaction.
func (b *batch) smaller(n int, err error) bool {
	if !busy(err) || n < 2 {
		return false
	}
	b.most = max(1, n/4)
	return true
}

// busy tells whether another attempt can succeed.
func busy(err error) bool {
	code := connect.CodeOf(err)
	return (code == connect.CodeUnavailable || code == connect.CodeAborted) && !emission.IsRefused(err)
}

func (l *listRows) store(ctx context.Context, rows []*v.StreamRow, fill *v.RowFill) (*v.StoreRowsResponse, error) {
	rows = slices.Clone(rows)
	slices.SortFunc(rows, func(a, b *v.StreamRow) int { return cmp.Compare(a.GetStreamId(), b.GetStreamId()) })
	return underContract(ctx, l.app, nil, func() (*v.StoreRowsResponse, error) {
		return l.app.cell.StoreRows(ctx, v.StoreRowsRequest_builder{SourceEpoch: l.app.cell.Epoch(), StreamType: l.typ, List: l.name, Version: l.version(), Rows: rows, Fill: fill}.Build())
	})
}

// fill makes the rows of all stored events, or waits for the processes that do.
// Commands go on meanwhile. The Cell keeps what is done, so that another call
// goes on there.
func (l *listRows) fill(ctx context.Context) error {
	const attempts = 10
	size := &batch{l.mostOfPage()}
	cursor, failures := "", 0
	for {
		at, err := l.store(ctx, nil, nil)
		if err == nil && at.GetCursor() != cursor {
			cursor, failures = at.GetCursor(), 0
		}
		for err == nil && !at.GetReady() {
			if at, err = l.fillPage(ctx, size, at.GetCursor()); err == nil {
				cursor, failures = at.GetCursor(), 0
			}
		}
		if err == nil {
			return nil
		}
		if failures++; !busy(err) || failures == attempts || !remoteRetry(ctx, failures) {
			return err
		}
	}
}

// fillPage stores the rows of the streams after cursor. A Cell has its own order
// of streams, and the cursor is the last one in that.
func (l *listRows) fillPage(ctx context.Context, size *batch, cursor string) (*v.StoreRowsResponse, error) {
	page, err := l.app.cell.ListStreams(ctx, v.Inspection_ListStreamsRequest_builder{StreamType: l.typ, AfterId: cursor, Limit: uint32(l.mostOfPage())}.Build())
	if err != nil {
		return nil, err
	}
	streams := make([]*v.OutdatedRow, len(page.GetStreams()))
	for i, s := range page.GetStreams() {
		streams[i] = v.OutdatedRow_builder{StreamId: s.GetStreamId(), Version: latest}.Build()
	}
	rows, err := l.rowsOf(ctx, streams)
	if err != nil {
		return nil, err
	}
	for {
		n := size.of(rows)
		fill := v.RowFill_builder{Cursor: cursor, NextCursor: page.GetNextId(), Done: page.GetNextId() == ""}.Build()
		if n < len(rows) {
			fill = v.RowFill_builder{Cursor: cursor, NextCursor: rows[n-1].GetStreamId()}.Build()
		}
		out, err := l.store(ctx, rows[:n], fill)
		if size.smaller(n, err) {
			continue
		}
		if err != nil || out.GetReady() || n == len(rows) || out.GetCursor() != fill.GetNextCursor() {
			return out, err // The page is done, or another process is ahead.
		}
		cursor, rows = fill.GetNextCursor(), rows[n:]
		size.most = min(size.most*2, l.mostOfPage())
	}
}

// repair stores rows that are outdated. A stream that has changed since stays so.
func (l *listRows) repair(ctx context.Context, rows []*v.StreamRow) error {
	size := &batch{l.mostOfPage()}
	for len(rows) > 0 {
		n := size.of(rows)
		if _, err := l.store(ctx, rows[:n], nil); size.smaller(n, err) {
			continue
		} else if err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

// repairTime limits what a process does for the next reader.
const repairTime = 5 * time.Second

// repairLater stores rows without a wait. When it fails, or when others are
// stored already, the next reader makes the rows again.
func (l *listRows) repairLater(ctx context.Context, rows []*v.StreamRow) {
	if len(rows) == 0 || !l.repairing.CompareAndSwap(false, true) {
		return
	}
	ctx, done, ok := l.app.enter(context.WithoutCancel(ctx))
	if !ok {
		l.repairing.Store(false)
		return
	}
	go func() {
		defer done()
		defer l.repairing.Store(false)
		ctx, cancel := context.WithTimeout(ctx, repairTime)
		defer cancel()
		if err := l.repair(ctx, rows); err != nil {
			slog.DebugContext(ctx, "urdr: storing rows for the next reader", "list", l.name, "err", err)
		}
	}()
}

// readOnce reads a page with the rows that the caller has to make for it.
func (l *listRows) readOnce(ctx context.Context, req *v.ListRowsRequest) (*v.ListRowsResponse, []*v.StreamRow, error) {
	out, err := underContract(ctx, l.app, nil, func() (*v.ListRowsResponse, error) { return l.app.cell.ListRows(ctx, req) })
	if err != nil {
		return nil, nil, err
	}
	rows, err := l.rowsOf(ctx, out.GetOutdated())
	return out, rows, err
}

// mostRounds limits how often one reader stores rows before it has a page.
const mostRounds = 8

// read is readOnce for a page that is complete. It stores the rows for the next
// reader, and itself waits only for those that are too many beside a page.
func (l *listRows) read(ctx context.Context, req *v.ListRowsRequest) (*v.ListRowsResponse, []*v.StreamRow, error) {
	for range mostRounds {
		out, rows, err := l.readOnce(ctx, req)
		if err != nil {
			return nil, nil, err
		}
		if !out.GetMoreOutdated() {
			l.repairLater(ctx, rows)
			return out, rows, nil
		}
		if err := l.repair(ctx, rows); err != nil {
			return nil, nil, err
		}
	}
	return nil, nil, connect.Errorf(connect.CodeUnavailable, "the list %q has too many rows that a process with another version of it has not made", l.name)
}

// keep makes all rows that are missing or outdated.
func (l *listRows) keep(ctx context.Context) error {
	if err := l.fill(ctx); err != nil {
		return err
	}
	for {
		out, rows, err := l.readOnce(ctx, v.ListRowsRequest_builder{List: l.name, Version: l.version(), Limit: 1}.Build())
		if err != nil {
			return err
		}
		if err := l.repair(ctx, rows); err != nil || !out.GetMoreOutdated() {
			return err
		}
	}
}

// listCheck is how often a process looks for rows that no reader has asked for.
const listCheck = 15 * time.Second

// keepLists runs until ctx ends. A version that was retired comes back.
func (a *App) keepLists(ctx context.Context) {
	var wg sync.WaitGroup
	defer wg.Wait()
	for _, l := range a.lists {
		wg.Go(func() {
			for ctx.Err() == nil {
				wait := listCheck
				if err := l.keep(ctx); err != nil && ctx.Err() == nil {
					slog.WarnContext(ctx, "urdr: making the rows of a list", "list", l.name, "err", err)
					if !emission.IsRefused(err) {
						wait = time.Second
					}
				}
				if !engine.Sleep(ctx, wait) {
					return
				}
			}
		})
	}
}

// prepareLists returns once the lists have the rows of the stored events.
// waiting tells of those that the emission contract does not have. Without them
// the rest of the App works.
func (a *App) prepareLists(ctx context.Context) (waiting, err error) {
	var refused []error
	for _, name := range slices.Sorted(maps.Keys(a.lists)) {
		l := a.lists[name]
		err := l.fill(ctx)
		if emission.IsRefused(err) {
			// Another release can have replaced this version since the last read.
			if _, err := a.readEmission(ctx, a.emitted.latest.Load()); err != nil {
				return nil, err
			}
			err = l.fill(ctx)
		}
		if err == nil {
			continue
		}
		told := fmt.Errorf("making the rows of the list %q: %w", name, err)
		if !emission.IsRefused(err) {
			return nil, told
		}
		refused = append(refused, told)
	}
	return errors.Join(refused...), nil
}

// PrepareLists implements operator.App.
func (a appOperator) PrepareLists(ctx context.Context) error {
	waiting, err := a.prepareLists(ctx)
	if err != nil {
		return undecided(err)
	}
	if waiting != nil {
		return connect.Errorf(connect.CodeFailedPrecondition, "%s: call App.Migrate before, and ops.CheckEmission tells what else is missing", waiting)
	}
	return nil
}

// RetireLists implements operator.App.
func (a appOperator) RetireLists(ctx context.Context) error {
	declared, err := a.declared()
	if err != nil {
		return err
	}
	if _, err := a.emissionNow(ctx); err != nil {
		return undecided(err)
	}
	if _, err := a.cell.RetireLists(ctx, v.RetireListsRequest_builder{SourceEpoch: a.cell.Epoch(), Declared: declared}.Build()); err != nil {
		return undecided(err)
	}
	_, err = a.readEmission(ctx, a.emitted.latest.Load())
	return undecided(err)
}

// overlay replaces the outdated rows of a page with the ones made for it. It
// returns the first rows after the place of the request and, unless they are the
// last ones, the place that the next page comes after.
func overlay(req *v.ListRowsRequest, out *v.ListRowsResponse, made []*v.StreamRow) ([]*v.ListedRow, *v.RowPlace) {
	placeOf := func(r *v.ListedRow) *v.RowPlace {
		return v.RowPlace_builder{Sort: r.GetSort(), StreamId: r.GetStreamId()}.Build()
	}
	compare := func(a, b *v.RowPlace) int {
		n := cmp.Or(strings.Compare(a.GetSort(), b.GetSort()), strings.Compare(a.GetStreamId(), b.GetStreamId()))
		if req.GetDescending() {
			return -n
		}
		return n
	}
	rows := out.GetRows()
	// The Cell has more rows after this place, and the page knows nothing of them.
	var end *v.RowPlace
	if n := len(rows); out.GetMore() && n > 0 {
		end = placeOf(rows[n-1])
	}
	outdated := map[string]bool{}
	for _, m := range made {
		outdated[m.GetStreamId()] = true
	}
	rows = slices.DeleteFunc(slices.Clone(rows), func(r *v.ListedRow) bool { return outdated[r.GetStreamId()] })
	for _, m := range made {
		k := cellatomic.RowKey(m.GetRow(), req.GetIndex())
		if k == nil || k.GetValue() != req.GetValue() {
			continue
		}
		r := v.ListedRow_builder{StreamId: m.GetStreamId(), Sort: k.GetSort(), Data: m.GetRow().GetData()}.Build()
		if req.HasAfter() && compare(placeOf(r), req.GetAfter()) <= 0 || end != nil && compare(placeOf(r), end) > 0 {
			continue
		}
		rows = append(rows, r)
	}
	slices.SortFunc(rows, func(a, b *v.ListedRow) int { return compare(placeOf(a), placeOf(b)) })
	if n := int(req.GetLimit()); len(rows) > n {
		return rows[:n], placeOf(rows[n-1])
	}
	return rows, end
}

// formerRows returns the row of a state in each list of the stream. It is nil
// where there is none.
func (s *Stream[S, E]) formerRows(ref store.StreamRef, version uint64, state S) []*v.RowChange {
	rows := make([]*v.RowChange, len(s.lists))
	for i, l := range s.lists {
		if version == 0 {
			break
		}
		// A row that would be refused today is not there.
		if row, err := l(state, ref.ID); err == nil && len(row.GetKeys()) > 0 {
			rows[i] = row
		}
	}
	return rows
}

// rowChanges returns the rows of a command for the lists of a stream. While the
// Cell knows only the lists of this release, it leaves out a row that stays as
// it is.
func (s *Stream[S, E]) rowChanges(ref store.StreamRef, former []*v.RowChange, state S) ([]*v.RowChange, error) {
	view := s.app.emitted.latest.Load()
	all := view == nil || view.unsettled[s.typ]
	var changes []*v.RowChange
	for i, l := range s.lists {
		now, err := l(state, ref.ID)
		if err != nil {
			return nil, err
		}
		same := proto.Equal(former[i], now) || former[i] == nil && len(now.GetKeys()) == 0
		if all || !same {
			changes = append(changes, now)
		}
	}
	return changes, nil
}
