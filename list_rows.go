package urdr

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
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
	// row returns the row of a stream at a version, or the latest one, with the
	// version that it has. A stream without events has none.
	row func(ctx context.Context, id string, version uint64) (*v.RowChange, uint64, error)
}

// latest asks for the row of a stream as it is now.
const latest = noVersion

// rowsAtOnce limits the streams that one call reads at the same time.
const rowsAtOnce = 32

// rowsOf returns the rows of the streams in the order of their IDs.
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
	slices.SortFunc(rows, func(a, b *v.StreamRow) int { return cmp.Compare(a.GetStreamId(), b.GetStreamId()) })
	return rows, nil
}

// parts cuts rows into what one transaction takes.
func parts(rows []*v.StreamRow) [][]*v.StreamRow {
	var out [][]*v.StreamRow
	start, values, copies := 0, 0, 0
	for i, r := range rows {
		n, size := len(r.GetRow().GetIndexes()), cellatomic.RowCopies(r.GetRow())
		if i > start && (values+n > cellatomic.MaxClaims || copies+size > cellatomic.MaxRowCopies) {
			out = append(out, rows[start:i])
			start, values, copies = i, 0, 0
		}
		values, copies = values+n, copies+size
	}
	if start < len(rows) {
		out = append(out, rows[start:])
	}
	return out
}

func (l *listRows) store(ctx context.Context, rows []*v.StreamRow, fill *v.RowFill) (*v.StoreRowsResponse, error) {
	return underContract(ctx, l.app, nil, func() (*v.StoreRowsResponse, error) {
		return l.app.cell.StoreRows(ctx, v.StoreRowsRequest_builder{SourceEpoch: l.app.cell.Epoch(), StreamType: l.typ, List: l.name, Version: l.version(), Rows: rows, Fill: fill}.Build())
	})
}

// fill makes the rows of all stored events, or waits for the processes that do.
// Commands go on meanwhile.
func (l *listRows) fill(ctx context.Context) error {
	at, err := l.store(ctx, nil, nil)
	for err == nil && !at.GetReady() {
		at, err = l.fillPage(ctx, at.GetCursor())
	}
	return err
}

func (l *listRows) fillPage(ctx context.Context, cursor string) (*v.StoreRowsResponse, error) {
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
	all := parts(rows)
	if len(all) == 0 {
		all = append(all, nil)
	}
	var out *v.StoreRowsResponse
	for i, part := range all {
		fill := v.RowFill_builder{Cursor: cursor}.Build()
		if i < len(all)-1 {
			fill.SetNextCursor(part[len(part)-1].GetStreamId())
		} else {
			fill.SetNextCursor(page.GetNextId())
			fill.SetDone(page.GetNextId() == "")
		}
		if out, err = l.store(ctx, part, fill); err != nil || out.GetReady() || out.GetCursor() != fill.GetNextCursor() {
			return out, err // Another process is ahead.
		}
		cursor = fill.GetNextCursor()
	}
	return out, nil
}

// repair stores rows that are outdated. A stream that has changed since stays so.
func (l *listRows) repair(ctx context.Context, rows []*v.StreamRow) error {
	for _, part := range parts(rows) {
		if _, err := l.store(ctx, part, nil); err != nil {
			return err
		}
	}
	return nil
}

// read reads a page with the rows that the caller has to make for it. It stores
// them for the next reader.
func (l *listRows) read(ctx context.Context, req *v.ListRowsRequest) (*v.ListRowsResponse, []*v.StreamRow, error) {
	for {
		out, err := underContract(ctx, l.app, nil, func() (*v.ListRowsResponse, error) { return l.app.cell.ListRows(ctx, req) })
		if err != nil || len(out.GetOutdated()) == 0 {
			return out, nil, err
		}
		rows, err := l.rowsOf(ctx, out.GetOutdated())
		if err != nil {
			return nil, nil, err
		}
		err = l.repair(ctx, rows)
		if !out.GetMoreOutdated() {
			// The page is right without that. The next reader makes the rows again.
			return out, rows, ctx.Err()
		}
		if err != nil {
			return nil, nil, err
		}
	}
}

// keep makes all rows that are missing or outdated.
func (l *listRows) keep(ctx context.Context) error {
	if err := l.fill(ctx); err != nil {
		return err
	}
	_, _, err := l.read(ctx, v.ListRowsRequest_builder{List: l.name, Version: l.version(), Limit: 1}.Build())
	return err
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
					wait = time.Second
				}
				if !engine.Sleep(ctx, wait) {
					return
				}
			}
		})
	}
}

// prepareLists returns once every list has the rows of the stored events.
func (a *App) prepareLists(ctx context.Context) error {
	for _, name := range slices.Sorted(maps.Keys(a.lists)) {
		l := a.lists[name]
		for attempt := 1; ; attempt++ {
			err := l.fill(ctx)
			if err == nil {
				break
			}
			// The Cell keeps what is done, so that the next attempt goes on there.
			if code := connect.CodeOf(err); attempt == 10 || code != connect.CodeUnavailable && code != connect.CodeAborted || !remoteRetry(ctx, attempt) {
				return errors.Join(connect.Errorf(connect.CodeOf(err), "making the rows of the list %q", name), err)
			}
		}
	}
	return nil
}

// PrepareLists implements operator.App.
func (a appOperator) PrepareLists(ctx context.Context) error { return undecided(a.prepareLists(ctx)) }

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

// rowChanges returns the rows of a command for the lists of a stream. While the
// Cell knows only the lists of this release, it leaves out a row that stays as
// it is. A stream without events has none.
func (s *Stream[S, E]) rowChanges(ref store.StreamRef, before uint64, former, state S) ([]*v.RowChange, error) {
	view := s.app.emitted.latest.Load()
	all := view == nil || view.unsettled[s.typ]
	var changes []*v.RowChange
	for _, l := range s.lists {
		now, err := l(state, ref.ID)
		if err != nil {
			return nil, err
		}
		if !all {
			was := v.RowChange_builder{List: now.GetList(), Version: now.GetVersion(), Indexes: now.GetIndexes()}.Build()
			if before > 0 {
				// A former row that would be refused today is not there.
				if row, err := l(former, ref.ID); err == nil {
					was = row
				}
			}
			if proto.Equal(was, now) {
				continue
			}
		}
		changes = append(changes, now)
	}
	return changes, nil
}
