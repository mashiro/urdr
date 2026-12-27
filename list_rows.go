package urdr

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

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
	// rules and snapshots are what the state of the stream comes from, and sameAs
	// are the snapshots of releases that make the same rows.
	rules     func() *v.EmissionType
	snapshots func() string
	sameAs    []string
	// kindOf returns what the rows are found by in an index, or "" without it.
	kindOf func(index string) string
	// formers have the versions that this release keeps up for a former one.
	formers []*listRows
	// decides is set when commands decide on the list.
	decides bool
	// running is set once the Cell has had the list for this process, and knows
	// if commands decide on it. Commands and pages then go on with it, whatever
	// other releases do.
	running atomic.Bool
	// failed limits what is logged about the rows for another release.
	failed sync.Once
	// uncompared counts the rows that said nothing about what is claimed of them.
	uncompared atomic.Uint64
	// repairing is set while rows are stored for the next reader.
	repairing atomic.Bool
	// row returns the row of a stream at a version, or the latest one, with the
	// version that it has. A stream without events has none. With as, it is the row
	// that another version of the list has.
	row func(ctx context.Context, id string, version uint64, as *v.ListVersion) (*v.RowChange, uint64, error)
}

// latest asks for the row of a stream as it is now.
const latest = noVersion

// rowsAtOnce limits the streams that one call reads at the same time.
const rowsAtOnce = 32

// rowsOf returns the rows of the streams, for another version of the list if as is
// set.
func (l *listRows) rowsOf(ctx context.Context, streams []*v.OutdatedRow, as *v.ListVersion) ([]*v.StreamRow, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	rows := make([]*v.StreamRow, len(streams))
	free := make(chan struct{}, rowsAtOnce)
	var logged sync.Once // The same function can panic for every stream.
	var wg sync.WaitGroup
	for i, s := range streams {
		free <- struct{}{}
		wg.Go(func() {
			defer func() { <-free }()
			defer func() {
				// The panic of one row must not end the process, as it would here.
				if p := recover(); p != nil {
					logged.Do(func() {
						slog.ErrorContext(ctx, "urdr: the function of a list panicked", "list", l.name, "stream", s.GetStreamId(), "panic", p, "stack", string(debug.Stack()))
					})
					cancel(connect.Errorf(connect.CodeInternal, "the function of the list %q panicked for the stream %q", l.name, s.GetStreamId()))
				}
			}()
			row, version, err := l.row(ctx, s.GetStreamId(), s.GetVersion(), as)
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

// fitting returns how many of the first rows go into one transaction.
func fitting(rows []*v.StreamRow) int {
	values, copies := 0, 0
	for i, r := range rows {
		values += len(r.GetRow().GetIndexes())
		copies += cellatomic.RowCopies(r.GetRow())
		if i > 0 && (values > cellatomic.MaxClaims || copies > cellatomic.MaxRowCopies) {
			return i
		}
	}
	return len(rows)
}

// busy tells whether another attempt can succeed.
func busy(err error) bool {
	code := connect.CodeOf(err)
	return (code == connect.CodeUnavailable || code == connect.CodeAborted) && !emission.IsRefused(err)
}

// store stores rows that are newer than the ones that are there, for another
// version of the list if as is one.
func (l *listRows) store(ctx context.Context, as *v.ListVersion, rows []*v.StreamRow, fill *v.RowFill) (*v.StoreRowsResponse, error) {
	rows = slices.Clone(rows)
	slices.SortFunc(rows, func(a, b *v.StreamRow) int { return cmp.Compare(a.GetStreamId(), b.GetStreamId()) })
	return underContract(ctx, l.app, nil, func() (*v.StoreRowsResponse, error) {
		return l.app.cell.StoreRows(ctx, v.StoreRowsRequest_builder{SourceEpoch: l.app.cell.Epoch(), StreamType: l.typ, List: l.name, Version: l.versionIn(as), Rows: rows, Fill: fill}.Build())
	})
}

// fill makes the rows of all stored events, or waits for the processes that do.
// Commands go on meanwhile. The Cell keeps what is done, so that another call
// goes on there.
func (l *listRows) fill(ctx context.Context) error {
	const attempts = 10
	cursor, failures := "", 0
	for {
		at, err := l.store(ctx, nil, nil, nil)
		if err == nil && at.GetCursor() != cursor {
			cursor, failures = at.GetCursor(), 0
		}
		for err == nil && !at.GetReady() {
			if at, err = l.fillPage(ctx, at.GetCursor()); err == nil {
				cursor, failures = at.GetCursor(), 0
			}
		}
		if err == nil {
			return l.filled(ctx)
		}
		if failures++; !busy(err) || failures == attempts || !remoteRetry(ctx, failures) {
			return err
		}
	}
}

// filled reads the contract again if it said that rows are missing. Commands of
// this process can then make the rows that were compared.
func (l *listRows) filled(ctx context.Context) error {
	view, err := l.app.emissionNow(ctx)
	if err == nil && !l.stored(view.contract).GetReady() {
		_, err = l.app.readEmission(ctx, view)
	}
	if n := l.uncompared.Swap(0); n > 0 {
		slog.WarnContext(ctx, "urdr: rows of a former release were outdated and could not be compared with the ones of this one; a running App compares them later", "list", l.name, "rows", n)
	}
	return err
}

// compareTries limits how often a stream is read that commands keep changing.
const compareTries = 100

// compareClaims compares the rows of streams with the ones that other releases
// have stored, if those come from another state. It returns the streams with
// another row, and an error that tells of them. An outdated row says nothing,
// and nobody may be there who makes it.
func (l *listRows) compareClaims(ctx context.Context, rows []*v.StreamRow) (different []string, wrong, err error) {
	view, err := l.app.emissionNow(ctx)
	if err != nil || len(rows) == 0 {
		return nil, nil, err
	}
	for _, o := range l.claimed(view.contract) {
		ids := make([]string, len(rows))
		for i, r := range rows {
			ids[i] = r.GetStreamId()
		}
		var found []string
		for try := 0; len(ids) > 0; try++ {
			if try == compareTries {
				return nil, nil, connect.Errorf(connect.CodeUnavailable, "commands change the stream %q too fast to compare its row in the list %q", ids[0], l.name)
			}
			made, err := l.rowsOf(ctx, latestOf(ids), o)
			if err != nil {
				return nil, nil, err
			}
			ids = nil
			for len(made) > 0 {
				n := fitting(made)
				out, err := l.compare(ctx, o.GetVersion(), made[:n], nil)
				if emission.IsRefused(err) {
					break // The version has gone.
				}
				if err != nil {
					return nil, nil, err
				}
				found, ids = append(found, out.GetDifferent()...), append(ids, out.GetMoved()...)
				l.uncompared.Add(uint64(out.GetOutdated()))
				made = made[n:]
			}
		}
		different, wrong = append(different, found...), cmp.Or(wrong, l.otherCode(found, o))
	}
	return different, wrong, nil
}

func latestOf(ids []string) []*v.OutdatedRow {
	streams := make([]*v.OutdatedRow, len(ids))
	for i, id := range ids {
		streams[i] = v.OutdatedRow_builder{StreamId: id, Version: latest}.Build()
	}
	return streams
}

// madeAfter makes the rows of a page of streams after cursor, and returns the next
// cursor or nothing. A Cell has its own order of streams, and the cursor is the
// last one in that.
func (l *listRows) madeAfter(ctx context.Context, cursor string, as *v.ListVersion) ([]*v.StreamRow, string, error) {
	page, err := l.app.cell.ListStreams(ctx, v.Inspection_ListStreamsRequest_builder{StreamType: l.typ, AfterId: cursor, Limit: uint32(l.mostOfPage())}.Build())
	if err != nil {
		return nil, "", err
	}
	ids := make([]string, len(page.GetStreams()))
	for i, s := range page.GetStreams() {
		ids[i] = s.GetStreamId()
	}
	rows, err := l.rowsOf(ctx, latestOf(ids), as)
	return rows, page.GetNextId(), err
}

// fillPage stores the rows of the streams after cursor. The page stays undone if
// a row is not what the application says of it, whatever process makes it.
func (l *listRows) fillPage(ctx context.Context, cursor string) (*v.StoreRowsResponse, error) {
	rows, next, err := l.madeAfter(ctx, cursor, nil)
	if err == nil {
		var wrong error
		_, wrong, err = l.compareClaims(ctx, rows)
		err = cmp.Or(err, wrong)
	}
	if err != nil {
		return nil, err
	}
	for {
		n := fitting(rows)
		fill := v.RowFill_builder{Cursor: cursor, NextCursor: next, Done: next == ""}.Build()
		if n < len(rows) {
			fill = v.RowFill_builder{Cursor: cursor, NextCursor: rows[n-1].GetStreamId()}.Build()
		}
		out, err := l.store(ctx, nil, rows[:n], fill)
		if err != nil || out.GetReady() || n == len(rows) || out.GetCursor() != fill.GetNextCursor() {
			return out, err // The page is done, or another process is ahead.
		}
		cursor, rows = fill.GetNextCursor(), rows[n:]
	}
}

// repair stores rows that are outdated. A stream that has changed since stays so,
// but its row is then as new as the one given here. Another release may have
// changed these streams. If its rows are not what this release claims, the own
// ones stay outdated, so that the next process that starts finds that, too. Those
// are in left, and wrong tells of them. The rows are for another version if as is
// one.
func (l *listRows) repair(ctx context.Context, as *v.ListVersion, rows []*v.StreamRow) (left []*v.StreamRow, wrong, err error) {
	var different []string
	if as == nil {
		if different, wrong, err = l.compareClaims(ctx, rows); err != nil {
			return nil, nil, err
		}
	}
	var same []*v.StreamRow
	for _, r := range rows {
		if slices.Contains(different, r.GetStreamId()) {
			left = append(left, r)
		} else {
			same = append(same, r)
		}
	}
	for len(same) > 0 {
		n := fitting(same)
		if _, err := l.store(ctx, as, same[:n], nil); err != nil {
			return nil, nil, err
		}
		same = same[n:]
	}
	return left, wrong, nil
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
		if _, wrong, err := l.repair(ctx, nil, rows); cmp.Or(err, wrong) != nil {
			slog.DebugContext(ctx, "urdr: storing rows for the next reader", "list", l.name, "err", cmp.Or(err, wrong))
		}
	}()
}

// readOnce reads a page with the rows that the caller has to make for it.
func (l *listRows) readOnce(ctx context.Context, req *v.ListRowsRequest, as *v.ListVersion) (*v.ListRowsResponse, []*v.StreamRow, error) {
	out, err := underContract(ctx, l.app, nil, func() (*v.ListRowsResponse, error) { return l.app.cell.ListRows(ctx, req) })
	if err != nil {
		return nil, nil, err
	}
	rows, err := l.rowsOf(ctx, out.GetOutdated(), as)
	return out, rows, err
}

// eachOutdated goes once through the outdated rows that there are now, and
// stores them. A stream that a command changes meanwhile does not hold it up. left
// are those that it leaves outdated, and wrong tells of them (repair).
func (l *listRows) eachOutdated(ctx context.Context, req *v.ListRowsRequest, as *v.ListVersion, out *v.ListRowsResponse, rows []*v.StreamRow) (left []*v.StreamRow, wrong, err error) {
	last := out.GetLastOutdated()
	for {
		different, why, err := l.repair(ctx, as, rows)
		if err != nil {
			return nil, nil, err
		}
		left, wrong = append(left, different...), cmp.Or(wrong, why)
		n := len(out.GetOutdated())
		if n == 0 || !out.GetMoreOutdated() || out.GetOutdated()[n-1].GetStreamId() >= last {
			return left, wrong, nil
		}
		next := proto.CloneOf(req)
		next.SetOutdatedAfter(out.GetOutdated()[n-1].GetStreamId())
		if out, rows, err = l.readOnce(ctx, next, as); err != nil {
			return nil, nil, err
		}
	}
}

// read returns a page with the rows that the caller has to make for it. It
// stores those for the next reader without a wait. When more rows are outdated
// than a response tells, it first stores the ones of the time of the call. The
// page then has every command that returned before, whatever came later.
func (l *listRows) read(ctx context.Context, req *v.ListRowsRequest) (*v.ListRowsResponse, []*v.StreamRow, error) {
	out, rows, err := l.readOnce(ctx, req, nil)
	if err != nil {
		return nil, nil, err
	}
	var left []*v.StreamRow
	if out.GetMoreOutdated() {
		if left, _, err = l.eachOutdated(ctx, req, nil, out, rows); err != nil {
			return nil, nil, err
		}
		settled := proto.CloneOf(req)
		settled.SetSettled(true)
		if out, rows, err = l.readOnce(ctx, settled, nil); err != nil {
			return nil, nil, err
		}
	}
	l.repairLater(ctx, rows)
	made := map[string]bool{}
	for _, r := range rows {
		made[r.GetStreamId()] = true
	}
	for _, r := range left {
		if !made[r.GetStreamId()] { // The later one is as new.
			rows = append(rows, r)
		}
	}
	return out, rows, nil
}

// keep makes all rows that are missing or outdated. It fails with
// FailedPrecondition if another release has other rows than claimed.
func (l *listRows) keep(ctx context.Context) error {
	if err := l.fill(ctx); err != nil {
		return err
	}
	req := v.ListRowsRequest_builder{List: l.name, Version: l.version(), Limit: 1}.Build()
	out, rows, err := l.readOnce(ctx, req, nil)
	if err != nil {
		return err
	}
	_, wrong, err := l.eachOutdated(ctx, req, nil, out, rows)
	return cmp.Or(err, wrong)
}

// settle is keep for a process that starts.
func (l *listRows) settle(ctx context.Context) error {
	const attempts = 10
	for try := 1; ; try++ {
		if err := l.keep(ctx); err == nil || !busy(err) || try == attempts || !remoteRetry(ctx, try) {
			return err
		}
	}
}

// check makes a page of the stored rows once more and compares them. It goes on
// where the last process stopped, so that all of them get their turn. Unless
// now is set, it leaves out a check soon after another one.
func (l *listRows) check(ctx context.Context, now bool) error {
	return l.eachMade(ctx, func(as *v.ListVersion) error {
		at, err := l.compare(ctx, l.versionIn(as), nil, nil)
		if err != nil || !now && time.Since(at.GetCheck().GetCheckedAt().AsTime()) < listCheck {
			return err
		}
		_, different, err := l.checkPage(ctx, at.GetCheck().GetCursor(), as)
		if err != nil {
			return err
		}
		return l.otherCode(different, as)
	})
}

// checkAll compares every row.
func (l *listRows) checkAll(ctx context.Context) error {
	return l.eachMade(ctx, func(as *v.ListVersion) error {
		var different []string
		for cursor := ""; ; {
			next, found, err := l.checkPage(ctx, cursor, as)
			if err != nil {
				return err
			}
			different = append(different, found...)
			if cursor = next; cursor == "" {
				return l.otherCode(different, as)
			}
		}
	})
}

// eachMade calls check for the version of this release, and for those with the
// rows of another state that it makes as well.
func (l *listRows) eachMade(ctx context.Context, check func(as *v.ListVersion) error) error {
	if err := check(nil); err != nil {
		return err
	}
	view, err := l.app.emissionNow(ctx)
	if err != nil {
		return err
	}
	for _, o := range l.claimed(view.contract) {
		if err := check(o); err != nil && !emission.IsRefused(err) { // It can have gone.
			return err
		}
	}
	return nil
}

func (l *listRows) versionIn(as *v.ListVersion) string {
	if as == nil {
		return l.version()
	}
	return as.GetVersion()
}

func (l *listRows) compare(ctx context.Context, version string, rows []*v.StreamRow, page *v.RowFill) (*v.CheckRowsResponse, error) {
	rows = slices.Clone(rows)
	slices.SortFunc(rows, func(a, b *v.StreamRow) int { return cmp.Compare(a.GetStreamId(), b.GetStreamId()) })
	return underContract(ctx, l.app, nil, func() (*v.CheckRowsResponse, error) {
		return l.app.cell.CheckRows(ctx, v.CheckRowsRequest_builder{SourceEpoch: l.app.cell.Epoch(), StreamType: l.typ, List: l.name, Version: version, Rows: rows, Page: page}.Build())
	})
}

// checkPage compares the rows of the streams after cursor.
func (l *listRows) checkPage(ctx context.Context, cursor string, as *v.ListVersion) (next string, different []string, err error) {
	rows, next, err := l.madeAfter(ctx, cursor, as)
	if err != nil {
		return "", nil, err
	}
	for {
		n := fitting(rows)
		page := v.RowFill_builder{Cursor: cursor, NextCursor: next, Done: next == ""}.Build()
		if n < len(rows) {
			page = v.RowFill_builder{Cursor: cursor, NextCursor: rows[n-1].GetStreamId()}.Build()
		}
		out, err := l.compare(ctx, l.versionIn(as), rows[:n], page)
		if err != nil {
			return "", nil, err
		}
		different = append(different, out.GetDifferent()...)
		if n == len(rows) {
			return next, different, nil
		}
		cursor, rows = page.GetNextCursor(), rows[n:]
	}
}

func (l *listRows) otherCode(different []string, as *v.ListVersion) error {
	advice := "change the version with WithListVersion, or let the row depend only on the state"
	if len(l.sameAs) > 0 {
		advice = "if a release with other code has left them, call ops.RetireLists of the release before, and otherwise let the row depend only on the state"
	}
	switch {
	case len(different) == 0:
		return nil
	case as != nil:
		return connect.Errorf(connect.CodeFailedPrecondition, "%d of the rows checked in the list %q are not the ones of the release with the version %q of the state, such as the one of %q, although this release is to make the same: "+
			"run ops.CheckLists of that release to see which one is wrong, and keep the rows as they are until the next release", len(different), l.name, as.GetSnapshots(), different[0])
	}
	return connect.Errorf(connect.CodeFailedPrecondition, "%d of the rows checked in the list %q are not the ones that this release makes, such as the one of %q: "+advice, len(different), l.name, different[0])
}

// listCheck is how often a process looks for rows that no reader has asked for.
// It does so more often while another release changes the streams.
const (
	listCheck      = 15 * time.Second
	listCheckOther = time.Second
)

// keepLists runs until ctx ends. A version that was retired comes back.
func (a *App) keepLists(ctx context.Context) {
	var wg sync.WaitGroup
	defer wg.Wait()
	for _, l := range a.lists {
		wg.Go(func() {
			for ctx.Err() == nil {
				wait := listCheck
				if view := a.emitted.latest.Load(); view != nil && view.unsettled[l.typ] {
					wait = listCheckOther
				}
				if err := l.keep(ctx); connect.CodeOf(err) == connect.CodeFailedPrecondition {
					l.told(ctx, err)
				} else if err != nil && ctx.Err() == nil {
					slog.WarnContext(ctx, "urdr: making the rows of a list", "list", l.name, "err", err)
					if !emission.IsRefused(err) {
						wait = time.Second
					}
				} else if err := l.check(ctx, false); err != nil && ctx.Err() == nil {
					l.told(ctx, err)
				}
				// Processes that started together do not stay together.
				if !engine.Sleep(ctx, wait/2+rand.N(wait)) {
					return
				}
			}
		})
	}
}

// told logs why a check failed.
func (l *listRows) told(ctx context.Context, err error) {
	if connect.CodeOf(err) == connect.CodeFailedPrecondition {
		slog.ErrorContext(ctx, "urdr: a list has rows of other code", "list", l.name, "err", err)
	} else {
		slog.WarnContext(ctx, "urdr: checking the rows of a list", "list", l.name, "err", err)
	}
}

const (
	// listUse is how often a process records which lists it uses.
	listUse = time.Hour
	// listUnused is how long the rows of a former release stay without use.
	listUnused = 24 * time.Hour
)

// useLists records that this release uses its lists, without a wait, and lets
// those go that no release has used for long. Every App does it that sends
// anything to the Cell, because its commands pay for the lists of others.
func (a *App) useLists(ctx context.Context, view *emissionView) {
	last := a.listsUsed.Load()
	// Rows can be left of the last list, so it counts whether there ever was one.
	if view.contract.GetListNumber() == 0 || time.Since(time.Unix(0, last)) < listUse || !a.listsUsed.CompareAndSwap(last, time.Now().UnixNano()) {
		return
	}
	ctx, done, ok := a.enter(context.WithoutCancel(ctx))
	if !ok {
		return
	}
	go func() {
		defer done()
		if err := a.retireLists(ctx, view.declared, listUnused); err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "urdr: recording the use of the lists", "err", err)
			a.listsUsed.Store(time.Now().Add(time.Minute - listUse).UnixNano())
		}
	}()
}

func (a *App) retireLists(ctx context.Context, declared *v.EmissionContract, unusedFor time.Duration) error {
	if view := a.emitted.latest.Load(); view != nil && view.unmade != nil && unusedFor > 0 {
		declared = proto.CloneOf(declared)
		for _, l := range declared.GetLists() {
			// A release that is refused makes no decisions.
			l.SetDecides(l.GetDecides() && a.lists[l.GetList()].running.Load())
		}
	}
	for {
		out, err := a.cell.RetireLists(ctx, v.RetireListsRequest_builder{SourceEpoch: a.cell.Epoch(), Declared: declared, UnusedFor: durationpb.New(unusedFor)}.Build())
		if err != nil || !out.GetMore() {
			return err
		}
	}
}

// prepareLists returns once the lists have the rows of the stored events.
// wrong tells of those that the emission contract does not have, and of those
// that have rows of other code. The rest of the App works without them.
func (a *App) prepareLists(ctx context.Context) (wrong, err error) {
	if err := a.unmadeLists(ctx); err != nil {
		return nil, err
	}
	var problems []error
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
		view, seen := a.emissionNow(ctx)
		if seen != nil {
			return nil, seen
		}
		claims := len(l.claimed(view.contract)) > 0
		if err == nil && claims {
			// Another release may have stored rows since the last process compared them.
			err = l.settle(ctx)
		}
		if err == nil {
			if err := l.check(ctx, true); connect.CodeOf(err) == connect.CodeFailedPrecondition {
				problems = append(problems, err)
			} else if err != nil {
				l.told(ctx, err) // The list is right without that, as far as anybody knows.
			}
			continue
		}
		if connect.CodeOf(err) == connect.CodeInternal && !claims {
			// No attempt can make these rows, and commands need none of them.
			problems = append(problems, fmt.Errorf("making the rows of the list %q: %w", name, err))
			continue
		}
		if !emission.IsRefused(err) {
			return nil, fmt.Errorf("making the rows of the list %q: %w", name, err)
		}
		told := fmt.Errorf("making the rows of the list %q: %w: call App.Migrate before, and ops.CheckEmission tells what else is missing", name, err)
		problems = append(problems, told)
	}
	return errors.Join(problems...), nil
}

// stateFor returns the state after events as a release has it that knows only
// some cases. It gets an event without a case for each of the others. seen has the
// cases before the events. Only a stream with one of the others is read again.
func (s *Stream[S, E]) stateFor(ctx context.Context, ref store.StreamRef, before uint64, seen caseSet, events []store.NewEvent, cases []int32, state S) (was S, err error) {
	missed := func(n int32) bool { return !slices.Contains(cases, n) }
	if !slices.ContainsFunc(seen.withEvents(events), missed) {
		return state, nil
	}
	var all []E
	if kept, ok := s.keptEvents(ref, before); ok {
		all = kept
	} else {
		page, err := s.History(ctx, ref.ID, 0, 0)
		if err != nil {
			return state, err
		}
		for _, e := range page.Events {
			if e.Version <= before {
				all = append(all, e.Event)
			}
		}
	}
	if uint64(len(all)) != before {
		return state, connect.Errorf(connect.CodeAborted, "the history of %s has changed", ref)
	}
	for _, e := range events {
		decoded, err := s.decode(store.Record{Stream: ref, Data: e.Data}) // Apply can have changed the decoded one.
		if err != nil {
			return state, err
		}
		all = append(all, decoded)
	}
	for _, e := range all {
		if f := e.ProtoReflect().WhichOneof(s.oneof); f != nil && missed(int32(f.Number())) {
			e = e.ProtoReflect().Type().New().Interface().(E)
		}
		was = was.Apply(e)
	}
	return was, nil
}

// keptEvents returns the events up to a version if the process keeps them all.
func (s *Stream[S, E]) keptEvents(ref store.StreamRef, version uint64) ([]E, bool) {
	if version == 0 {
		return nil, true
	}
	if !s.cacheable() {
		return nil, false
	}
	kept, ok := s.app.cache.get(ref)
	if !ok || kept.base > 0 || kept.version() < version {
		return nil, false
	}
	events := make([]E, version)
	for i := range events {
		var err error
		if events[i], err = s.decode(store.Record{Stream: ref, Version: uint64(i) + 1, Data: kept.events[i].data, Decoded: kept.events[i].decoded}); err != nil {
			return nil, false
		}
	}
	return events, true
}

// runningLists returns the lists that this process has used.
func (a *App) runningLists() []string {
	var names []string
	for name, l := range a.lists {
		if l.running.Load() {
			names = append(names, name)
		}
	}
	return names
}

// admit returns why this release cannot run beside another one. A list that the
// Cell has had for this process is never refused again.
func (a *App) admit(contract *v.EmissionContract) error {
	var problems []error
	for _, name := range slices.Sorted(maps.Keys(a.lists)) {
		l := a.lists[name]
		if l.running.Load() {
			continue
		}
		if err := l.unmade(contract); err != nil {
			problems = append(problems, err)
		} else if own := l.version(); slices.ContainsFunc(contract.GetLists(), func(o *v.ListVersion) bool {
			return o.GetStreamType() == l.typ && o.GetList() == l.name && o.GetVersion() == own && (o.GetDecides() || !l.decides)
		}) {
			l.running.Store(true)
		}
	}
	if len(problems) == 0 {
		return nil
	}
	return connect.NewError(connect.CodeFailedPrecondition, errors.Join(problems...).Error())
}

// rowFor returns the row that the release of another version makes. Its code is
// not this one, and a panic in it must not fail the command.
func (s *Stream[S, E]) rowFor(ctx context.Context, l streamList[S], ref store.StreamRef, before uint64, seen caseSet, events []store.NewEvent, version *v.ListVersion, state S) (row *v.RowChange, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("making the row of the list %q in the version %q: %v", l.rows.name, version.GetVersion(), p)
		}
	}()
	if state, err = s.stateFor(ctx, ref, before, seen, events, version.GetCases(), state); err != nil {
		return nil, err
	}
	return l.of(version).row(state, ref.ID)
}

// unmadeLists refuses a release that commands of another one could not decide
// beside. A version counts for as long as its rows stay without use.
func (a *App) unmadeLists(ctx context.Context) error {
	view, err := a.emissionNow(ctx)
	if err != nil {
		return err
	}
	if view.unmade != nil {
		if err := a.retireLists(ctx, view.declared, listUnused); err != nil {
			return err
		}
		if view, err = a.readEmission(ctx, view); err != nil {
			return err
		}
	}
	if view.unmade != nil {
		return view.unmade
	}
	// Other processes decide with this whether they can run beside this release.
	if !emission.NewUse(view.contract, view.declared) {
		return nil
	}
	_, err = a.cell.ExtendEmission(ctx, v.ExtendEmissionRequest_builder{SourceEpoch: a.cell.Epoch(), Declared: view.declared, RunningLists: a.runningLists()}.Build())
	if err != nil && !emission.IsClosed(err) {
		return err // When it is closed, another process has recorded the same.
	}
	if view, err = a.readEmission(ctx, view); err != nil {
		return err
	}
	return view.unmade
}

// PrepareLists implements operator.App.
func (a appOperator) PrepareLists(ctx context.Context) error {
	wrong, err := a.prepareLists(ctx)
	if err != nil {
		return undecided(err)
	}
	if wrong != nil {
		return connect.NewError(connect.CodeFailedPrecondition, wrong.Error())
	}
	return nil
}

// CheckLists implements operator.App.
func (a appOperator) CheckLists(ctx context.Context) error {
	var problems []error
	for _, name := range slices.Sorted(maps.Keys(a.lists)) {
		err := a.lists[name].checkAll(ctx)
		if connect.CodeOf(err) == connect.CodeFailedPrecondition {
			problems = append(problems, err)
		} else if err != nil {
			return undecided(err)
		}
	}
	if len(problems) > 0 {
		return connect.NewError(connect.CodeFailedPrecondition, errors.Join(problems...).Error())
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
	if err := a.retireLists(ctx, declared, 0); err != nil {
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
		if row, err := l.row(state, ref.ID); err == nil && len(row.GetKeys()) > 0 {
			rows[i] = row
		}
	}
	return rows
}

// streamList makes the row of a stream in a List, and in its former versions.
type streamList[S any] struct {
	rows    *listRows
	none    func() *v.RowChange
	row     func(state S, id string) (*v.RowChange, error)
	formers []streamList[S]
}

// of returns what makes the rows of another version, which this release has the
// functions of (emission.HasFunctions).
func (l streamList[S]) of(version *v.ListVersion) streamList[S] {
	if version == nil {
		return l
	}
	shape := emission.ListShape(version.GetVersion())
	i := slices.IndexFunc(l.formers, func(m streamList[S]) bool { return emission.ListShape(m.rows.version()) == shape })
	by := l
	if i >= 0 && emission.ListShape(l.rows.version()) != shape {
		by = l.formers[i]
	}
	named := func(row *v.RowChange) *v.RowChange {
		row.SetVersion(version.GetVersion())
		return row
	}
	return streamList[S]{rows: l.rows, none: func() *v.RowChange { return named(by.none()) }, row: func(state S, id string) (*v.RowChange, error) {
		row, err := by.row(state, id)
		if err != nil {
			return nil, err
		}
		return named(row), nil
	}}
}

// rowChanges returns the rows of a command for the lists of a stream. While the
// Cell knows only the lists of this release, it leaves out a row that stays as
// it is. Otherwise it also has the rows of the other versions that this release
// can make.
func (s *Stream[S, E]) rowChanges(ctx context.Context, ref store.StreamRef, before uint64, seen caseSet, events []store.NewEvent, former []*v.RowChange, state S) ([]*v.RowChange, error) {
	if len(s.lists) == 0 {
		return nil, nil
	}
	// The command needs the contract anyway. Without it, it tries again later.
	view, err := s.app.emissionNow(ctx)
	unknown := err != nil
	all := unknown || view.unsettled[s.typ]
	var changes []*v.RowChange
	for i, l := range s.lists {
		now, err := l.row(state, ref.ID)
		if err != nil {
			return nil, err
		}
		same := cellatomic.SameRow(former[i], now)
		if all || !same {
			changes = append(changes, now)
		}
		if unknown || !all {
			continue
		}
		for _, version := range l.rows.otherVersions(view.contract, false) {
			if row, err := s.rowFor(ctx, l, ref, before, seen, events, version, state); err == nil {
				changes = append(changes, row)
			} else { // The Cell records that the row is outdated.
				l.rows.failed.Do(func() {
					slog.WarnContext(ctx, "urdr: commands leave rows for another release outdated", "err", err)
				})
			}
		}
	}
	return changes, nil
}
