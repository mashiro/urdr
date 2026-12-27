package celltail_test

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/celltail"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/store"
)

// sparseLog is a log of a store that does not exist. Its keys have gaps and
// different lengths, and it has the most shards.
type sparseLog struct {
	logposition.Log
	keys map[int][]string
	// issued tells the keys of the store from others. A client cannot.
	issued func(key string) bool
	// resumed holds the positions of each capture.
	resumed [][]string
	page    func(*v.ReadReplayRequest, *v.ReadReplayResponse_builder)
	cuts    func([]*v.ReplayCut)
}

const farShard = store.MaxShards - 1

func newSparseLog() *sparseLog {
	return &sparseLog{Log: logposition.New("shop", farShard+1, logposition.Started("first")), keys: map[int][]string{
		3:        {"a", "a\x00", "aaaaaaaaaaaaaaaaaaaaaaaa", "b", "zz"},
		farShard: {"\x00", "\xff\xff"},
	}}
}

func at(shard int, key string) string {
	return store.Position{Source: "shop", Epoch: "first", Shard: shard, Key: key}.String()
}

func (l *sparseLog) ReadLatest(_ context.Context, r *v.ReadLatestRequest) (*v.ReadLatestResponse, error) {
	if r.HasPage() {
		return v.ReadLatestResponse_builder{Page: l.read(r.GetPage())}.Build(), nil
	}
	l.resumed = append(l.resumed, r.GetResumePositions())
	for _, pos := range r.GetResumePositions() {
		if p, err := store.ParsePosition(pos); err != nil || l.issued != nil && !l.issued(p.Key) {
			return nil, connect.NewError(connect.CodeInvalidArgument, "not a position of this store")
		}
	}
	var cuts []*v.ReplayCut
	for _, j := range slices.Sorted(maps.Keys(l.keys)) {
		keys := l.keys[j]
		if len(keys) == 0 {
			continue
		}
		cuts = append(cuts, v.ReplayCut_builder{Source: "shop", Shard: int32(j), EndPosition: at(j, keys[len(keys)-1])}.Build())
	}
	if l.cuts != nil {
		l.cuts(cuts)
	}
	return v.ReadLatestResponse_builder{Cuts: cuts}.Build(), nil
}

func (l *sparseLog) read(r *v.ReadReplayRequest) *v.ReadReplayResponse {
	out := &v.ReadReplayResponse_builder{}
	for _, key := range l.keys[int(r.GetShard())] {
		pos := at(int(r.GetShard()), key)
		if r.GetAfterPosition() != "" {
			if cmp, ok := l.ComparePositions(pos, r.GetAfterPosition()); !ok || cmp <= 0 {
				continue
			}
		}
		if len(out.Records) == 2 {
			break
		}
		out.Records = append(out.Records, v.ClusterRecord_builder{StreamType: "cart", StreamId: key, Version: 1, Position: pos}.Build())
		out.NextPosition = pos
	}
	out.Done = out.NextPosition == r.GetEndPosition()
	if l.page != nil {
		l.page(r, out)
	}
	return out.Build()
}

var errEnough = errors.New("enough")

// follow returns n positions after the cursor and the cursor after each.
func follow(t *testing.T, l *sparseLog, cursor string, n int) (positions, cursors []string, err error) {
	t.Helper()
	tail := celltail.New(l)
	if _, err := tail.Open(t.Context(), cursor, 0); err != nil {
		return nil, nil, err
	}
	err = tail.Follow(t.Context(), func(rec store.Record, cursor string) error {
		positions, cursors = append(positions, rec.Position), append(cursors, cursor)
		if at, err := store.ParsePosition(rec.Position); err != nil || at.Shard != rec.Shard || at.Source != rec.Source {
			t.Errorf("record %+v does not agree with its position: %v", rec, err)
		}
		if len(positions) == n {
			return errEnough
		}
		return nil
	})
	if errors.Is(err, errEnough) {
		err = nil
	}
	return positions, cursors, err
}

func TestTailResumesAfterAnySparseKey(t *testing.T) {
	l := newSparseLog()
	first := map[int]string{}
	var want []string
	for _, j := range []int{3, farShard} {
		first[j] = at(j, l.keys[j][0])
		for _, key := range l.keys[j][1:] {
			want = append(want, at(j, key))
		}
	}
	got, cursors, err := follow(t, l, l.Cursor(first), len(want))
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("followed %q, %v; want %q", got, err, want)
	}
	for i, cursor := range cursors[:len(cursors)-1] {
		rest, _, err := follow(t, l, cursor, len(want)-i-1)
		if err != nil || !slices.Equal(rest, want[i+1:]) {
			t.Errorf("after event %d: %q, %v; want %q", i, rest, err, want[i+1:])
		}
	}
}

func TestTailRefusesACursorOutsideTheLog(t *testing.T) {
	l := newSparseLog()
	_, cursors, err := follow(t, l, l.Cursor(map[int]string{3: at(3, "a")}), 1)
	if err != nil {
		t.Fatal(err)
	}
	for name, cursor := range map[string]string{
		"after the last event": l.Cursor(map[int]string{3: at(3, "zzz")}),
		"on an empty shard":    l.Cursor(map[int]string{7: at(7, "a")}),
		"of another source":    logposition.New("store", 9, logposition.Started("first")).Cursor(map[int]string{3: store.Position{Source: "store", Epoch: "first", Shard: 3, Key: "a"}.String()}),
		"cut":                  cursors[0][:len(cursors[0])-2],
		"of an earlier epoch":  logposition.New("shop", farShard+1, logposition.Started("lost")).Cursor(map[int]string{3: store.Position{Source: "shop", Epoch: "lost", Shard: 3, Key: "a"}.String()}),
		"a position":           at(3, "a"),
	} {
		if _, _, err := follow(t, l, cursor, 1); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("cursor %s: %v, want InvalidArgument", name, err)
		}
	}
}

// Without a cursor, a watch starts at the ends of the shards. One that is out
// of place must not get into the cursor.
func TestTailRefusesEndsOutOfPlace(t *testing.T) {
	for name, change := range map[string]func([]*v.ReplayCut){
		"on another shard": func(cuts []*v.ReplayCut) { cuts[0].SetEndPosition(at(4, "zz")) },
		"of another source": func(cuts []*v.ReplayCut) {
			cuts[0].SetEndPosition(store.Position{Source: "store", Epoch: "first", Shard: 3, Key: "zz"}.String())
		},
		"of another epoch": func(cuts []*v.ReplayCut) {
			cuts[0].SetEndPosition(store.Position{Source: "shop", Epoch: "lost", Shard: 3, Key: "zz"}.String())
		},
		"cut":            func(cuts []*v.ReplayCut) { cuts[0].SetEndPosition(at(3, "zz")[:12]) },
		"beyond the log": func(cuts []*v.ReplayCut) { cuts[0].SetShard(farShard + 1) },
		"twice":          func(cuts []*v.ReplayCut) { cuts[1] = cuts[0] },
	} {
		l := newSparseLog()
		l.cuts = change
		tail := celltail.New(l)
		if _, err := tail.Open(t.Context(), "", 0); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Errorf("an end %s: %v, want DataLoss", name, err)
		}
		if got := tail.Cursor(); got != "" {
			t.Errorf("an end %s: the cursor is %q", name, got)
		}
	}
}

// The store must see every position of a cursor before anything is sent, and in
// one call.
func TestTailLetsTheStoreCheckTheWholeCursor(t *testing.T) {
	for name, tc := range map[string]struct {
		key  string
		want connect.Code
	}{
		"on a shard that is read later":   {"\x00\x00", connect.CodeInvalidArgument},
		"issued, on a shard that is read": {"\x00", 0},
	} {
		l := newSparseLog()
		l.issued = func(key string) bool { return key != "\x00\x00" }
		resume := []string{at(3, "a"), at(farShard, tc.key)}
		tail := celltail.New(l)
		_, err := tail.Open(t.Context(), l.Cursor(map[int]string{3: resume[0], farShard: resume[1]}), 0)
		if len(l.resumed) != 1 || !slices.Equal(l.resumed[0], resume) {
			t.Errorf("%s: the store saw %q, want %q once", name, l.resumed, resume)
		}
		if tc.want != 0 {
			if connect.CodeOf(err) != tc.want {
				t.Errorf("%s: %v, want %v", name, err, tc.want)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", name, err)
		}
		var cursor string
		err = tail.Follow(t.Context(), func(_ store.Record, c string) error {
			cursor = c
			return errEnough
		})
		if got, _ := l.DecodeCursor(cursor); !errors.Is(err, errEnough) || got[farShard] != resume[1] {
			t.Errorf("%s: the cursor after an event has %q, %v; want %q", name, got[farShard], err, resume[1])
		}
	}
}

// A Cell that answers with positions which do not go on from the cursor would
// otherwise repeat or skip events without a sign.
func TestTailNoticesPositionsOutOfPlace(t *testing.T) {
	page := func(change func(*v.ReadReplayResponse_builder)) func(*sparseLog) {
		return func(l *sparseLog) {
			// Only the first page is wrong, so nothing later gives it away.
			l.page = func(_ *v.ReadReplayRequest, out *v.ReadReplayResponse_builder) {
				l.page = nil
				change(out)
			}
		}
	}
	record := func(pos string) func(*sparseLog) {
		return page(func(out *v.ReadReplayResponse_builder) { out.Records[len(out.Records)-1].SetPosition(pos) })
	}
	cut := func(pos string) func(*sparseLog) {
		return func(l *sparseLog) { l.cuts = func(cuts []*v.ReplayCut) { cuts[0].SetEndPosition(pos) } }
	}
	for name, damage := range map[string]func(*sparseLog){
		"repeated event":        record(at(3, "a")),
		"earlier event":         record(at(3, "\x00")),
		"event after the end":   record(at(3, "zzz")),
		"event of a shard":      record(at(4, "b")),
		"event of an epoch":     record(store.Position{Source: "shop", Epoch: "lost", Shard: 3, Key: "b"}.String()),
		"event of a source":     record(store.Position{Source: "store", Epoch: "first", Shard: 3, Key: "b"}.String()),
		"cut event":             record(at(3, "b")[:12]),
		"end of another shard":  cut(at(4, "zz")),
		"end of another source": cut(store.Position{Source: "store", Epoch: "first", Shard: 3, Key: "zz"}.String()),
		"next before the page":  page(func(out *v.ReadReplayResponse_builder) { out.NextPosition = at(3, "a") }),
		"next after the end":    page(func(out *v.ReadReplayResponse_builder) { out.NextPosition = at(3, "zzz") }),
		"done before the end":   page(func(out *v.ReadReplayResponse_builder) { out.Done = true }),
		"no next":               page(func(out *v.ReadReplayResponse_builder) { out.Records, out.NextPosition = nil, "" }),
	} {
		l := newSparseLog()
		damage(l)
		tail := celltail.New(l)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		_, err := tail.Open(ctx, l.Cursor(map[int]string{farShard: at(farShard, "\xff\xff")}), 0)
		if err == nil {
			err = tail.Follow(ctx, func(store.Record, string) error { return nil })
		}
		if connect.CodeOf(err) != connect.CodeDataLoss {
			t.Errorf("%s: %v, want DataLoss", name, err)
		}
	}
}

// A log never gets shorter, also when its streams are deleted. A watch
// that waited for more events on a shard without its last one would wait forever.
func TestTailNoticesALostEnd(t *testing.T) {
	const lost = connect.CodeDataLoss
	more := func(l *sparseLog, j int) { l.keys[j] = append(l.keys[j], "\xff\xff\xff") }
	for name, tc := range map[string]struct {
		// change happens once the tail has every event.
		change func(*sparseLog)
		want   connect.Code
	}{
		"of every shard":            {change: func(l *sparseLog) { l.keys = nil }, want: lost},
		"of one shard":              {change: func(l *sparseLog) { delete(l.keys, 3); more(l, farShard) }, want: lost},
		"of a later shard":          {change: func(l *sparseLog) { delete(l.keys, farShard); more(l, 3) }, want: lost},
		"that is empty":             {change: func(l *sparseLog) { l.cuts = func(cuts []*v.ReplayCut) { cuts[1].SetEndPosition("") }; more(l, 3) }, want: lost},
		"by one event":              {change: func(l *sparseLog) { l.keys[farShard] = l.keys[farShard][:1]; more(l, 3) }, want: lost},
		"of no shard":               {change: func(l *sparseLog) { more(l, 3) }},
		"of a shard without events": {change: func(l *sparseLog) { l.keys[5] = nil; more(l, 3) }},
		"but got a new shard":       {change: func(l *sparseLog) { l.keys[5] = []string{"a"} }},
	} {
		l := newSparseLog()
		// The tail starts after the first event of each shard.
		cursor, all := map[int]string{}, 0
		for j, keys := range l.keys {
			cursor[j] = at(j, keys[0])
			all += len(keys) - 1
		}
		tail := celltail.New(l)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		if _, err := tail.Open(ctx, l.Cursor(cursor), 0); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		n := 0
		err := tail.Follow(ctx, func(store.Record, string) error {
			if n++; n == all {
				tc.change(l)
			}
			if n > all {
				return errEnough
			}
			return nil
		})
		if tc.want == 0 {
			if !errors.Is(err, errEnough) {
				t.Errorf("a lost end %s: %v, want the next event", name, err)
			}
			continue
		}
		if connect.CodeOf(err) != tc.want || n != all {
			t.Errorf("a lost end %s: %v after %d events, want %v after %d", name, err, n, tc.want, all)
		}
	}
}

// staleLog is the log in a process that opened it before a restore, or while
// nobody can reach the storage.
type staleLog struct {
	*sparseLog
	err   error
	calls int
}

func (l *staleLog) ReadLatest(ctx context.Context, r *v.ReadLatestRequest) (*v.ReadLatestResponse, error) {
	if l.calls++; l.err != nil {
		return nil, l.err
	}
	return l.sparseLog.ReadLatest(ctx, r)
}

// A cursor of an epoch that the process does not know can be from before a
// restore or from after one. The storage decides, in the call that would open
// the watch.
func TestTailAsksTheStoreAboutAnotherEpoch(t *testing.T) {
	other := func(source string) string {
		p := store.Position{Source: source, Epoch: "second", Shard: 3, Key: "a"}
		return logposition.New(source, farShard+1, logposition.Started("second")).Cursor(map[int]string{3: p.String()})
	}
	unavailable := connect.NewError(connect.CodeUnavailable, "no connection")
	for name, tc := range map[string]struct {
		cursor string
		err    error
		want   func(error) bool
		calls  int
	}{
		"in a current process": {other("shop"), nil, cellatomic.IsCursorRestored, 1},
		"in a stale process":   {other("shop"), cellatomic.Restored(), cellatomic.IsRestored, 1},
		"without the store":    {other("shop"), unavailable, func(err error) bool { return errors.Is(err, unavailable) }, 1},
		// These are wrong in every epoch.
		"of another store": {other("store"), cellatomic.Restored(), func(err error) bool { return connect.CodeOf(err) == connect.CodeInvalidArgument }, 0},
		"that was cut":     {other("shop")[:20], cellatomic.Restored(), func(err error) bool { return connect.CodeOf(err) == connect.CodeInvalidArgument }, 0},
	} {
		l := &staleLog{sparseLog: newSparseLog(), err: tc.err}
		_, err := celltail.New(l).Open(t.Context(), tc.cursor, 0)
		if !tc.want(err) || l.calls != tc.calls {
			t.Errorf("a cursor %s: %v after %d calls, want %d", name, err, l.calls, tc.calls)
		}
	}
	l := &staleLog{sparseLog: newSparseLog()}
	if _, err := celltail.New(l).Open(t.Context(), l.Cursor(map[int]string{3: at(3, "a")}), 0); err != nil || l.calls != 1 {
		t.Errorf("a cursor of the current epoch: %v after %d calls, want 1", err, l.calls)
	}
}
