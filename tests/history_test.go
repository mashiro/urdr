package urdr_test

import (
	"bytes"
	"context"
	"math"
	"testing"

	"connectrpc.com/connect/v2"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/mashiro/urdr/store"
)

func TestHistoryReadsAStreamsEvents(t *testing.T) { accountApps(t, testHistoryReadsAStreamsEvents) }

func testHistoryReadsAStreamsEvents(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	for _, amount := range []int64{1, 2, 3} {
		if _, err := f.deposit.Execute(ctx, depositReq("1", amount)); err != nil {
			t.Fatal(err)
		}
	}

	all, err := f.accounts.History(ctx, "1", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(all.Events) != 3 || all.Events[2].Version != 3 || all.Events[2].Event.GetDeposited().GetAmount() != 3 ||
		all.Events[2].Metadata.Command != "urdrtest.v1.DepositRequest" || all.More || all.Next != 3 {
		t.Fatalf("history = %+v", all)
	}
	page, err := f.accounts.History(ctx, "1", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Events) != 1 || page.Events[0].Version != 2 || !page.More || page.Next != 2 {
		t.Errorf("the page after version 1 = %+v, want version 2 alone, with more to come", page)
	}
	page, err = f.accounts.History(ctx, "1", page.Next, 1)
	if err != nil || len(page.Events) != 1 || page.Events[0].Version != 3 || page.More || page.Next != 3 {
		t.Errorf("the last page = %+v, %v; want version 3 alone, with no more", page, err)
	}
	// An exactly full page knows that nothing follows.
	page, err = f.accounts.History(ctx, "1", 0, 3)
	if err != nil || len(page.Events) != 3 || page.More {
		t.Errorf("a full page = %+v, %v; want 3 events, with no more", page, err)
	}
	// Past the end, Next stays where it was, to find later events.
	page, err = f.accounts.History(ctx, "1", 3, 2)
	if err != nil || len(page.Events) != 0 || page.More || page.Next != 3 {
		t.Errorf("the page after the end = %+v, %v; want none, next 3", page, err)
	}
	// ...and finds them with that Next once they are appended.
	if _, err := f.deposit.Execute(ctx, depositReq("1", 4)); err != nil {
		t.Fatal(err)
	}
	page, err = f.accounts.History(ctx, "1", page.Next, 2)
	if err != nil || len(page.Events) != 1 || page.Events[0].Version != 4 || page.More || page.Next != 4 {
		t.Errorf("the page appended since = %+v, %v; want version 4 alone", page, err)
	}
	// A limit of 0 or less, or one too large to read past, reads them all.
	for _, limit := range []int{-1, math.MaxInt} {
		page, err = f.accounts.History(ctx, "1", 0, limit)
		if err != nil || len(page.Events) != 4 || page.More || page.Next != 4 {
			t.Errorf("limit %d: %+v, %v; want all 4 events", limit, page, err)
		}
	}
	none, err := f.accounts.History(ctx, "2", 0, 0)
	if err != nil || len(none.Events) != 0 || none.More || none.Next != 0 {
		t.Errorf("an empty stream's history = %+v, %v", none, err)
	}
}

func TestStateAtBuildsAPastState(t *testing.T) { accountApps(t, testStateAtBuildsAPastState) }

func testStateAtBuildsAPastState(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.accounts.SnapshotEvery(2, "account-v1")
	f.migrate(t)
	for _, amount := range []int64{1, 2, 3} {
		if _, err := f.deposit.Execute(ctx, depositReq("1", amount)); err != nil {
			t.Fatal(err)
		}
	}

	past, at, err := f.accounts.StateAt(ctx, "1", 1)
	if err != nil || past.Balance != 1 || at != 1 {
		t.Errorf("state at 1 = %+v at %d, %v; want a balance of 1", past, at, err)
	}
	now, at, err := f.accounts.StateAt(ctx, "1", 0)
	if err != nil || now.Balance != 6 || at != 3 {
		t.Errorf("current state = %+v at %d, %v; want a balance of 6 at 3", now, at, err)
	}
	_, _, err = f.accounts.StateAt(ctx, "1", 4)
	wantCode(t, err, connect.CodeNotFound)
}

func TestHistoryBeforePagesNewestFirstWhileNewEventsArrive(t *testing.T) {
	accountApps(t, testHistoryBeforePagesNewestFirstWhileNewEventsArrive)
}

func testHistoryBeforePagesNewestFirstWhileNewEventsArrive(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	ctx := t.Context()
	for i := int64(1); i <= 7; i++ {
		if _, err := f.deposit.Execute(ctx, depositReq("1", i)); err != nil {
			t.Fatal(err)
		}
	}
	page, err := f.accounts.HistoryBefore(ctx, "1", 0, 3)
	if err != nil || len(page.Events) != 3 || page.Events[0].Version != 7 || page.Events[2].Version != 5 || !page.More || page.Next != 5 {
		t.Fatalf("latest: %+v %v", page, err)
	}
	if page.Events[0].Event.GetDeposited().GetAmount() != 7 || page.Events[0].Metadata.Command != "urdrtest.v1.DepositRequest" {
		t.Fatal("event or metadata lost")
	}
	if _, err := f.deposit.Execute(ctx, depositReq("1", 8)); err != nil {
		t.Fatal(err)
	}
	page, err = f.accounts.HistoryBefore(ctx, "1", page.Next, 3)
	if err != nil || len(page.Events) != 3 || page.Events[0].Version != 4 || page.Events[2].Version != 2 || !page.More || page.Next != 2 {
		t.Fatalf("older: %+v %v", page, err)
	}
	page, err = f.accounts.HistoryBefore(ctx, "1", page.Next, 3)
	if err != nil || len(page.Events) != 1 || page.Events[0].Version != 1 || page.More || page.Next != 1 {
		t.Fatalf("oldest: %+v %v", page, err)
	}
	page, err = f.accounts.HistoryBefore(ctx, "1", 4, 3)
	if err != nil || len(page.Events) != 3 || page.More {
		t.Fatalf("an exactly full oldest page: %+v %v; want no more", page, err)
	}
	page, err = f.accounts.HistoryBefore(ctx, "1", 1, 3)
	if err != nil || len(page.Events) != 0 || page.More || page.Next != 1 {
		t.Fatalf("before first: %+v %v", page, err)
	}
	page, err = f.accounts.HistoryBefore(ctx, "missing", 0, 3)
	if err != nil || len(page.Events) != 0 || page.More || page.Next != 0 {
		t.Fatalf("missing: %+v %v", page, err)
	}
	_, err = f.accounts.HistoryBefore(ctx, "1", math.MaxUint64, 3)
	wantCode(t, err, connect.CodeInvalidArgument)
	for _, limit := range []int{0, -1} {
		_, err = f.accounts.HistoryBefore(ctx, "1", 0, limit)
		wantCode(t, err, connect.CodeInvalidArgument)
	}
}

func TestHistoryTakesVersionsAbove32Bits(t *testing.T) {
	accountApps(t, testHistoryTakesVersionsAbove32Bits)
}

func testHistoryTakesVersionsAbove32Bits(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	f.accounts.SnapshotEvery(1, "account-v1")
	f.migrate(t)
	ctx := t.Context()
	if _, err := f.deposit.Execute(ctx, depositReq("1", 1)); err != nil {
		t.Fatal(err)
	}
	const above = math.MaxInt32 + 1
	page, err := f.accounts.HistoryBefore(ctx, "1", above, 3)
	if err != nil || len(page.Events) != 1 || page.Events[0].Version != 1 || page.More || page.Next != 1 {
		t.Fatalf("before %d: %v %v", uint64(above), page, err)
	}
	_, _, err = f.accounts.StateAt(ctx, "1", above)
	wantCode(t, err, connect.CodeNotFound)
	// No stored version exceeds math.MaxInt64, so nothing comes after it.
	for _, after := range []uint64{math.MaxInt64, math.MaxInt64 + 1, math.MaxUint64} {
		page, err := f.accounts.History(ctx, "1", after, 2)
		if err != nil || len(page.Events) != 0 || page.More {
			t.Errorf("after %d: %v %v", after, page, err)
		}
	}
}

func TestLoadingDataOnlyReadsTheVersionsAndData(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	for _, amount := range []int64{1, 2, 3} {
		if _, err := f.deposit.Execute(ctx, depositReq("1", amount)); err != nil {
			t.Fatal(err)
		}
	}
	st := f.another()
	ref := store.StreamRef{Type: "account", ID: "1"}
	all, err := store.Collect(st.Load(ctx, ref, store.Range{After: 1}))
	if err != nil {
		t.Fatal(err)
	}
	bare, err := store.Collect(st.Load(ctx, ref, store.Range{After: 1, DataOnly: true}))
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 2 || len(bare) != 2 {
		t.Fatalf("loaded %d and %d events, want 2 each", len(all), len(bare))
	}
	for i, r := range bare {
		if r.Stream != ref || r.Version != all[i].Version || !bytes.Equal(r.Data, all[i].Data) ||
			r.Metadata != (store.Metadata{}) || r.TraceContext != "" || !r.RecordedAt.IsZero() {
			t.Errorf("data-only record %d = %+v, want only version/data without metadata or RecordedAt", i, r)
		}
	}
}

func TestLoadingStopsReadingWhenTheLoopEnds(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	for _, amount := range []int64{1, 2, 3} {
		if _, err := f.deposit.Execute(ctx, depositReq("1", amount)); err != nil {
			t.Fatal(err)
		}
	}
	st := f.another()
	ref := store.StreamRef{Type: "account", ID: "1"}
	// More loops than the pool has connections: one not given back when
	// its loop breaks would leave the last ones waiting for a connection.
	for i := range 20 {
		var versions []uint64
		for r, err := range st.Load(ctx, ref, store.Range{}) {
			if err != nil {
				t.Fatalf("loop %d: %v", i, err)
			}
			versions = append(versions, r.Version)
			break
		}
		if len(versions) != 1 || versions[0] != 1 {
			t.Fatalf("loop %d read versions %v, want 1 alone", i, versions)
		}
	}
	// A failure is the last pair.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	n := 0
	for r, err := range st.Load(canceled, ref, store.Range{}) {
		n++
		if err == nil || r.Version != 0 {
			t.Errorf("pair %d = %+v, %v; want a zero record and the failure", n, r, err)
		}
	}
	if n != 1 {
		t.Errorf("a canceled load gave %d pairs, want 1", n)
	}
}

// The state at a version the process keeps the stream's events of is built
// from them: the events up to a version do not change. The latest state,
// and a version beyond the events kept, are read.
func TestTheStateAtAVersionTheProcessKeepsIsNotRead(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	tr := newTracedOn(t, sqlTraced)
	tr.migrate(t)
	for _, amount := range []int64{1, 2, 3} {
		if _, err := tr.deposit.Execute(ctx, depositReq("1", amount)); err != nil {
			t.Fatal(err)
		}
	}
	// stateAt is StateAt and the number of its database calls.
	stateAt := func(version uint64) (Account, uint64, int, error) {
		ctx, span := tr.tracer.Start(ctx, "read")
		state, at, err := tr.accounts.StateAt(ctx, "1", version)
		span.End()
		return state, at, len(statementsUnder(tr, span.(sdktrace.ReadOnlySpan))), err
	}
	for version, balance := range map[uint64]int64{1: 1, 2: 3, 3: 6} {
		state, at, calls, err := stateAt(version)
		if err != nil || state.Balance != balance || at != version {
			t.Errorf("state at %d = %+v at %d, %v; want a balance of %d", version, state, at, err, balance)
		}
		if calls != 0 {
			t.Errorf("the state at %d cost %d database calls, want none", version, calls)
		}
	}
	// Another process appends: the version is beyond what this one keeps.
	other := newFixtureFor(tr.db, tr.another)
	if _, err := other.deposit.Execute(ctx, depositReq("1", 4)); err != nil {
		t.Fatal(err)
	}
	for _, version := range []uint64{4, 0} {
		state, at, calls, err := stateAt(version)
		if err != nil || state.Balance != 10 || at != 4 || calls != 1 {
			t.Errorf("state at %d = %+v at %d, %v in %d database calls; want a balance of 10 at 4, read in one", version, state, at, err, calls)
		}
	}
	_, _, _, err := stateAt(5)
	wantCode(t, err, connect.CodeNotFound)
}
