package urdr_test

import (
	"slices"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// A command on a stream that stores snapshots decides on the state the
// process kept, like one on a stream without: it reads the snapshot and the
// events after it once, and across a new snapshot not at all.
func TestCommandsOnAStreamWithSnapshotsKeepItsState(t *testing.T) {
	t.Parallel()
	tr := newTracedOn(t, sqlTraced)
	tr.accounts.SnapshotEvery(3, "account-v1")
	tr.migrate(t)
	ctx := t.Context()
	under := func(parent sdktrace.ReadOnlySpan) (out []string) {
		for _, s := range tr.spans.Ended() {
			if s.InstrumentationScope().Name == "github.com/exaring/otelpgx" && s.Parent().SpanID() == parent.SpanContext().SpanID() &&
				s.Name() != "pool.acquire" {
				out = append(out, s.Name())
			}
		}
		return out
	}
	const name = "urdr.command urdrtest.v1.DepositRequest"
	// Past two snapshots: the first commands also prepare the statements.
	for i := range 8 {
		before := len(tr.named(name))
		res, err := tr.deposit.Execute(ctx, depositReq("1", 1))
		if err != nil {
			t.Fatal(err)
		}
		if res.State.Balance != int64(i+1) || res.Version != uint64(i+1) {
			t.Fatalf("deposit %d: balance %d at version %d", i+1, res.State.Balance, res.Version)
		}
		if i < 4 {
			continue
		}
		got := under(tr.named(name)[before])
		// The append, with what the inline projection executed.
		want := []string{"batch start"}
		if (i+1)%3 == 0 {
			// The snapshot stored at this version, as one batch.
			want = append(want, "batch start")
		}
		if !slices.Equal(got, want) {
			t.Errorf("deposit %d ran %q, want %q: no read of the state", i+1, got, want)
		}
	}
	// Another process of the application reads the snapshot and what follows.
	other := newFixtureFor(tr.db, tr.another)
	other.accounts.SnapshotEvery(3, "account-v1")
	res, err := other.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil || res.State.Balance != 9 || res.Version != 9 {
		t.Fatalf("another process's deposit = %+v, %v; want balance 9 at version 9", res, err)
	}
	// And this one, whose kept state is behind now, catches up.
	res, err = tr.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil || res.State.Balance != 10 || res.Version != 10 {
		t.Fatalf("the deposit after another process's = %+v, %v; want balance 10 at version 10", res, err)
	}
	if b := tr.balance(t, "1"); b != 10 {
		t.Errorf("balance = %d, want 10", b)
	}
}
