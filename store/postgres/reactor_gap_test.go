package postgres_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// A reactor passes the sequences of a deleted stream: its position is behind
// them, and the events after them do not follow it.
func TestAReactorPassesTheSequencesOfADeletedStream(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := postgres.New(postgrestest.Pool(t))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	// Two streams on one shard.
	gone := store.StreamRef{Type: "cart", ID: "0"}
	var kept store.StreamRef
	for i := 1; ; i++ {
		kept = store.StreamRef{Type: "cart", ID: fmt.Sprint(i)}
		if store.Shard(kept, 64) == store.Shard(gone, 64) {
			break
		}
	}
	shard := store.Shard(gone, 64)
	for _, ref := range []store.StreamRef{gone, kept} {
		if _, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Events: []store.NewEvent{{Case: "added", Data: []byte("x")}}}}}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Delete(ctx, gone, nil); err != nil {
		t.Fatal(err)
	}
	var reacted []store.StreamRef
	react := func(_ context.Context, recs []store.Record) (int, func(context.Context, store.Tx) error, error) {
		for _, r := range recs {
			reacted = append(reacted, r.Stream)
		}
		return len(recs), nil, nil
	}
	read, done, _, err := s.ReactShard(ctx, "mailer", shard, 10, react)
	if err != nil || read != 1 || done != 1 {
		t.Fatalf("the first round read %d and finished %d, %v; want 1 and 1", read, done, err)
	}
	if read, _, _, err := s.ReactShard(ctx, "mailer", shard, 10, react); err != nil || read != 0 {
		t.Errorf("the second round read %d, %v; want nothing left", read, err)
	}
	if len(reacted) != 1 || reacted[0] != kept {
		t.Errorf("reacted to %v, want the kept stream's event once", reacted)
	}
}

// A snapshot saved after its stream was deleted is not kept: a command that
// was deciding when the stream was deleted saves one late.
func TestASnapshotOfADeletedStreamIsNotKept(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	ref := store.StreamRef{Type: "cart", ID: "1"}
	if _, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Events: []store.NewEvent{{Case: "added", Data: []byte("x")}}}}}, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(ctx, ref, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSnapshot(ctx, ref, "v1", store.Snapshot{Version: 1, Data: []byte("state")}); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM urdr_snapshots`).Scan(&n); err != nil || n != 0 {
		t.Errorf("%d snapshots of the deleted stream are kept, %v; want none", n, err)
	}
}

// A view's active version does not go back: an application at an older
// version that finishes its rebuild after a newer one activated leaves the
// newer one active.
func TestAViewsActiveVersionDoesNotGoBack(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := postgres.New(postgrestest.Pool(t))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	for _, v := range []int64{3, 2} {
		if err := s.ActivateView(ctx, "summary", v); err != nil {
			t.Fatal(err)
		}
	}
	if active, ok, err := s.ActiveViewVersion(ctx, "summary"); err != nil || !ok || active != 3 {
		t.Errorf("active version = %d, %v, %v; want 3", active, ok, err)
	}
}
