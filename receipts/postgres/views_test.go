package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/receipts/postgres"
)

func generation(name, id string) urdr.ViewGeneration {
	return urdr.ViewGeneration{View: "list", Name: name, ID: id, Source: "cell", Contract: "contract"}
}

func register(t *testing.T, s *postgres.Views, g urdr.ViewGeneration) (stored urdr.ViewGeneration) {
	t.Helper()
	if err := s.Transact(t.Context(), func(tx pgx.Tx) (err error) {
		stored, err = s.Register(t.Context(), tx, g)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return stored
}

func publish(t *testing.T, s *postgres.Views, g urdr.ViewGeneration) error {
	t.Helper()
	return s.Transact(t.Context(), func(tx pgx.Tx) error { return s.Publish(t.Context(), tx, g) })
}

func evidence(t *testing.T, s *postgres.Views, view, name string, positions ...string) (e urdr.ViewEvidence) {
	t.Helper()
	if err := s.Snapshot(t.Context(), func(tx pgx.Tx) (err error) {
		e, err = s.Evidence(t.Context(), tx, view, name, positions)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return e
}

func TestViewsRegisterOneGenerationForAll(t *testing.T) {
	t.Parallel()
	s := postgres.NewViews(open(t, postgres.ViewSchema))
	if got := evidence(t, s, "list", "v1", "a"); got.Public != "" || got.Generation != (urdr.ViewGeneration{}) {
		t.Fatalf("before the registration: %+v", got)
	}
	var wg sync.WaitGroup
	stored := make([]urdr.ViewGeneration, 8)
	for i := range stored {
		wg.Go(func() { stored[i] = register(t, s, generation("v1", string(rune('a'+i)))) })
	}
	wg.Wait()
	for _, g := range stored {
		if g != stored[0] || g.ID == "" {
			t.Fatalf("registered %+v and %+v", g, stored[0])
		}
	}
	// To be registered is not to be public.
	if got := evidence(t, s, "list", "v1"); got.Public != "" || got.Generation != stored[0] {
		t.Errorf("after the registration: %+v", got)
	}
	if got := evidence(t, s, "list", "v3"); got.Generation != (urdr.ViewGeneration{}) {
		t.Errorf("an unknown one: %+v", got)
	}
	// The script can run again beside the application.
	if err := s.Transact(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), postgres.ViewSchema)
		return err
	}); err != nil {
		t.Error(err)
	}
}

func TestViewsPublishTheFirstGeneration(t *testing.T) {
	t.Parallel()
	pool := open(t, postgres.ViewSchema)
	s := postgres.NewViews(pool)
	if err := publish(t, s, generation("v1", "first")); err == nil {
		t.Error("published a generation that is not registered")
	}
	generations := make([]urdr.ViewGeneration, 4)
	for i := range generations {
		generations[i] = register(t, s, generation(fmt.Sprint("v", i), fmt.Sprint("id", i)))
	}
	other := generations[0]
	other.ID = "other"
	if err := publish(t, s, other); err == nil {
		t.Error("published a generation under another ID")
	}
	if got := evidence(t, s, "list", "v0").Public; got != "" {
		t.Errorf("a refused publication left %q", got)
	}
	var wg sync.WaitGroup
	for range 4 {
		for _, g := range generations {
			wg.Go(func() {
				if err := publish(t, s, g); err != nil {
					t.Error(err)
				}
			})
		}
	}
	wg.Wait()
	first := evidence(t, s, "list", "v0").Public
	if first == "" {
		t.Fatal("nothing is public")
	}
	for _, g := range generations {
		if err := publish(t, s, g); err != nil {
			t.Error(err)
		}
		if got := evidence(t, s, "list", g.Name); got.Public != first || got.Generation != g {
			t.Errorf("%q was public, now %+v", first, got)
		}
	}
	// A later record of the same name is not the one that was published.
	if _, err := pool.Exec(t.Context(), `DELETE FROM urdr_view_generations`); err != nil {
		t.Fatal(err)
	}
	register(t, s, generation(first, "again"))
	if got := evidence(t, s, "list", first).Public; got != "" {
		t.Errorf("a new record took the publication of %q", got)
	}
}

func TestViewsClaimEachPositionOnce(t *testing.T) {
	t.Parallel()
	pool := open(t, postgres.ViewSchema)
	s := postgres.NewViews(pool)
	first, second := register(t, s, generation("v1", "first")), register(t, s, generation("v2", "second"))
	claim := func(g urdr.ViewGeneration, result error, positions ...string) (fresh []string, err error) {
		err = s.Transact(t.Context(), func(tx pgx.Tx) (err error) {
			if fresh, err = s.Claim(t.Context(), tx, g, positions); err != nil {
				return err
			}
			return result
		})
		slices.Sort(fresh)
		return fresh, err
	}
	failed := errors.New("failed")
	if got, err := claim(first, failed, "a"); !errors.Is(err, failed) || !slices.Equal(got, []string{"a"}) {
		t.Fatal(got, err)
	}
	if got := evidence(t, s, "list", "v1", "a").Results; len(got) != 0 {
		t.Errorf("a failed update left the results %v", got)
	}
	if _, err := pool.Exec(t.Context(), `INSERT INTO urdr_view_results VALUES ('list', 'first', 'omitted', 'omitted')`); err != nil {
		t.Fatal(err)
	}
	// Positions can differ in case alone, and an omitted one is never fresh.
	if got, err := claim(first, nil, "a", "A", "omitted"); err != nil || !slices.Equal(got, []string{"A", "a"}) {
		t.Fatal(got, err)
	}
	if got, err := claim(first, nil, "a", "b"); err != nil || !slices.Equal(got, []string{"b"}) {
		t.Fatal(got, err)
	}
	if got, err := claim(second, nil, "a"); err != nil || !slices.Equal(got, []string{"a"}) {
		t.Fatal("another generation shares the evidence:", got, err)
	}
	got := evidence(t, s, "list", "v1", "a", "A", "omitted", "c").Results
	if len(got) != 3 || got["a"] != urdr.ViewApplied || got["A"] != urdr.ViewApplied || got["omitted"] != urdr.ViewOmitted {
		t.Errorf("results = %v", got)
	}
	for name, g := range map[string]urdr.ViewGeneration{
		"another ID":       {View: "list", Name: "v1", ID: "other", Source: "cell", Contract: "contract"},
		"another Cell":     {View: "list", Name: "v1", ID: "first", Source: "other", Contract: "contract"},
		"another contract": {View: "list", Name: "v1", ID: "first", Source: "cell", Contract: "other"},
		"another View":     {View: "other", Name: "v1", ID: "first", Source: "cell", Contract: "contract"},
	} {
		if _, err := claim(g, nil, "z"); err == nil {
			t.Error("claimed for", name)
		}
	}
}

// Whoever changes a generation first waits for the updates that run, and
// locks out later ones.
func TestViewsHoldTheGenerationDuringAnUpdate(t *testing.T) {
	t.Parallel()
	pool := open(t, postgres.ViewSchema)
	s := postgres.NewViews(pool)
	g := register(t, s, generation("v1", "first"))
	freeze := func() error {
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		_, err := pool.Exec(ctx, `UPDATE urdr_view_generations SET contract = 'frozen'`)
		return err
	}
	if err := s.Transact(t.Context(), func(tx pgx.Tx) error {
		if _, err := s.Claim(t.Context(), tx, g, []string{"a"}); err != nil {
			return err
		}
		// Two updates of one generation do not wait for each other.
		if err := s.Transact(t.Context(), func(tx pgx.Tx) error {
			_, err := s.Claim(t.Context(), tx, g, []string{"b"})
			return err
		}); err != nil {
			return err
		}
		if err := freeze(); !errors.Is(err, context.DeadlineExceeded) {
			t.Error("the generation changed during an update:", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := freeze(); err != nil {
		t.Fatal(err)
	}
	if err := s.Transact(t.Context(), func(tx pgx.Tx) error {
		_, err := s.Claim(t.Context(), tx, g, []string{"c"})
		return err
	}); err == nil {
		t.Error("an old worker wrote to a generation that changed")
	}
}

func TestViewsSnapshotIsOnePointInTimeAndReadOnly(t *testing.T) {
	t.Parallel()
	pool := open(t, postgres.ViewSchema+`CREATE TABLE rows (n int)`)
	s := postgres.NewViews(pool)
	if err := s.Snapshot(t.Context(), func(tx pgx.Tx) error {
		count := func() (n int) {
			if err := tx.QueryRow(t.Context(), `SELECT count(*) FROM rows`).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		}
		before := count()
		if _, err := pool.Exec(t.Context(), `INSERT INTO rows VALUES (1)`); err != nil {
			return err
		}
		if after := count(); after != before {
			t.Errorf("the snapshot moved from %d to %d rows", before, after)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Snapshot(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `INSERT INTO rows VALUES (2)`)
		return err
	}); err == nil {
		t.Error("a reader wrote")
	}
	// A broken connection is told apart from a mistake in the function.
	for query, want := range map[string]connect.Code{`SELECT 1 / 0`: connect.CodeUnknown, `SELECT pg_terminate_backend(pg_backend_pid())`: connect.CodeUnavailable} {
		if err := s.Snapshot(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), query)
			return err
		}); connect.CodeOf(err) != want {
			t.Errorf("%s: %v, want the code %v", query, err, want)
		}
	}
}
