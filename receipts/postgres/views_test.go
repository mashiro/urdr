package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/receipts/postgres"
)

func generation(name, id string) urdr.ViewGeneration {
	return urdr.ViewGeneration{View: "list", Name: name, ID: id, Source: "cell", Epoch: "now", Contract: "contract"}
}

func register(t *testing.T, s *postgres.Views, g urdr.ViewGeneration) (stored urdr.ViewGeneration) {
	t.Helper()
	if err := s.Transact(t.Context(), func(tx pgx.Tx) (err error) {
		if _, err = s.Advance(t.Context(), tx, g.Source, g.Epoch, nil); err != nil {
			return err
		}
		stored, err = s.Register(t.Context(), tx, g)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return stored
}

// change locks the authority of the View "list" and saves what fn makes of it.
func change(ctx context.Context, s *postgres.Views, fn func(*urdr.ViewAuthority)) (before urdr.ViewAuthority, err error) {
	err = s.Transact(ctx, func(tx pgx.Tx) (err error) {
		if before, err = s.Lock(ctx, tx, "list"); err != nil {
			return err
		}
		after := before
		fn(&after)
		return s.Save(ctx, tx, "list", after)
	})
	return before, err
}

func publish(t *testing.T, s *postgres.Views, g urdr.ViewGeneration) {
	t.Helper()
	if _, err := change(t.Context(), s, func(a *urdr.ViewAuthority) { a.Public = g.ID }); err != nil {
		t.Fatal(err)
	}
}

func evidence(t *testing.T, s *postgres.Views, view, name string, positions ...string) (e urdr.ViewEvidence) {
	t.Helper()
	if err := s.Snapshot(t.Context(), func(tx pgx.Tx) (err error) {
		e, err = s.Evidence(t.Context(), tx, urdr.ViewGeneration{View: view, Name: name, Source: "cell"}, positions)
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

func TestViewsKeepTheAuthorityOfAView(t *testing.T) {
	t.Parallel()
	pool := open(t, postgres.ViewSchema)
	s := postgres.NewViews(pool)
	read := func() urdr.ViewAuthority {
		t.Helper()
		a, err := change(t.Context(), s, func(*urdr.ViewAuthority) {})
		if err != nil {
			t.Fatal(err)
		}
		if len(a.Retired) == 0 {
			a.Retired = nil
		}
		return a
	}
	// A database that lost its tables can have to abort an operation first.
	if got := read(); !reflect.DeepEqual(got, urdr.ViewAuthority{}) {
		t.Errorf("an unknown View has the authority %+v", got)
	}
	g := register(t, s, generation("v1", "first"))
	if got := read(); !reflect.DeepEqual(got, urdr.ViewAuthority{}) {
		t.Errorf("the registration made the authority %+v", got)
	}
	for _, stage := range []urdr.ViewSwitchStage{urdr.ViewFrozen, urdr.ViewPublished, urdr.ViewAborted} {
		want := urdr.ViewAuthority{Public: g.ID, Retired: []string{"a", "A"}, Erasures: 7, Reconciled: "now",
			Switch: urdr.ViewSwitchRecord{Operation: "change", Number: 3, Stage: stage, From: g.ID, To: "second", Erasures: 6}}
		if _, err := change(t.Context(), s, func(a *urdr.ViewAuthority) { *a = want }); err != nil {
			t.Fatal(err)
		}
		if got := read(); !reflect.DeepEqual(got, want) {
			t.Errorf("stored %+v, want %+v", got, want)
		}
		if got := evidence(t, s, "list", "v2"); got.Public != "v1" || got.Reconciled != "now" {
			t.Errorf("the public generation is %q, reconciled in %q", got.Public, got.Reconciled)
		}
	}
	if err := s.Transact(t.Context(), func(tx pgx.Tx) error { return s.Save(t.Context(), tx, "other", urdr.ViewAuthority{}) }); err == nil {
		t.Error("stored the authority of a View that nobody has locked")
	}
	if _, err := change(t.Context(), s, func(a *urdr.ViewAuthority) { a.Switch.Stage = 9 }); err == nil {
		t.Error("stored an unknown stage")
	}
	// A later record of the same name is not the one that is public.
	if _, err := pool.Exec(t.Context(), `DELETE FROM urdr_view_generations`); err != nil {
		t.Fatal(err)
	}
	register(t, s, generation("v1", "again"))
	if got := evidence(t, s, "list", "v1").Public; got != "" {
		t.Errorf("a new record took the publication of %q", got)
	}
}

// A switch waits for the updates that run, and those that follow it obey it.
func TestViewsWriteOnlyWithAuthority(t *testing.T) {
	t.Parallel()
	pool := open(t, postgres.ViewSchema)
	s := postgres.NewViews(pool)
	first, second, third := register(t, s, generation("v1", "first")), register(t, s, generation("v2", "second")), register(t, s, generation("v3", "third"))
	claim := func(ctx context.Context, g urdr.ViewGeneration, position string) error {
		return s.Transact(ctx, func(tx pgx.Tx) error {
			_, err := s.Claim(ctx, tx, g, []string{position})
			return err
		})
	}
	for name, tc := range map[string]struct {
		a    urdr.ViewAuthority
		want [3]bool
	}{
		"nothing":   {urdr.ViewAuthority{}, [3]bool{true, true, true}},
		"frozen":    {urdr.ViewAuthority{Switch: urdr.ViewSwitchRecord{Stage: urdr.ViewFrozen, From: "first", To: "second"}}, [3]bool{false, false, true}},
		"lost from": {urdr.ViewAuthority{Switch: urdr.ViewSwitchRecord{Stage: urdr.ViewFrozen, To: "second"}}, [3]bool{true, false, true}},
		"published": {urdr.ViewAuthority{Switch: urdr.ViewSwitchRecord{Stage: urdr.ViewPublished, From: "first", To: "second"}}, [3]bool{true, true, true}},
		"aborted":   {urdr.ViewAuthority{Switch: urdr.ViewSwitchRecord{Stage: urdr.ViewAborted, From: "first", To: "second"}}, [3]bool{true, true, true}},
		"retired":   {urdr.ViewAuthority{Retired: []string{"other", "first"}}, [3]bool{false, true, true}},
	} {
		if _, err := change(t.Context(), s, func(a *urdr.ViewAuthority) { *a = tc.a }); err != nil {
			t.Fatal(err)
		}
		for i, g := range []urdr.ViewGeneration{first, second, third} {
			if err := claim(t.Context(), g, name); (err == nil) != tc.want[i] || tc.a.Writable(g.ID) != tc.want[i] {
				t.Errorf("%s: %s writes: %v, Writable = %v; want %v", name, g.Name, err, tc.a.Writable(g.ID), tc.want[i])
			}
		}
	}

	freeze := func(a *urdr.ViewAuthority) {
		*a = urdr.ViewAuthority{Switch: urdr.ViewSwitchRecord{Operation: "o", Number: 1, Stage: urdr.ViewFrozen, From: "first", To: "second"}}
	}
	if _, err := change(t.Context(), s, func(a *urdr.ViewAuthority) { *a = urdr.ViewAuthority{} }); err != nil {
		t.Fatal(err)
	}
	if err := s.Transact(t.Context(), func(tx pgx.Tx) error {
		if _, err := s.Claim(t.Context(), tx, first, []string{"running"}); err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		if _, err := change(ctx, s, freeze); !errors.Is(err, context.DeadlineExceeded) {
			t.Error("the switch did not wait for an update:", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// An update that waits for the switch sees its result, not what was before.
	done := make(chan error, 1)
	if err := s.Transact(t.Context(), func(tx pgx.Tx) error {
		a, err := s.Lock(t.Context(), tx, "list")
		if err != nil {
			return err
		}
		freeze(&a)
		if err := s.Save(t.Context(), tx, "list", a); err != nil {
			return err
		}
		go func() { done <- claim(t.Context(), first, "waiting") }()
		waitForBlocked(t, tx)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err == nil {
		t.Error("an update that waited for the switch wrote to a frozen generation")
	}
	if got := evidence(t, s, "list", "v1", "running", "waiting").Results; len(got) != 1 || got["running"] != urdr.ViewApplied {
		t.Errorf("the results are %v", got)
	}
}

// waitForBlocked returns when another transaction waits for tx.
func waitForBlocked(t *testing.T, tx pgx.Tx) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for blocked := false; !blocked; {
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))`).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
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
	publish(t, s, first)
	if got, err := omit(t.Context(), s, first, "omitted"); err != nil || got != urdr.ViewOmitted {
		t.Fatal(got, err)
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
		"another ID":       {View: "list", Name: "v1", ID: "other", Source: "cell", Epoch: "now", Contract: "contract"},
		"another Cell":     {View: "list", Name: "v1", ID: "first", Source: "other", Epoch: "now", Contract: "contract"},
		"another epoch":    {View: "list", Name: "v1", ID: "first", Source: "cell", Epoch: "before", Contract: "contract"},
		"another contract": {View: "list", Name: "v1", ID: "first", Source: "cell", Epoch: "now", Contract: "other"},
		"another View":     {View: "other", Name: "v1", ID: "first", Source: "cell", Epoch: "now", Contract: "contract"},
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

// A database accepts one epoch of a source. Only a later epoch of the same
// history or the operator changes it.
func TestViewsAcceptOneEpochOfASource(t *testing.T) {
	t.Parallel()
	s := postgres.NewViews(open(t, postgres.ViewSchema))
	advance := func(source, epoch string, past ...string) (got string) {
		t.Helper()
		if err := s.Transact(t.Context(), func(tx pgx.Tx) (err error) {
			got, err = s.Advance(t.Context(), tx, source, epoch, past)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := evidence(t, s, "list", "v1").Epoch; got != "" {
		t.Errorf("an empty database has the epoch %q", got)
	}
	for _, step := range []struct {
		epoch string
		past  []string
		want  string
	}{
		{"first", nil, "first"},
		{"first", nil, "first"},
		{"third", []string{"first", "second"}, "third"},
		{"second", []string{"first"}, "third"},
		{"sibling", []string{"first", "second"}, "third"},
	} {
		if got := advance("cell", step.epoch, step.past...); got != step.want {
			t.Errorf("Advance to %q after %q = %q, want %q", step.epoch, step.past, got, step.want)
		}
	}
	if got := advance("other", "first"); got != "first" {
		t.Errorf("another source has the epoch %q", got)
	}
	if got := evidence(t, s, "list", "v1").Epoch; got != "third" {
		t.Errorf("Evidence has the epoch %q", got)
	}
	if err := s.SetEpoch(t.Context(), "cell", "sibling"); err != nil {
		t.Fatal(err)
	}
	if got := advance("cell", "third", "first", "second"); got != "sibling" {
		t.Errorf("a process undid the operator's choice: %q", got)
	}
	if got := advance("other", "first"); got != "first" {
		t.Errorf("another source moved to %q", got)
	}
	for _, missing := range [][2]string{{"", "first"}, {"cell", ""}} {
		if err := s.SetEpoch(t.Context(), missing[0], missing[1]); err == nil {
			t.Errorf("SetEpoch accepted %q", missing)
		}
	}
}

// A new epoch waits for the updates that run, in every View of the source, and
// locks out later ones.
func TestViewsCloseAnEpochAfterItsUpdates(t *testing.T) {
	t.Parallel()
	for name, move := range map[string]func(context.Context, *postgres.Views) error{
		"Advance": func(ctx context.Context, s *postgres.Views) error {
			return s.Transact(ctx, func(tx pgx.Tx) error {
				_, err := s.Advance(ctx, tx, "cell", "later", []string{"now"})
				return err
			})
		},
		"SetEpoch": func(ctx context.Context, s *postgres.Views) error { return s.SetEpoch(ctx, "cell", "later") },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := postgres.NewViews(open(t, postgres.ViewSchema))
			g := register(t, s, generation("v1", "first"))
			claim := func(tx pgx.Tx, position string) error {
				_, err := s.Claim(t.Context(), tx, g, []string{position})
				return err
			}
			if err := s.Transact(t.Context(), func(tx pgx.Tx) error {
				if err := claim(tx, "a"); err != nil {
					return err
				}
				ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
				defer cancel()
				if err := move(ctx, s); !errors.Is(err, context.DeadlineExceeded) {
					t.Error("the epoch ended during an update:", err)
				}
				// To register again changes nothing and waits for nobody.
				register(t, s, g)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := move(t.Context(), s); err != nil {
				t.Fatal(err)
			}
			if err := s.Transact(t.Context(), func(tx pgx.Tx) error { return claim(tx, "b") }); err == nil {
				t.Error("a transaction of the old epoch went on")
			}
			if got := evidence(t, s, "list", "v1", "b"); got.Epoch != "later" || got.Generation != g || len(got.Results) != 0 {
				t.Errorf("after the move: %+v", got)
			}
		})
	}
}

// The tables of an earlier release do not say in which epoch they were built, or
// which generation may write.
func TestViewSchemaRefusesTablesOfAnEarlierRelease(t *testing.T) {
	t.Parallel()
	for _, old := range []string{
		`CREATE TABLE urdr_view_generations (view text, generation text, id text, source text, contract text)`,
		`CREATE TABLE urdr_views (view text PRIMARY KEY, public_id text NOT NULL)`,
	} {
		pool := open(t, old)
		_, err := pool.Exec(t.Context(), postgres.ViewSchema)
		if err == nil || !strings.Contains(err.Error(), "earlier version") {
			t.Errorf("the schema ran over old tables: %v", err)
		}
		var tables int
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM pg_tables WHERE schemaname = current_schema() AND tablename LIKE 'urdr_view%'`).Scan(&tables); err != nil || tables != 1 {
			t.Errorf("%d tables, %v; want the old one alone", tables, err)
		}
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

func omit(ctx context.Context, s urdr.ViewOmissionStore[pgx.Tx], g urdr.ViewGeneration, position string) (result urdr.ViewResult, err error) {
	err = s.Transact(ctx, func(tx pgx.Tx) (err error) {
		result, err = s.Omit(ctx, tx, g, position)
		return err
	})
	return result, err
}

func TestViewsOmitOnlyInThePublicGeneration(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := open(t, postgres.ViewSchema)
	s := postgres.NewViews(pool)
	first := register(t, s, generation("v1", "first"))
	candidate := register(t, s, generation("v2", "second"))
	reject := func(g urdr.ViewGeneration) {
		t.Helper()
		if _, err := omit(ctx, s, g, "a"); err == nil {
			t.Errorf("omitted for %+v", g)
		}
		if results := evidence(t, s, first.View, first.Name, "a").Results; len(results) != 0 {
			t.Fatalf("failed omission left %v", results)
		}
	}
	reject(first)
	publish(t, s, first)
	reject(candidate)
	wrong := first
	wrong.Contract += "!"
	reject(wrong)
	reject(generation("v2", "first"))
	reject(generation("v1", "other"))
	wrong = first
	wrong.Source = "other"
	reject(wrong)
	wrong = first
	wrong.Epoch = "other"
	reject(wrong)
	// Each of the three records must remain stable through commit.
	if err := s.Transact(ctx, func(tx pgx.Tx) error {
		if _, err := s.Omit(ctx, tx, first, "b"); err != nil {
			return err
		}
		for _, query := range []string{
			"SELECT FROM urdr_views FOR UPDATE NOWAIT",
			"SELECT FROM urdr_view_generations WHERE generation = 'v1' FOR UPDATE NOWAIT",
			"SELECT FROM urdr_view_sources FOR UPDATE NOWAIT",
		} {
			_, err := pool.Exec(ctx, query)
			var lock *pgconn.PgError
			if !errors.As(err, &lock) || lock.Code != "55P03" {
				return fmt.Errorf("%s should have conflicted, got %v", query, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetEpoch(ctx, first.Source, "new"); err != nil {
		t.Fatal(err)
	}
	reject(first)
}

func TestViewsRaceAnOmissionWithAnUpdate(t *testing.T) {
	t.Parallel()
	pool := open(t, postgres.ViewSchema)
	s := postgres.NewViews(pool)
	g := register(t, s, generation("v1", "first"))
	publish(t, s, g)
	for _, test := range []struct {
		name                string
		omitFirst, rollback bool
		want                urdr.ViewResult
	}{
		{"apply", false, false, urdr.ViewApplied},
		{"undo apply", false, true, urdr.ViewOmitted},
		{"omit", true, false, urdr.ViewOmitted},
		{"undo omission", true, true, urdr.ViewApplied},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			pos := test.name
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(context.Background()) }()
			if test.omitFirst {
				if got, err := s.Omit(ctx, tx, g, pos); err != nil || got != urdr.ViewOmitted {
					t.Fatal(got, err)
				}
			} else if fresh, err := s.Claim(ctx, tx, g, []string{pos}); err != nil || len(fresh) != 1 {
				t.Fatal(fresh, err)
			}
			done := make(chan error, 1)
			go func() {
				if !test.omitFirst {
					got, err := omit(ctx, s, g, pos)
					if err == nil && got != test.want {
						err = fmt.Errorf("omission got %v, want %v", got, test.want)
					}
					done <- err
					return
				}
				done <- s.Transact(ctx, func(other pgx.Tx) error {
					fresh, err := s.Claim(ctx, other, g, []string{pos})
					if err == nil && (len(fresh) == 1) != test.rollback {
						return fmt.Errorf("fresh positions %v, rollback %v", fresh, test.rollback)
					}
					return err
				})
			}()
			// Wait for a real conflict on the result key before ending the first transaction.
			for {
				select {
				case err := <-done:
					t.Fatalf("second transaction returned before the first ended: %v", err)
				default:
				}
				var waiting bool
				if err := tx.QueryRow(ctx, `SELECT EXISTS (
                    SELECT FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
                )`).Scan(&waiting); err != nil {
					t.Fatal(err)
				}
				if waiting {
					break
				}
			}
			if test.rollback {
				err = tx.Rollback(ctx)
			} else {
				err = tx.Commit(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if got, err := omit(ctx, s, g, pos); err != nil || got != test.want {
				t.Fatal("retry", got, err)
			}
			if got := evidence(t, s, g.View, g.Name, pos).Results[pos]; got != test.want {
				t.Fatalf("stored %v, want %v", got, test.want)
			}
		})
	}
}

func TestViewsEraseInEveryGeneration(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := postgres.NewViews(open(t, postgres.ViewSchema))
	first := register(t, s, generation("v1", "first"))
	second := register(t, s, generation("v2", "second"))
	claim := func(tx pgx.Tx, g urdr.ViewGeneration, positions ...string) []string {
		t.Helper()
		fresh, err := s.Claim(ctx, tx, g, positions)
		if err != nil {
			t.Fatal(err)
		}
		return fresh
	}
	erase := func(tx pgx.Tx, e urdr.ViewErasure) (names []string, done bool) {
		t.Helper()
		if _, err := s.Lock(ctx, tx, "list"); err != nil {
			t.Fatal(err)
		}
		all, done, err := s.Erase(ctx, tx, "list", e)
		if err != nil {
			t.Fatal(err)
		}
		for _, g := range all {
			names = append(names, g.Name)
		}
		return names, done
	}
	inTx := func(fn func(tx pgx.Tx) error) error { return s.Transact(ctx, fn) }
	want := func(g urdr.ViewGeneration, results map[string]urdr.ViewResult) {
		t.Helper()
		if got := evidence(t, s, "list", g.Name, "a", "b", "c").Results; !reflect.DeepEqual(got, results) {
			t.Errorf("%s has %v, want %v", g.Name, got, results)
		}
	}
	// The first generation has applied both streams, the second one nothing.
	if err := inTx(func(tx pgx.Tx) error { claim(tx, first, "a", "c"); return nil }); err != nil {
		t.Fatal(err)
	}
	before := evidence(t, s, "list", "v1", "a", "b", "c").Results
	gone := urdr.ViewErasure{Operation: "forget", Epoch: "now", Positions: []string{"a", "b"}}

	rolledBack := errors.New("rolled back")
	if err := inTx(func(tx pgx.Tx) error { erase(tx, gone); return rolledBack }); !errors.Is(err, rolledBack) {
		t.Fatal(err)
	}
	want(first, before)

	// An update that comes too late waits for the erasure and then has nothing left.
	late := make(chan []string, 1)
	if err := inTx(func(tx pgx.Tx) error {
		if names, done := erase(tx, gone); done || !slices.Equal(names, []string{"v1", "v2"}) {
			t.Errorf("erased from %q, done %t", names, done)
		}
		go func() {
			var fresh []string
			if err := inTx(func(tx pgx.Tx) (err error) {
				fresh, err = s.Claim(ctx, tx, second, []string{"a", "b", "c"})
				return err
			}); err != nil {
				t.Error("the late update:", err)
			}
			late <- fresh
		}()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if fresh := <-late; !slices.Equal(fresh, []string{"c"}) {
		t.Errorf("the late update may apply %q, want only c", fresh)
	}
	erased := map[string]urdr.ViewResult{"a": urdr.ViewErased, "b": urdr.ViewErased, "c": urdr.ViewApplied}
	want(first, erased)
	want(second, erased)

	for name, again := range map[string]struct {
		urdr.ViewErasure
		done bool
	}{
		"the same operation":      {gone, true},
		"without positions":       {urdr.ViewErasure{Operation: "forget", Epoch: "now"}, true},
		"the ID in another epoch": {urdr.ViewErasure{Operation: "forget", Epoch: "later"}, false},
		"an operation of its own": {urdr.ViewErasure{Operation: "other", Epoch: "now"}, false},
	} {
		if err := inTx(func(tx pgx.Tx) error {
			if names, done := erase(tx, again.ViewErasure); done != again.done || (len(names) == 0) != done {
				t.Errorf("%s: %q, done %t", name, names, done)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	want(first, erased)

	// A generation that came later learns that an omission is void, and gets no
	// evidence about the erased event.
	third := register(t, s, generation("v3", "third"))
	for position, result := range map[string]urdr.ViewResult{"a": urdr.ViewErased, "c": urdr.ViewOmitted} {
		if err := inTx(func(tx pgx.Tx) error {
			got, err := s.RestoreOmission(ctx, tx, third, position)
			if got != result {
				t.Errorf("restoring the omission of %s returns %v, want %v", position, got, result)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	want(third, map[string]urdr.ViewResult{"c": urdr.ViewOmitted})
}
