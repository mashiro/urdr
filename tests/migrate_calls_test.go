package urdr_test

import (
	"context"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// A process that starts on a migrated database finds it migrated in one
// database call and seeds all its reactors together.
func TestRunSeedsTheReactorsItRunsTogether(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	tr := newTraced(t)
	var reactors []*urdr.Reactor
	for _, name := range []string{"maila", "mailb", "mailc"} {
		r := urdr.NewReactor(tr.app, name)
		urdr.React(r, tr.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error { return nil })
		reactors = append(reactors, r)
	}
	// The schema alone: the application's Migrate would seed them all.
	if err := tr.another().Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, tr.app, urdr.Except(reactors[1]))
	if _, err := tr.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	// Each of the two has reacted, so each has asked for the seeding.
	for _, name := range []string{"urdr.react maila", "urdr.react mailc"} {
		tr.span(t, name)
	}
	seeds := tr.named("urdr.seed")
	if len(seeds) != 1 || !isRoot(seeds[0]) {
		t.Fatalf("%d urdr.seed spans, want one trace of its own", len(seeds))
	}
	if got := attr(seeds[0], "urdr.reactors").AsStringSlice(); !slices.Equal(got, []string{"maila", "mailc"}) {
		t.Errorf("urdr.seed's reactors = %v, want those Run runs", got)
	}
	rows, err := tr.db.Query(ctx, `SELECT DISTINCT name FROM urdr_followers ORDER BY name`)
	if err != nil {
		t.Fatal(err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || !slices.Equal(names, []string{"maila", "mailc"}) {
		t.Errorf("the reactors with positions = %v, %v; want those Run runs", names, err)
	}
}
