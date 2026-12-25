package postgres_test

import (
	"context"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// English ICU sorts "a" before "B" even on a server initialized with --locale=C.
func englishPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	admin := postgrestest.Pool(t)
	cfg := admin.Config()
	name := cfg.ConnConfig.Database + "_en"
	if _, err := admin.Exec(t.Context(), "CREATE DATABASE "+name+
		" TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER icu ICU_LOCALE 'en-US'"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
			t.Error(err)
		}
	})
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func TestListStreamsUsesByteOrder(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := englishPool(t)
	cell, err := postgres.NewCell(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cell.Close(); err != nil {
			t.Error(err)
		}
	})
	for _, id := range []string{"a", "A1", "a-2", "a1", "ab", "aé", "B", "b", "Z", "a_"} {
		if _, err := cell.CommitDecision(ctx, v.CommitDecisionRequest_builder{
			StreamType: "account", StreamId: id, Command: "c", CommandId: "k",
			Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "opened", Data: []byte{1}}.Build()},
		}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		prefix, after string
		want          []string
		next          string
	}{
		{"A", "", []string{"A1"}, ""},
		{"", "", []string{"A1", "B", "Z"}, "Z"},
		{"", "Z", []string{"a", "a-2", "a1"}, "a1"},
		{"a", "", []string{"a", "a-2", "a1"}, "a1"},
		{"a", "a1", []string{"a_", "ab", "aé"}, ""},
	} {
		page, err := cell.ListStreams(ctx, v.Inspection_ListStreamsRequest_builder{
			StreamType: "account", IdPrefix: tc.prefix, AfterId: tc.after, Limit: 3,
		}.Build())
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, s := range page.GetStreams() {
			ids = append(ids, s.GetStreamId())
		}
		if !slices.Equal(ids, tc.want) || page.GetNextId() != tc.next {
			t.Errorf("prefix %q after %q: got %q next %q, want %q next %q", tc.prefix, tc.after, ids, page.GetNextId(), tc.want, tc.next)
		}
	}
}
