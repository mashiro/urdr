package postgres_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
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
	cell, err := postgres.NewCell(ctx, pool, []string{"account"})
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

func TestMigrateStreamOrder(t *testing.T) {
	for _, stage := range []string{"old", "interrupted", "built"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			pool := englishPool(t)
			db := postgres.NewTestDatabase(pool)
			if err := db.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, `
				ALTER TABLE urdr_streams ALTER COLUMN stream_id TYPE text COLLATE "default";
				UPDATE urdr_meta SET value = '15' WHERE key = 'schema_version';
				INSERT INTO urdr_streams (stream_type, stream_id, shard, version)
				VALUES ('account', 'a', 0, 1), ('account', 'B', 0, 2)`); err != nil {
				t.Fatal(err)
			}
			var built uint32
			switch stage {
			case "interrupted":
				// A failed concurrent build leaves an invalid index behind.
				if _, err := pool.Exec(ctx, `CREATE UNIQUE INDEX CONCURRENTLY urdr_streams_byte_order ON urdr_streams(stream_type)`); err == nil {
					t.Fatal("expected duplicate stream type")
				}
			case "built":
				if _, err := pool.Exec(ctx, `CREATE UNIQUE INDEX CONCURRENTLY urdr_streams_byte_order ON urdr_streams(stream_type, stream_id COLLATE "C")`); err != nil {
					t.Fatal(err)
				}
				if err := pool.QueryRow(ctx, `SELECT pg_relation_filenode('urdr_streams_byte_order')`).Scan(&built); err != nil {
					t.Fatal(err)
				}
			}
			results := make(chan error, 2)
			for range cap(results) {
				go func() { results <- postgres.NewTestDatabase(pool).Migrate(ctx) }()
			}
			for range cap(results) {
				if err := <-results; err != nil {
					t.Error(err)
				}
			}
			var indexes int
			var primary uint32
			if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM pg_index WHERE indrelid = 'urdr_streams'::regclass),
					pg_relation_filenode(indexrelid)
				FROM pg_index WHERE indrelid = 'urdr_streams'::regclass AND indisprimary
					AND indisvalid AND indcollation[1] = '"C"'::regcollation`).Scan(&indexes, &primary); err != nil {
				t.Fatal(err)
			}
			if indexes != 1 || built != 0 && primary != built {
				t.Errorf("indexes = %d, primary file = %d, prebuilt file = %d", indexes, primary, built)
			}
			items, err := db.Streams(ctx, store.StreamFilter{Type: "account"})
			if err != nil || len(items) != 2 || items[0].Stream.ID != "B" || items[0].Version != 2 || items[1].Stream.ID != "a" {
				t.Fatalf("streams after migration = %v, %v", items, err)
			}
		})
	}
}
