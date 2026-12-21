package urdr_test

import (
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func openPostgres(t *testing.T, pool *pgxpool.Pool, types []string, opts ...postgres.Option) urdr.Cell {
	t.Helper()
	c, err := postgres.OpenCell(t.Context(), pool.Config().ConnString(), types, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	})
	return c
}

func TestPostgresCell(t *testing.T) {
	testCell(t, func(t *testing.T) urdr.Cell {
		return openPostgres(t, postgrestest.Pool(t), []string{"cart"}, postgres.WithShards(4))
	})
}

func legacyDatabase(t *testing.T) *pgxpool.Pool {
	pool := postgrestest.Pool(t)
	c := openPostgres(t, pool, []string{"cart"})
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), "DROP TABLE urdr_grants; DELETE FROM urdr_meta WHERE key='cell_types'; ALTER TABLE urdr_commands DROP CONSTRAINT urdr_cell_command_key"); err != nil {
		t.Fatal(err)
	}
	return pool
}

func TestPostgresCellBinding(t *testing.T) {
	ctx := t.Context()
	pool := legacyDatabase(t)
	types := []string{"cart", "order"}
	if _, err := pool.Exec(ctx, "insert into urdr_commands(key) values ('app/old')"); err != nil {
		t.Fatal(err)
	}
	if c, err := postgres.OpenCell(ctx, pool.Config().ConnString(), types); err == nil || c != nil || !strings.Contains(err.Error(), "legacy command") {
		t.Fatal(c, err)
	}

	if _, err := pool.Exec(ctx, "delete from urdr_commands where key='app/old'"); err != nil {
		t.Fatal(err)
	}
	c := openPostgres(t, pool, types)
	types = []string{"order", "cart"}
	other := openPostgres(t, pool, types)
	types = []string{"cart"}
	if wrong, err := postgres.OpenCell(ctx, pool.Config().ConnString(), types); err == nil || wrong != nil {
		t.Fatal("rebound stream types")
	}
	if c.Shards() != other.Shards() {
		t.Fatal("shards changed")
	}
	for _, typ := range []string{"cart", "order"} {
		req := v.CommitDecisionRequest_builder{StreamType: typ, StreamId: "same", CommandId: "same", Command: "add", Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte("event")}.Build()}}.Build()
		out, err := c.CommitDecision(ctx, req)
		if err != nil || out.GetReplayed() {
			t.Fatal(out, err)
		}
		replay, err := other.CommitDecision(ctx, req)
		if err != nil || !replay.GetReplayed() || replay.GetToken() != out.GetToken() {
			t.Fatal(replay, err)
		}
	}
}

func TestPostgresCellGrantExpiry(t *testing.T) {
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	types := []string{"cart"}
	c, other := openPostgres(t, pool, types), openPostgres(t, pool, types)
	out, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "id", Command: "add", CommandId: "k", Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte("event")}.Build()}}.Build())
	if err != nil {
		t.Fatal(err)
	}
	pull := v.PullRequest_builder{Subscriber: "sub"}.Build()
	p, err := c.Pull(ctx, pull)
	if err != nil || len(p.GetRecords()) != 1 {
		t.Fatal(p, err)
	}
	if q, err := other.Pull(ctx, pull); err != nil || q.GetGrantId() != "" {
		t.Fatal(q, err)
	}
	if _, err := pool.Exec(ctx, "update urdr_grants set expires_at=now() where grant_id=$1", p.GetGrantId()); err != nil {
		t.Fatal(err)
	}
	q, err := other.Pull(ctx, pull)
	if err != nil || q.GetGrantId() == p.GetGrantId() || len(q.GetRecords()) != 1 || q.GetRecords()[0].GetPosition() != out.GetToken() {
		t.Fatal(q, err)
	}
	if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "sub", GrantId: p.GetGrantId()}.Build()); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal(err)
	}
	if _, err := other.Ack(ctx, v.AckRequest_builder{Subscriber: "sub", GrantId: q.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	if passed, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: "sub", Token: out.GetToken()}.Build()); err != nil || !passed.GetPassed() {
		t.Fatal(passed, err)
	}
}

func TestPostgresCellRejectsEmbeddedState(t *testing.T) {
	ctx := t.Context()
	db := legacyDatabase(t)
	if _, err := db.Exec(ctx, "CREATE TABLE urdr_steps(reactor text,shard int2,seq int8,step_name text); INSERT INTO urdr_steps(reactor,shard,seq,step_name) VALUES('r',0,1,'charged')"); err != nil {
		t.Fatal(err)
	}
	if cell, err := postgres.OpenCell(ctx, db.Config().ConnString(), []string{"cart"}); err == nil || cell != nil || !strings.Contains(err.Error(), "legacy reactor state") {
		t.Fatal(cell, err)
	}
}

func TestPostgresCellUsesOnlyGrantAndStateTables(t *testing.T) {
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	openPostgres(t, pool, []string{"cart"})
	var obsolete []string
	if err := pool.QueryRow(ctx, `SELECT ARRAY(SELECT name FROM unnest($1::text[]) name WHERE to_regclass(name) IS NOT NULL)`,
		[]string{"urdr_workers", "urdr_leases", "urdr_followers", "urdr_paused", "urdr_failures", "urdr_skipped", "urdr_steps", "urdr_schedule", "urdr_timers", "urdr_requests", "urdr_registry"}).Scan(&obsolete); err != nil || len(obsolete) != 0 {
		t.Fatalf("obsolete tables %v, %v", obsolete, err)
	}
}

func TestPostgresCellResumesLegacyProgress(t *testing.T) {
	ctx := t.Context()
	db := legacyDatabase(t)
	if _, err := db.Exec(ctx, `CREATE TABLE IF NOT EXISTS urdr_followers(name text, shard int2, seq bigint);
 CREATE TABLE IF NOT EXISTS urdr_paused(name text);
 INSERT INTO urdr_paused(name) VALUES('billing');
 UPDATE urdr_shards SET seq=3 WHERE shard=0;
 INSERT INTO urdr_followers(name,shard,seq) VALUES('billing',0,2)`); err != nil {
		t.Fatal(err)
	}
	c := openPostgres(t, db, []string{"cart"})
	ps, err := c.SubscriberProgress(ctx, []string{"billing"})
	if err != nil || len(ps) != 1 || !ps[0].Paused || ps[0].Behind != 1 {
		t.Fatal(ps, err)
	}
}

// A byte-limited page needs only the initial grant write and its Ack.
func TestPostgresGrantWrites(t *testing.T) {
	ctx := t.Context()
	db := postgrestest.Pool(t)
	c := openPostgres(t, db, []string{"cart"})
	if _, err := db.Exec(ctx, `CREATE TABLE grant_writes (id text);
 CREATE FUNCTION track_grant() RETURNS trigger AS $$
 BEGIN INSERT INTO grant_writes VALUES (NEW.grant_id); RETURN NEW; END;
 $$ LANGUAGE plpgsql;
 CREATE TRIGGER track_write AFTER UPDATE ON urdr_grants FOR EACH ROW EXECUTE FUNCTION track_grant()`); err != nil {
		t.Fatal(err)
	}
	celltest.CheckWidePages(t, c)
	var grants, acks int
	if err := db.QueryRow(ctx, `SELECT count(id),count(*) FILTER (WHERE id IS NULL) FROM grant_writes`).Scan(&grants, &acks); err != nil || grants != acks || acks < 2 {
		t.Fatalf("grant writes %d, acks %d: %v", grants, acks, err)
	}
}
