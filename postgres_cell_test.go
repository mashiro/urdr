package urdr_test

import (
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func openPostgres(t *testing.T, pool *pgxpool.Pool, opts ...postgres.Option) urdr.Cell {
	t.Helper()
	c, err := postgres.Driver{Options: opts}.Open(t.Context(), pool.Config().ConnString())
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
		return openPostgres(t, postgrestest.Pool(t), postgres.WithShards(4))
	})
}

func legacyDatabase(t *testing.T) *pgxpool.Pool {
	pool := postgrestest.Pool(t)
	c := openPostgres(t, pool)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), "DROP TABLE urdr_grants; ALTER TABLE urdr_commands DROP CONSTRAINT urdr_cell_command_key"); err != nil {
		t.Fatal(err)
	}
	return pool
}

func TestPostgresCellBinding(t *testing.T) {
	ctx := t.Context()
	pool := legacyDatabase(t)
	if _, err := pool.Exec(ctx, "insert into urdr_commands(key) values ('app/old')"); err != nil {
		t.Fatal(err)
	}
	if c, err := postgres.Open(ctx, pool.Config().ConnString()); err == nil || c != nil || !strings.Contains(err.Error(), "legacy command") {
		t.Fatal(c, err)
	}

	if _, err := pool.Exec(ctx, "delete from urdr_commands where key='app/old'"); err != nil {
		t.Fatal(err)
	}
	c := openPostgres(t, pool)
	other := openPostgres(t, pool)
	var configured bool
	if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT FROM urdr_meta WHERE key='cell_types')").Scan(&configured); err != nil || configured {
		t.Fatal("stored stream types", err)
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
	c, other := openPostgres(t, pool), openPostgres(t, pool)
	out, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "id", Command: "add", CommandId: "k", Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte("event")}.Build()}}.Build())
	if err != nil {
		t.Fatal(err)
	}
	p, err := pullGrant(ctx, c, "sub")
	if err != nil || len(p.GetRecords()) != 1 {
		t.Fatal(p, err)
	}
	if q, err := pullGrant(ctx, other, "sub"); err != nil || q.GetGrantId() != "" {
		t.Fatal(q, err)
	}
	if _, err := pool.Exec(ctx, "update urdr_grants set expires_at=now() where grant_id=$1", p.GetGrantId()); err != nil {
		t.Fatal(err)
	}
	q, err := pullGrant(ctx, other, "sub")
	if err != nil || q.GetGrantId() == p.GetGrantId() || len(q.GetRecords()) != 1 || q.GetRecords()[0].GetPosition() != tokens.End(t, out.GetToken()) {
		t.Fatal(q, err)
	}
	if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "sub", GrantId: p.GetGrantId()}.Build()); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal(err)
	}
	if _, err := other.Ack(ctx, v.AckRequest_builder{Subscriber: "sub", GrantId: q.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	if passed, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: "sub", Token: out.GetToken()}.Build()); err != nil || passed.GetStatus() != v.PassedResponse_STATUS_PASSED {
		t.Fatal(passed, err)
	}
}

func TestPostgresCellRejectsEmbeddedState(t *testing.T) {
	ctx := t.Context()
	db := legacyDatabase(t)
	if _, err := db.Exec(ctx, "CREATE TABLE urdr_steps(reactor text,shard int2,seq int8,step_name text); INSERT INTO urdr_steps(reactor,shard,seq,step_name) VALUES('r',0,1,'charged')"); err != nil {
		t.Fatal(err)
	}
	if cell, err := postgres.Open(ctx, db.Config().ConnString()); err == nil || cell != nil || !strings.Contains(err.Error(), "legacy reactor state") {
		t.Fatal(cell, err)
	}
}

func TestPostgresCellUsesOnlyGrantAndStateTables(t *testing.T) {
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	openPostgres(t, pool)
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
	// Fail while copying pauses, after creating grants and copying checkpoints.
	if _, err := db.Exec(ctx, "INSERT INTO urdr_paused(name) VALUES(NULL)"); err != nil {
		t.Fatal(err)
	}
	if c, err := postgres.Open(ctx, db.Config().ConnString()); err == nil || c != nil || !strings.Contains(err.Error(), "urdr_grants") {
		t.Fatal(c, err)
	}
	var missing bool
	if err := db.QueryRow(ctx, "SELECT to_regclass('urdr_grants') IS NULL").Scan(&missing); err != nil || !missing {
		t.Fatal("partial first migration", err)
	}
	if _, err := db.Exec(ctx, "DELETE FROM urdr_paused WHERE name IS NULL"); err != nil {
		t.Fatal(err)
	}
	c := openPostgres(t, db)
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	ps, err := c.SubscriberProgress(ctx, []string{"billing"})
	if err != nil || len(ps) != 1 || !ps[0].Paused || ps[0].Behind != 1 {
		t.Fatal(ps, err)
	}
}

// A byte-limited page needs only the initial grant write and its Ack.
func TestPostgresGrantWrites(t *testing.T) {
	ctx := t.Context()
	db := postgrestest.Pool(t)
	c := openPostgres(t, db)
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

func TestReopenPostgresCellWhileReadingGrants(t *testing.T) {
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	openPostgres(t, pool)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "SELECT 1 FROM urdr_grants"); err != nil {
		t.Fatal(err)
	}
	cfg := pool.Config()
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = "500ms"
	other, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if _, err := postgres.NewCell(ctx, other); err != nil {
		t.Fatal(err)
	}
}

func TestReopenPostgresCellUpgradesGrants(t *testing.T) {
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	openPostgres(t, pool)
	if _, err := pool.Exec(ctx, "ALTER TABLE urdr_grants DROP COLUMN catch_up"); err != nil {
		t.Fatal(err)
	}
	openPostgres(t, pool)
	if _, err := pool.Exec(ctx, "SELECT catch_up FROM urdr_grants"); err != nil {
		t.Fatal(err)
	}
}

// A new epoch stands for a restored database. A process that was open before
// must stop, and a wait for an older command has no answer there.
func TestPostgresCellEpoch(t *testing.T) {
	ctx := t.Context()
	pool := legacyDatabase(t)
	c := openPostgres(t, pool)
	request := v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "a", CommandId: "k", Command: "add", Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte("event")}.Build()}}
	first, err := c.CommitDecision(ctx, request.Build())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE urdr_meta SET value='restored' WHERE key='epoch'"); err != nil {
		t.Fatal(err)
	}
	if c.Check(ctx) == nil || c.Migrate(ctx) == nil {
		t.Fatal("a process kept the old epoch")
	}
	old := c
	c = openPostgres(t, pool)
	late := v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "b", CommandId: "late", Command: "add", Events: request.Events}.Build()
	if _, err := old.CommitDecision(ctx, late); err == nil {
		t.Fatal("a process with the old epoch wrote")
	}
	if _, err := old.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "sub"}.Build()); err == nil {
		t.Fatal("a process with the old epoch got work")
	}
	again, err := c.CommitDecision(ctx, request.Build())
	if err != nil || !again.GetReplayed() || again.GetToken() != first.GetToken() {
		t.Fatal(again, err)
	}
	passed := func(token string) error {
		_, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: "sub", Token: token}.Build())
		return err
	}
	if err := passed(first.GetToken()); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal("a token of the old epoch:", err)
	}
	request.CommandId, request.ExpectedVersion = "next", 1
	next, err := c.CommitDecision(ctx, request.Build())
	if err != nil || passed(next.GetToken()) != nil {
		t.Fatal(next, err)
	}
}

func TestPostgresCellFormerEpoch(t *testing.T) {
	pool := legacyDatabase(t)
	celltest.CheckFormerEpoch(t, openPostgres(t, pool), func() urdr.Cell {
		if _, err := pool.Exec(t.Context(), "UPDATE urdr_meta SET value='restored' WHERE key='epoch'"); err != nil {
			t.Fatal(err)
		}
		return openPostgres(t, pool)
	})
}

// A lost record of the active contract must not start the versions again: the
// control rows would name a definition that writers have seen with other rules.
func TestPostgresCellLosesTheContract(t *testing.T) {
	ctx := t.Context()
	pool := legacyDatabase(t)
	c := openPostgres(t, pool)
	extend := func(typ string) error {
		state, err := c.ReadEmission(ctx, &v.ReadEmissionRequest{})
		if err != nil {
			return err
		}
		_, err = c.ExtendEmission(ctx, v.ExtendEmissionRequest_builder{SourceEpoch: state.GetSourceEpoch(), Declared: v.EmissionContract_builder{Types: []*v.EmissionType{
			v.EmissionType_builder{StreamType: typ, EventUnion: "test.Event", Cases: []*v.EmissionCase{v.EmissionCase_builder{Number: 1, Name: "added"}.Build()}}.Build(),
		}}.Build()}.Build())
		return err
	}
	if err := extend("cart"); err != nil {
		t.Fatal(err)
	}
	if err := extend("order"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM urdr_emission_records WHERE key='state'"); err != nil {
		t.Fatal(err)
	}
	if err := extend("ticket"); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal("the contract started again:", err)
	}
}
