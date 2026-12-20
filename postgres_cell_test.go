package urdr_test

import (
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/backend"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func openPostgres(t *testing.T, config backend.Opener) urdr.Cell {
	t.Helper()
	c, err := config.OpenCell(t.Context())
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
		return openPostgres(t, backend.Postgres{ConnString: postgrestest.Pool(t).Config().ConnString(), StreamTypes: []string{"cart"}, Options: []postgres.Option{postgres.WithShards(4)}})
	})
}

func TestPostgresCellBinding(t *testing.T) {
	ctx := t.Context()
	db := postgrestest.Open(t)
	pool := db.Pool()
	cfg := backend.Postgres{ConnString: pool.Config().ConnString(), StreamTypes: []string{"cart", "order"}}
	if _, err := pool.Exec(ctx, "insert into urdr_commands(key) values ('app/old')"); err != nil {
		t.Fatal(err)
	}
	if c, err := cfg.OpenCell(ctx); err == nil || c != nil || !strings.Contains(err.Error(), "legacy command") {
		t.Fatal(c, err)
	}
	if err := db.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "delete from urdr_commands where key='app/old'"); err != nil {
		t.Fatal(err)
	}
	c := openPostgres(t, cfg)
	if err := db.Migrate(ctx, nil); err == nil {
		t.Fatal("mixed embedded and Cell writers")
	}
	cfg.StreamTypes = []string{"order", "cart"}
	other := openPostgres(t, cfg)
	cfg.StreamTypes = []string{"cart"}
	if wrong, err := cfg.OpenCell(ctx); err == nil || wrong != nil {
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
	cfg := backend.Postgres{ConnString: pool.Config().ConnString(), StreamTypes: []string{"cart"}}
	c, other := openPostgres(t, cfg), openPostgres(t, cfg)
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
	db := postgrestest.Open(t)
	if _, err := db.Pool().Exec(ctx, "INSERT INTO urdr_steps(reactor,shard,seq,step_name) VALUES('r',0,1,'charged')"); err != nil {
		t.Fatal(err)
	}
	cfg := backend.Postgres{ConnString: db.Pool().Config().ConnString(), StreamTypes: []string{"cart"}}
	if cell, err := cfg.OpenCell(ctx); err == nil || cell != nil || !strings.Contains(err.Error(), "legacy reactor state") {
		t.Fatal(cell, err)
	}
	if err := db.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
}
