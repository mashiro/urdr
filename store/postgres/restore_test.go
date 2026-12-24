package postgres_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/testutil/remotetest"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

type pgStorage struct {
	t    *testing.T
	pool *pgxpool.Pool
}

// another returns a pool that its Cell or recovery.Storage can close.
func (s pgStorage) another(ctx context.Context) (*pgxpool.Pool, error) {
	cfg := s.pool.Config().Copy()
	cfg.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err == nil {
		s.t.Cleanup(pool.Close)
	}
	return pool, err
}

func (s pgStorage) Open(ctx context.Context) (urdr.Cell, error) {
	pool, err := s.another(ctx)
	if err != nil {
		return nil, err
	}
	return postgres.NewCell(ctx, pool, postgres.WithShards(8))
}

func (s pgStorage) Recover(ctx context.Context) (recovery.Storage, error) {
	pool, err := s.another(ctx)
	if err != nil {
		return nil, err
	}
	return postgres.NewRecovery(ctx, pool)
}

func (s pgStorage) Backup(t *testing.T) func() celltest.Storage {
	restore := postgrestest.Backup(t, s.pool)
	return func() celltest.Storage { return pgStorage{t, restore()} }
}

func TestRestore(t *testing.T) {
	remotetest.RunRestore(t, func(t *testing.T) celltest.Storage { return pgStorage{t, postgrestest.Pool(t)} })
}

func TestTokenExpiry(t *testing.T) {
	const lifetime = 2 * time.Second
	remotetest.CheckTokenExpiry(t, lifetime, func(t *testing.T) (urdr.Cell, error) {
		return postgres.NewCell(t.Context(), postgrestest.Pool(t), postgres.WithTokenLifetime(lifetime))
	})
}

// TestInspectFindsDamage changes one row of an isolated database at a time.
func TestInspectFindsDamage(t *testing.T) {
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	s := pgStorage{t, pool}
	c, err := s.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range []string{"a", "b"} {
		if _, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: id, Command: "add", CommandId: id,
			Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{byte(i)}}.Build(), v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()}}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "list"}.Build()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: "b", IgnoredSubscribers: []string{"list"}}.Build()); err != nil {
		t.Fatal(err)
	}
	r, err := s.Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Isolate(ctx, recovery.NewEpoch()); err != nil {
		t.Fatal(err)
	}
	clean, err := r.Inspect(ctx)
	if err != nil || len(clean.Problems) != 0 {
		t.Fatal(clean, err)
	}
	backup := postgrestest.Backup(t, pool)
	for want, damage := range map[string]string{
		"log":       `UPDATE urdr_events SET epoch=(SELECT value FROM urdr_meta WHERE key='epoch') WHERE version=2`,
		"log ":      `UPDATE urdr_events SET seq=seq+7`,
		"shards":    `DELETE FROM urdr_shards WHERE seq=0 AND shard=(SELECT min(shard) FROM urdr_shards WHERE seq=0)`,
		"streams":   `DELETE FROM urdr_events WHERE version=1`,
		"streams ":  `UPDATE urdr_streams SET version=version+1`,
		"deletions": `INSERT INTO urdr_deleted SELECT shard,stream_type,stream_id,now() FROM urdr_streams`,
		"outcomes":  `UPDATE urdr_commands SET last_seq=last_seq-1 WHERE stream_id='a'`,
		"outcomes ": `UPDATE urdr_commands SET epoch='elsewhere'`,
		"progress":  `UPDATE urdr_grants SET checkpoint=99`,
		"progress ": `UPDATE urdr_grants SET paused=false`,
	} {
		t.Run(want, func(t *testing.T) {
			copied := pgStorage{t, backup()}
			if _, err := copied.pool.Exec(ctx, damage); err != nil {
				t.Fatal(err)
			}
			r, err := copied.Recover(ctx)
			if err != nil {
				t.Fatal(err)
			}
			report, err := r.Inspect(ctx)
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, p := range report.Problems {
				found = found || p.Check == strings.TrimSpace(want)
			}
			if !found {
				t.Fatalf("problems %+v", report.Problems)
			}
			approval := recovery.Approval{Epoch: report.Epoch, Digest: report.Digest(), Operator: "test", Evidence: map[recovery.Question]string{}}
			for _, q := range report.Questions {
				approval.Evidence[q] = "known"
			}
			if err := r.Resume(ctx, approval); connect.CodeOf(err) != connect.CodeFailedPrecondition {
				t.Fatal("resumed a damaged database", err)
			}
		})
	}
}

// TestOpenRefusesAMixedRestore opens a database whose shard counters are from
// an older backup than its events.
func TestOpenRefusesAMixedRestore(t *testing.T) {
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	s := pgStorage{t, pool}
	c, err := s.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k",
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added"}.Build()}}.Build()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE urdr_shards SET seq=0`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Open(ctx); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal(err)
	}
}
