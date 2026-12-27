package postgres_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/testutil/remotetest"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/tests/viewtest"
)

type pgStorage struct {
	t      *testing.T
	pool   *pgxpool.Pool
	epochs recovery.EpochRegistry
	// retention is that of the outcomes, or 0 to keep them.
	retention time.Duration
}

func newPGStorage(t *testing.T, pool *pgxpool.Pool) pgStorage {
	return pgStorage{t: t, pool: pool, epochs: recovery.EpochDirectory(t.TempDir())}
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
	return postgres.NewCell(ctx, pool, postgres.WithShards(8), postgres.WithOutcomeRetention(s.retention))
}

func (s pgStorage) Recover(ctx context.Context) (recovery.Storage, error) {
	pool, err := s.another(ctx)
	if err != nil {
		return nil, err
	}
	return postgres.NewRecovery(ctx, pool, s.epochs)
}

func (s pgStorage) Backup(t *testing.T) func() celltest.Storage {
	restore := postgrestest.Backup(t, s.pool)
	return func() celltest.Storage { return pgStorage{t, restore(), s.epochs, s.retention} }
}

// Expire leaves an outcome alone that has no end.
func (s pgStorage) Expire() bool {
	s.t.Helper()
	if _, err := s.pool.Exec(s.t.Context(), `UPDATE urdr_commands SET expires_at = now() - interval '61 seconds' WHERE processing_id IS NOT NULL AND expires_at IS NOT NULL`); err != nil {
		s.t.Fatal(err)
	}
	c, err := s.Open(s.t.Context())
	if err == nil {
		_, err = postgres.PurgeEffects(s.t.Context(), c)
	}
	if err != nil {
		s.t.Fatal(err)
	}
	return s.retention > 0
}

func (s pgStorage) Lose(name string) bool {
	s.t.Helper()
	if _, err := s.pool.Exec(s.t.Context(), `DELETE FROM urdr_grants WHERE name = $1`, name); err != nil {
		s.t.Fatal(err)
	}
	return true
}

func TestRestoredCollection(t *testing.T) {
	celltest.RunRestoredCollection(t, func(t *testing.T, retention time.Duration) celltest.ExpiringStorage {
		s := newPGStorage(t, postgrestest.Pool(t))
		s.retention = retention
		return s
	})
}

func TestRestore(t *testing.T) {
	remotetest.RunRestore(t, func(t *testing.T) celltest.Storage { return newPGStorage(t, postgrestest.Pool(t)) })
}

func TestTrackedViewBranches(t *testing.T) {
	viewtest.RunBranches(t, true, func(t *testing.T) celltest.Storage { return newPGStorage(t, postgrestest.Pool(t)) })
}

func TestTokenExpiry(t *testing.T) {
	const lifetime = 2 * time.Second
	remotetest.CheckTokenExpiry(t, lifetime, func(t *testing.T) (urdr.Cell, error) {
		return postgres.NewCell(t.Context(), postgrestest.Pool(t), postgres.WithTokenLifetime(lifetime))
	})
}

func approval(r *recovery.Report) recovery.Approval {
	a := recovery.Approval{Epoch: r.Epoch, Digest: r.Digest(), Operator: "test", Evidence: map[recovery.Question]string{}}
	for _, q := range r.Questions {
		a.Evidence[q] = "known"
	}
	return a
}

func (s pgStorage) isolate(t *testing.T) (recovery.Storage, *recovery.Report) {
	t.Helper()
	r, err := s.Recover(t.Context())
	if err == nil {
		err = r.Isolate(t.Context(), recovery.NewEpoch())
	}
	if err != nil {
		t.Fatal(err)
	}
	report, err := r.Inspect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return r, report
}

// The marker of a subscriber outlives its lanes. An approved subscriber goes on
// without them until another restore.
func TestClearedLanesAfterRestore(t *testing.T) {
	ctx := t.Context()
	s := newPGStorage(t, postgrestest.Pool(t))
	c, err := s.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k",
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added"}.Build()}}.Build()); err != nil {
		t.Fatal(err)
	}
	start := func(t *testing.T, c urdr.Cell, name string) {
		t.Helper()
		if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	clearLanes := func(t *testing.T) {
		t.Helper()
		if _, err := s.pool.Exec(ctx, `DELETE FROM urdr_grants`); err != nil {
			t.Fatal(err)
		}
	}
	reopen := func(t *testing.T, listed ...string) urdr.Cell {
		t.Helper()
		r, report := s.isolate(t)
		if !slices.Equal(report.Subscribers, listed) || len(report.Problems) != 0 {
			t.Fatalf("report %+v, want the subscribers %q", report, listed)
		}
		if err := r.Resume(ctx, approval(report)); err != nil {
			t.Fatal(err)
		}
		c, err := s.Open(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	pulls := func(t *testing.T, c urdr.Cell, name string, want int) {
		t.Helper()
		d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name}.Build())
		if n := len(d.GetGrant().GetRecords()); err != nil || n != want {
			t.Fatalf("%s got %d events, %v; want %d", name, n, err, want)
		}
	}
	start(t, c, "list")
	clearLanes(t)
	pulls(t, c, "list", 1) // Nothing was ever restored.
	clearLanes(t)

	c = reopen(t)
	start(t, c, "list")
	pulls(t, c, "list", 0)
	if _, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: "list"}.Build()); err != nil {
		t.Fatal(err)
	}
	clearLanes(t)
	ps, err := c.SubscriberProgress(ctx, []string{"list", "mail"})
	if err != nil || ps[0].Paused || !ps[1].Paused {
		t.Fatalf("progress without lanes %+v, %v", ps, err)
	}
	start(t, c, "list")
	pulls(t, c, "list", 1)
	clearLanes(t)

	c = reopen(t, "list")
	start(t, c, "list")
	pulls(t, c, "list", 0)
}

// Isolate pauses a subscriber whose marker nobody can read.
func TestIsolateWithADamagedMarker(t *testing.T) {
	ctx := t.Context()
	s := newPGStorage(t, postgrestest.Pool(t))
	open := func() urdr.Cell {
		c, err := s.Open(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	pause := func(c urdr.Cell, paused bool) error {
		_, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: "list", Paused: paused}.Build())
		return err
	}
	c := open()
	if _, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k",
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added"}.Build()}}.Build()); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{"bad", `"text"`, "\xff", ""} {
		for _, cleared := range []bool{false, true} {
			if err := errors.Join(pause(c, true), pause(c, false)); err != nil {
				t.Fatal(err)
			}
			if _, err := s.pool.Exec(ctx, `UPDATE urdr_cell_state SET value=$1 WHERE key='generation/list'`, []byte(raw)); err != nil {
				t.Fatal(err)
			}
			if _, err := s.pool.Exec(ctx, `DELETE FROM urdr_grants WHERE $1`, cleared); err != nil {
				t.Fatal(err)
			}
			if _, err := c.GetState(ctx, v.GetStateRequest_builder{Subscriber: "list"}.Build()); connect.CodeOf(err) != connect.CodeDataLoss {
				t.Fatalf("the marker %q outside a restore: %v", raw, err)
			}
			r, report := s.isolate(t)
			if !slices.Equal(report.Subscribers, []string{"list"}) || len(report.Problems) != 0 {
				t.Fatalf("report %+v", report)
			}
			if err := r.Resume(ctx, approval(report)); err != nil {
				t.Fatal(err)
			}
			c = open()
			if d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "list"}.Build()); err != nil || d.GetGrant().GetGrantId() != "" {
				t.Fatal("a grant before the resume:", d, err)
			}
			if err := pause(c, false); err != nil {
				t.Fatal(err)
			}
			if d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "list"}.Build()); err != nil || len(d.GetGrant().GetRecords()) != 1 {
				t.Fatal("no grant after the resume:", d, err)
			}
		}
	}
}

// A process from before a restore cleans up with its own settings and its own
// idea of what is over. It must not remove an outcome.
func TestAStaleProcessKeepsOutcomes(t *testing.T) {
	ctx := t.Context()
	s := newPGStorage(t, postgrestest.Pool(t))
	commit := func(c urdr.Cell, id string) error {
		_, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: id, Command: "add", CommandId: id, EphemeralOutcome: true,
			Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added"}.Build()}}.Build())
		return err
	}
	open := func() urdr.Cell {
		c, err := s.Open(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	left := func() (n int) {
		if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM urdr_commands WHERE stream_id='a'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if err := commit(open(), "a"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, `UPDATE urdr_commands SET expires_at=now()-interval '1 day'`); err != nil {
		t.Fatal(err)
	}
	// The first command of a process cleans up.
	stale := open()
	r, report := s.isolate(t)
	if err := r.Resume(ctx, approval(report)); err != nil {
		t.Fatal(err)
	}
	if err := commit(stale, "b"); !urdr.BeforeRestore(err) || left() != 1 {
		t.Fatalf("after a stale command (%v) %d outcomes are left, want 1", err, left())
	}
	if err := commit(open(), "c"); err != nil || left() != 0 {
		t.Fatalf("after a command (%v) %d outcomes are left, want 0", err, left())
	}
}

// TestDuplicateOutcomeAfterRestore covers a duplicate whose append could not
// read the recorded outcome. The query that follows can come after a restore,
// which must not look like an outcome that is only missing.
func TestDuplicateOutcomeAfterRestore(t *testing.T) {
	ctx := t.Context()
	s := newPGStorage(t, postgrestest.Pool(t))
	open := func() urdr.Cell {
		c, err := s.Open(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	stream := store.StreamRef{Type: "cart", ID: "a"}
	stale := open()
	if _, err := stale.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: stream.Type, StreamId: stream.ID, Command: "add", CommandId: "stored",
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added"}.Build()}}.Build()); err != nil {
		t.Fatal(err)
	}
	r, report := s.isolate(t)
	if err := r.Resume(ctx, approval(report)); err != nil {
		t.Fatal(err)
	}
	unread := errors.Join(postgres.ErrDuplicateCommand, pgx.ErrNoRows)
	for _, id := range []string{"stored", "missing"} {
		if _, err := postgres.DuplicateOutcome(ctx, stale, unread, stream, id); !cellatomic.IsRestored(err) {
			t.Errorf("a stale process reads the %s outcome = %v, want the restore", id, err)
		}
	}
	current := open()
	if out, err := postgres.DuplicateOutcome(ctx, current, unread, stream, "stored"); err != nil || out.Command != "add" {
		t.Errorf("the stored outcome = %+v, %v", out, err)
	}
	if _, err := postgres.DuplicateOutcome(ctx, current, unread, stream, "missing"); connect.CodeOf(err) != connect.CodeUnavailable || cellatomic.IsRestored(err) {
		t.Errorf("a missing outcome = %v, want Unavailable", err)
	}
}

// TestStaleSweep polls for released claims in an old process. An empty answer
// needs no query for 30 seconds, and the restore cannot tell the process.
func TestStaleSweep(t *testing.T) {
	ctx := t.Context()
	s := newPGStorage(t, postgrestest.Pool(t))
	stale, err := s.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	poll := func() error {
		out, err := stale.SweepUnique(ctx, v.SweepUniqueRequest_builder{Poll: true}.Build())
		if out.GetProgress() {
			t.Fatal("swept something")
		}
		return err
	}
	if err := poll(); err != nil {
		t.Fatal(err)
	}
	s.isolate(t)
	if err := poll(); err != nil {
		t.Fatal("a poll that needs no query:", err)
	}
	if left := time.Until(postgres.NextSweep(stale)); left <= 0 || left > 30*time.Second {
		t.Fatalf("the process asks again after %v, want at most 30s", left)
	}
	for range 2 { // A refused poll does not wait.
		if err := poll(); !cellatomic.IsRestored(err) {
			t.Fatal("a poll that queries:", err)
		}
	}
}

// TestOpenRefusesAnotherShard opens a database with a counter that no process
// would continue. Isolate must work, so that Inspect can report it.
func TestOpenRefusesAnotherShard(t *testing.T) {
	for _, shard := range []int{-1, 99} {
		ctx := t.Context()
		s := newPGStorage(t, postgrestest.Pool(t))
		if _, err := s.Open(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := s.pool.Exec(ctx, `INSERT INTO urdr_shards(shard,seq) VALUES ($1,3)`, shard); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Open(ctx); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Fatalf("opened with a shard %d: %v", shard, err)
		}
		_, report := s.isolate(t)
		if len(report.Problems) != 1 || report.Problems[0].Check != "shards" {
			t.Fatalf("problems with a shard %d: %+v", shard, report.Problems)
		}
	}
}

// TestInspectFindsDamage changes one row of an isolated database at a time.
func TestInspectFindsDamage(t *testing.T) {
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	s := newPGStorage(t, pool)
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
	if _, err := c.ExtendEmission(ctx, v.ExtendEmissionRequest_builder{SourceEpoch: c.Epoch(), Declared: v.EmissionContract_builder{Types: []*v.EmissionType{
		v.EmissionType_builder{StreamType: "order", EventUnion: "shop.v1.Event", Cases: []*v.EmissionCase{v.EmissionCase_builder{Number: 1, Name: "added"}.Build()}}.Build(),
	}}.Build()}.Build()); err != nil {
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
		"log":        `UPDATE urdr_events SET epoch=(SELECT value FROM urdr_meta WHERE key='epoch') WHERE version=2`,
		"log ":       `UPDATE urdr_events SET seq=seq+7`,
		"shards":     `DELETE FROM urdr_shards WHERE seq=0 AND shard=(SELECT min(shard) FROM urdr_shards WHERE seq=0)`,
		"streams":    `DELETE FROM urdr_events WHERE version=1`,
		"streams ":   `UPDATE urdr_streams SET version=version+1`,
		"deletions":  `INSERT INTO urdr_deleted SELECT shard,stream_type,stream_id,now() FROM urdr_streams`,
		"deletions ": `DELETE FROM urdr_deletions WHERE shard=1`,
		"outcomes":   `UPDATE urdr_commands SET last_seq=last_seq-1 WHERE stream_id='a'`,
		"outcomes ":  `UPDATE urdr_commands SET epoch='elsewhere'`,
		// Without its events, a stream was either deleted or lost.
		"outcomes  ":   `WITH e AS (DELETE FROM urdr_events), s AS (DELETE FROM urdr_streams) UPDATE urdr_shards SET seq=0`,
		"outcomes   ":  `DELETE FROM urdr_deleted`,
		"outcomes    ": `UPDATE urdr_commands SET events=0,last_seq=0,version=9 WHERE stream_id='a'`,
		"shards ":      `INSERT INTO urdr_shards(shard,seq) VALUES (99,3)`,
		"shards  ":     `INSERT INTO urdr_shards(shard,seq) VALUES (-1,3)`,
		"progress":     `UPDATE urdr_grants SET checkpoint=99`,
		"progress ":    `UPDATE urdr_grants SET paused=false`,
		"emission":     `DELETE FROM urdr_emission WHERE shard=1`,
		"emission ":    `UPDATE urdr_emission SET version=version+1 WHERE shard=1`,
		"emission  ":   `DELETE FROM urdr_emission_records WHERE key='state'`,
		"emission   ":  `UPDATE urdr_emission_records SET value='bad' WHERE key LIKE 'contract/%'`,
	} {
		t.Run(want, func(t *testing.T) {
			copied := pgStorage{t, backup(), s.epochs, s.retention}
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
			if err := r.Resume(ctx, approval(report)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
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
	s := newPGStorage(t, pool)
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

func TestGenerations(t *testing.T) { celltest.CheckGenerations(t, openLoss) }

func TestLostCopies(t *testing.T) { remotetest.CheckLostCopies(t, openLoss) }

func openLoss(t *testing.T) (celltest.Storage, celltest.Loss) {
	s := newPGStorage(t, postgrestest.Pool(t))
	exec := func(sql string, args ...any) {
		t.Helper()
		if tag, err := s.pool.Exec(t.Context(), sql, args...); err != nil || tag.RowsAffected() > 1 {
			t.Fatal(sql, tag, err)
		}
	}
	return s, celltest.Loss{
		Marker: func() { exec(`DELETE FROM urdr_cell_state WHERE key='generation/list'`) },
		Lane:   func(j int) { exec(`DELETE FROM urdr_grants WHERE name='list' AND shard=$1`, j) },
		Source: func(j int) { exec(`DELETE FROM urdr_grants WHERE name='source' AND shard=$1`, j) },
		Reach: func(generation uint64) {
			if _, err := s.pool.Exec(t.Context(), `UPDATE urdr_grants SET epoch=$1`, generation); err != nil {
				t.Fatal(err)
			}
		},
	}
}

// Inspect reports a contract that no process could start with. Lanes that are
// lost are no damage, because the next start makes them again.
func TestInspectChecksContracts(t *testing.T) {
	const view, action = `key='contract/view'`, `key='contract/action'`
	for _, c := range []struct {
		name, damage string
		want         []string // The problems.
		listed       string   // A subscriber that the report has to name.
	}{
		{name: "intact", damage: `SELECT 1`},
		{name: "damaged", damage: `UPDATE urdr_cell_state SET value='bad' WHERE ` + view, want: []string{`"view" is damaged`}, listed: "view"},
		{name: "empty", damage: `UPDATE urdr_cell_state SET value='' WHERE ` + view, want: []string{`"view" is damaged`}, listed: "view"},
		{name: "lost", damage: `DELETE FROM urdr_cell_state WHERE ` + view, want: []string{`"view" is missing`}, listed: "view"},
		{name: "another one", damage: `UPDATE urdr_grants SET contract_id='other' WHERE name='view' AND shard=1`, want: []string{`"view" does not belong to every lane`}, listed: "view"},
		{name: "lanes without one", damage: `UPDATE urdr_grants SET contract_id='' WHERE name='view'`, want: []string{`"view" does not belong to every lane`}, listed: "view"},
		{name: "a relay with one", damage: `UPDATE urdr_grants SET contract_id='other' WHERE name='list'`, want: []string{`"list" is missing`}, listed: "list"},
		{name: "two", damage: `DELETE FROM urdr_cell_state WHERE ` + view + ` OR ` + action, want: []string{`"action" is missing`, `"view" is missing`}, listed: "action"},
		{name: "damaged, without lanes", damage: `WITH g AS (DELETE FROM urdr_grants) UPDATE urdr_cell_state SET value='bad' WHERE ` + view, want: []string{`"view" is damaged`}, listed: "view"},
		{name: "lost, without lanes", damage: `WITH g AS (DELETE FROM urdr_grants) DELETE FROM urdr_cell_state WHERE ` + action, want: []string{`"action" is missing`}},
		{name: "no lanes", damage: `DELETE FROM urdr_grants`},
		{name: "no lane on a shard", damage: `DELETE FROM urdr_grants WHERE shard=0`},
		// The unknown field 99 is from a newer version, which can go on.
		{name: "of a newer version", damage: `UPDATE urdr_cell_state SET value=value||'\x980601'::bytea WHERE ` + view},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			s := newPGStorage(t, postgrestest.Pool(t))
			open := func() urdr.Cell {
				t.Helper()
				cell, err := s.Open(ctx)
				if err != nil {
					t.Fatal(err)
				}
				return cell
			}
			handler := func(id string) []*v.GroupHandler {
				return []*v.GroupHandler{v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.Event", Cases: []string{"added"}, ProcessingId: id}.Build()}
			}
			start := func(cell urdr.Cell, name string) error {
				r := v.StartSubscriberRequest_builder{Subscriber: name}
				switch name {
				case "view":
					r.Contract = v.GroupContract_builder{View: true, Handlers: handler("")}.Build()
				case "action":
					r.Contract = v.GroupContract_builder{Handlers: handler("mail")}.Build()
				}
				_, err := cell.StartSubscriber(ctx, r.Build())
				return err
			}
			names := []string{"action", "list", "view"}
			cell := open()
			for _, name := range names {
				if err := start(cell, name); err != nil {
					t.Fatal(err)
				}
			}
			// A pause before the first start makes lanes that name no contract.
			if _, err := cell.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: "planned", Paused: true}.Build()); err != nil {
				t.Fatal(err)
			}
			if _, err := s.pool.Exec(ctx, c.damage); err != nil {
				t.Fatal(err)
			}
			r, report := s.isolate(t)
			matches := slices.EqualFunc(report.Problems, c.want, func(p recovery.Problem, want string) bool {
				return p.Check == "progress" && strings.Contains(p.Detail, want)
			})
			if !matches {
				t.Fatalf("problems %+v, want %q", report.Problems, c.want)
			}
			if c.want == nil {
				if err := r.Resume(ctx, approval(report)); err != nil {
					t.Fatal(err)
				}
				if c.name != "of a newer version" {
					cell = open()
					for _, name := range names {
						if err := start(cell, name); err != nil {
							t.Errorf("starting %q: %v", name, err)
						}
					}
				}
				return
			}
			if err := r.Resume(ctx, approval(report)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
				t.Fatal("resumed:", err)
			}
			if c.listed != "" && !slices.Contains(report.Subscribers, c.listed) {
				t.Errorf("subscribers %q", report.Subscribers)
			}
		})
	}
}

func TestTrackedViewErasures(t *testing.T) {
	viewtest.RunErasures(t, func(t *testing.T) celltest.Storage { return newPGStorage(t, postgrestest.Pool(t)) })
}
