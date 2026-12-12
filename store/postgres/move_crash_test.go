package postgres_test

import (
	"context"
	"errors"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// Exit after both cell commits but before the directory records "copied".
// The child loses the uncommitted directory lock and all process state.
type exitBeforeJournal struct{}

func (exitBeforeJournal) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if strings.Contains(d.SQL, "UPDATE urdr_routes SET cell=") {
		os.Exit(87)
	}
	return ctx
}
func (exitBeforeJournal) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestResumePartitionAfterProcessExit(t *testing.T) {
	ctx := t.Context()
	m := postgres.Move{Key: "hot", From: "a", To: "b"}
	if os.Getenv("URDR_TEST_MOVE_CHILD") == "1" {
		connect := func(name string) *postgres.Store {
			cfg, err := pgxpool.ParseConfig(os.Getenv("URDR_TEST_MOVE_" + name))
			if err != nil {
				t.Fatal(err)
			}
			if name == "DIR" {
				cfg.ConnConfig.Tracer = exitBeforeJournal{}
			}
			pool, err := pgxpool.NewWithConfig(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pool.Close)
			return postgres.New(pool)
		}
		p, err := postgres.OpenPartitions(ctx, connect("DIR"), "carts", "cart", map[string]*postgres.Store{"a": connect("A"), "b": connect("B")})
		if err != nil {
			t.Fatal(err)
		}
		t.Fatalf("move returned without exiting: %v", p.Move(ctx, m))
	}
	t.Parallel()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	if _, err := a.Append(ctx, keyedAppend("hot", 0, "k", "added"), nil); err != nil {
		t.Fatal(err)
	}
	p, err := postgres.OpenPartitions(ctx, dir, "carts", "cart", map[string]*postgres.Store{"a": a, "b": b})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = p.Advance(ctx, m); err != nil {
		t.Fatal(err)
	}
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestResumePartitionAfterProcessExit$")
	child.Env = append(os.Environ(), "URDR_TEST_MOVE_CHILD=1")
	for name, s := range map[string]*postgres.Store{"DIR": dir, "A": a, "B": b} {
		config := postgres.Pool(s).Config()
		u, err := url.Parse(config.ConnString())
		if err != nil {
			t.Fatal(err)
		}
		u.Path = "/" + config.ConnConfig.Database
		child.Env = append(child.Env, "URDR_TEST_MOVE_"+name+"="+u.String())
	}
	output, err := child.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 87 {
		t.Fatalf("child: %v %s", err, output)
	}
	for _, c := range []*postgres.Store{a, b} {
		if _, err := c.Append(ctx, keyedAppend("hot", 1, "late", "item"), nil); err == nil {
			t.Fatal("unfenced writer")
		}
	}
	if err := p.Move(ctx, m); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Append(ctx, keyedAppend("hot", 1, "next", "item"), nil); err != nil {
		t.Fatal(err)
	}
}
