package urdr_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// sqlLog keeps the text of every statement its pool sends, in a span or not.
type sqlLog struct {
	mu   sync.Mutex
	sent []string
}

func (l *sqlLog) add(sql string) {
	l.mu.Lock()
	l.sent = append(l.sent, sql)
	l.mu.Unlock()
}

func (l *sqlLog) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	l.add(d.SQL)
	return ctx
}
func (*sqlLog) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
func (l *sqlLog) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}
func (l *sqlLog) TraceBatchQuery(_ context.Context, _ *pgx.Conn, d pgx.TraceBatchQueryData) {
	l.add(d.SQL)
}
func (*sqlLog) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

// with counts the statements sent so far whose text has part.
func (l *sqlLog) with(part string) (n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, sql := range l.sent {
		if strings.Contains(sql, part) {
			n++
		}
	}
	return n
}

func (l *sqlLog) option() []poolOption {
	return []poolOption{func(cfg *pgxpool.Config) { cfg.ConnConfig.Tracer = l }}
}

// A reactor's round tells whether the reactor is paused, so a reactor does
// not list the paused reactors each time it is woken.
func TestAReactorDoesNotListThePausedBeforeItsRounds(t *testing.T) {
	t.Parallel()
	log := &sqlLog{}
	tr := newFixtureWith(t, own, log.option())
	var reacted atomic.Int64
	urdr.React(urdr.NewReactor(tr.app, "bonus"), tr.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		reacted.Add(1)
		return nil
	})
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	ctx := t.Context()
	const n = 20
	for i := range n {
		if _, err := tr.deposit.Execute(ctx, depositReq(fmt.Sprint(i), 1)); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the reactions", func() bool { return reacted.Load() == n })
	if log.with("INSERT INTO urdr_followers") == 0 {
		t.Fatal("no statement of a round was recorded: the test sees no statements")
	}
	if got := log.with("FROM urdr_paused ORDER BY name"); got != 0 {
		t.Errorf("the reactor listed the paused reactors %d times for %d events, want never", got, n)
	}
}
