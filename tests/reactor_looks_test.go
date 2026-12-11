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

// settled runs own, which has the process append an event and waits for the
// reaction to it, until the reactor reads no positions for one: the process
// is listening by then, which makes a reactor read them once more.
func settled(t *testing.T, log *sqlLog, own func()) {
	t.Helper()
	for range 100 {
		before := log.with("LEFT JOIN urdr_followers")
		own()
		if log.with("LEFT JOIN urdr_followers") == before && before > 0 {
			return
		}
	}
	t.Fatal("the reactor kept reading its positions for its process's own events")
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

// A reactor knows the events its own process appended, and where the shards
// were when it last caught up: it reads its positions when it begins, and
// not again for each event.
func TestAReactorDoesNotReadItsPositionsForItsProcesssEvents(t *testing.T) {
	t.Parallel()
	log := &sqlLog{}
	tr := newFixtureWith(t, own, log.option())
	var reacted atomic.Int64
	// One worker has all the shards, and has read its positions before its
	// first reaction.
	urdr.React(urdr.NewReactor(tr.app, "bonus", urdr.WithWorkers(1)), tr.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		reacted.Add(1)
		return nil
	})
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	ctx := t.Context()
	deposit := func(from, to int) {
		t.Helper()
		for i := from; i < to; i++ {
			if _, err := tr.deposit.Execute(ctx, depositReq(fmt.Sprint(i), 1)); err != nil {
				t.Fatal(err)
			}
		}
		eventually(t, "the reactions", func() bool { return reacted.Load() == int64(to) })
	}
	const positions = "LEFT JOIN urdr_followers"
	done := 0
	settled(t, log, func() { deposit(done, done+1); done++ })
	before, rounds := log.with(positions), log.with("urdr: another process recorded the progress")
	deposit(done, done+20)
	if got := log.with(positions) - before; got != 0 {
		t.Errorf("the reactor read its positions %d times for 20 events of its process, want never", got)
	}
	// The events are the process's own: it asks the database for no heads.
	if got := log.with("FROM urdr_shards ORDER BY shard"); got != 0 {
		t.Errorf("the process read the shards' heads %d times, want never: its poll has them", got)
	}
	// A round may hold two events of a shard, and the progress of the last
	// reaction may be recorded after it: the count only shows that the log
	// sees the reactor's statements.
	if got := log.with("urdr: another process recorded the progress") - rounds; got == 0 {
		t.Error("the log has no progress of the reactor for 20 events: the test sees no such statements")
	}
}

// The events another process appended are not among the heads a process
// knows until the store tells of them: the process then reads all heads
// once, not each reactor its positions.
func TestAReactorLearnsOfAnotherProcesssEventsFromTheHeads(t *testing.T) {
	t.Parallel()
	log := &sqlLog{}
	tr := newFixtureWith(t, own, log.option())
	var reacted atomic.Int64
	urdr.React(urdr.NewReactor(tr.app, "bonus", urdr.WithWorkers(1)), tr.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		reacted.Add(1)
		return nil
	})
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	ctx := t.Context()
	var own int64
	settled(t, log, func() {
		own++
		if _, err := tr.deposit.Execute(ctx, depositReq(fmt.Sprint("own-", own), 1)); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the reaction to the process's own event", func() bool { return reacted.Load() == own })
	})
	const positions, heads = "LEFT JOIN urdr_followers", "SELECT shard, seq FROM urdr_shards"
	positionsBefore, headsBefore := log.with(positions), log.with(heads)
	other := newFixtureFor(tr.db, tr.another)
	const n = 20
	for i := range n {
		if _, err := other.deposit.Execute(ctx, depositReq(fmt.Sprint(i), 1)); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the reactions to the other process's events", func() bool { return reacted.Load() == own+n })
	if got := log.with(positions) - positionsBefore; got != 0 {
		t.Errorf("the reactor read its positions %d times for another process's events, want never", got)
	}
	// The store's poll saw the heads: the process reads them from it.
	if got := log.with(heads) - headsBefore; got != 0 {
		t.Errorf("the process read the shards' heads %d times for another process's events, want never: its poll has them", got)
	}
}

// A background view finds what it is behind on as a reactor does: from the
// heads its process knows, not from its positions each time it is woken.
func TestABackgroundViewDoesNotReadItsPositionsForItsProcesssEvents(t *testing.T) {
	t.Parallel()
	log := &sqlLog{}
	tr := newFixtureWith(t, own, log.option())
	var applied atomic.Int64
	totals := urdr.NewView(tr.app, "bg_totals",
		urdr.BackgroundMode[*testv1.DomainTotalsView](),
		urdr.WithViewWorkers[*testv1.DomainTotalsView](1),
	)
	urdr.Project(totals, tr.accounts, func(_ context.Context, w *urdr.ViewTx[*testv1.DomainTotalsView], e urdr.Envelope[*testv1.AccountEvent]) error {
		w.Put(e.ID, testv1.DomainTotalsView_builder{Domain: e.ID, AccountCount: 1}.Build())
		applied.Add(1)
		return nil
	})
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	ctx := t.Context()
	done := int64(0)
	deposit := func(n int64) {
		t.Helper()
		for range n {
			done++
			if _, err := tr.deposit.Execute(ctx, depositReq(fmt.Sprint(done), 1)); err != nil {
				t.Fatal(err)
			}
			eventually(t, "the view's row", func() bool { return applied.Load() >= done })
		}
	}
	const positions = "LEFT JOIN urdr_followers"
	settled(t, log, func() { deposit(1) })
	before, was := log.with(positions), applied.Load()
	deposit(20)
	if got := log.with(positions) - before; got != 0 {
		t.Errorf("the view read its positions %d times for 20 events of its process, want never", got)
	}
	if applied.Load() == was {
		t.Error("the view applied no event: the test sees no such statements")
	}

	// Another process's events reach the view through the heads the store
	// saw, again without a read of the positions.
	other := newFixtureFor(tr.db, tr.another)
	before, was = log.with(positions), applied.Load()
	for i := range 20 {
		if _, err := other.deposit.Execute(ctx, depositReq(fmt.Sprint("other-", i), 1)); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the other process's events in the view", func() bool { return applied.Load() >= was+20 })
	if got := log.with(positions) - before; got != 0 {
		t.Errorf("the view read its positions %d times for another process's events, want never", got)
	}

	// A rebuild puts the view behind on shards whose heads did not move:
	// the view reads its positions again, and applies every event again.
	was = applied.Load()
	if err := totals.Rebuild(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, "every event in the rebuilt view", func() bool { return applied.Load() >= was+done+20 })
}
