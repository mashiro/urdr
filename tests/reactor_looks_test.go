package urdr_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

// sqlLog keeps the text of every statement its pool sends, in a span or not.
type sqlLog struct {
	mu   sync.Mutex
	sent []string
	// args has each statement's first argument, when that is a string.
	args []string
}

func (l *sqlLog) add(sql string, args []any) {
	first := ""
	if len(args) > 0 {
		first, _ = args[0].(string)
	}
	l.mu.Lock()
	l.sent, l.args = append(l.sent, sql), append(l.args, first)
	l.mu.Unlock()
}

func (l *sqlLog) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	l.add(d.SQL, d.Args)
	return ctx
}
func (*sqlLog) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
func (l *sqlLog) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}
func (l *sqlLog) TraceBatchQuery(_ context.Context, _ *pgx.Conn, d pgx.TraceBatchQueryData) {
	l.add(d.SQL, d.Args)
}
func (*sqlLog) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

// startingWith counts the statements that begin with prefix, leading
// space aside.
func (l *sqlLog) startingWith(prefix string) (n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, sql := range l.sent {
		if strings.HasPrefix(strings.TrimSpace(sql), strings.TrimSpace(prefix)) {
			n++
		}
	}
	return n
}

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
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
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

// A reactor that knows where it is on a shard has the events its own
// process appended after that as a read would give them: it reacts to them
// with no read, and its progress is the one round trip.
func TestAReactorDoesNotReadItsProcesssEvents(t *testing.T) {
	t.Parallel()
	log := &sqlLog{}
	tr := newFixtureWith(t, own, log.option())
	var mu sync.Mutex
	var amounts []int64
	var unstamped int
	urdr.React(urdr.NewReactor(tr.app, "bonus", urdr.WithWorkers(1)), tr.accounts, func(_ context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		mu.Lock()
		defer mu.Unlock()
		amounts = append(amounts, r.Event.GetDeposited().GetAmount())
		if r.RecordedAt.IsZero() || r.ID != "a" || r.Version != uint64(len(amounts)) {
			unstamped++
		}
		return nil
	})
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	ctx := t.Context()
	reacted := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(amounts)
	}
	deposit := func(amount int64) {
		t.Helper()
		was := reacted()
		if _, err := tr.deposit.Execute(ctx, depositReq("a", amount)); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the reaction", func() bool { return reacted() == was+1 })
	}
	// One account, so one shard, which the reactor is on after the first.
	settled(t, log, func() { deposit(1) })
	const reading, progress = "EXISTS (SELECT 1 FROM urdr_paused WHERE name = $1),", "urdr: another process recorded the progress"
	reads, recorded, was := log.with(reading), log.with(progress), reacted()
	const n = 20
	for i := range n {
		deposit(int64(100 + i))
	}
	urdrtest.Settle(t, tr.app)
	// The store's poll can tell of an event before the process has noted
	// that it appended it: the reactor reads that one.
	if got := log.with(reading) - reads; got > n/2 {
		t.Errorf("the reactor read %d rounds for %d events of its process, want few or none", got, n)
	}
	if got := log.with(progress) - recorded; got == 0 {
		t.Errorf("the reactor recorded no progress for %d events: the log does not see its statements", n)
	}
	mu.Lock()
	defer mu.Unlock()
	for i, amount := range amounts[was:] {
		if amount != int64(100+i) {
			t.Fatalf("the reactions after the first were to deposits of %v, want 100 and on in their order", amounts[was:])
		}
	}
	if unstamped != 0 {
		t.Errorf("%d reactions had an event without its time, stream or version", unstamped)
	}
}

// A reaction that writes nothing with its progress records it in one
// statement, which forgets the shard's failures and tells of a pause too.
func TestAReactionsProgressIsOneStatement(t *testing.T) {
	t.Parallel()
	log := &sqlLog{}
	tr := newFixtureWith(t, own, log.option())
	var reacted atomic.Int32
	urdr.React(urdr.NewReactor(tr.app, "bonus", urdr.WithWorkers(1)), tr.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		reacted.Add(1)
		return nil
	})
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	const n = 10
	for i := range n {
		if _, err := tr.deposit.Execute(t.Context(), depositReq("a", int64(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the reactions", func() bool { return reacted.Load() == n })
	urdrtest.Settle(t, tr.app)
	if got := log.with("urdr: another process recorded the progress"); got == 0 {
		t.Fatal("no progress was recorded: the log does not see its statements")
	}
	for _, alone := range []string{"DELETE FROM urdr_failures", "SELECT EXISTS (SELECT 1 FROM urdr_paused WHERE name = $1)"} {
		if got := log.startingWith(alone); got != 0 {
			t.Errorf("%d statements beside the progress began with %q, want none", got, strings.TrimSpace(alone))
		}
	}
}

// A reactor that read its positions and found nothing left on a shard knows
// where it is there: it reacts to the first event its process appends to
// the shard with no read, on a shard that never had an event as on one that
// had some before the process started.
func TestAReactorDoesNotReadTheFirstEventOnAShardItHadCaughtUpOn(t *testing.T) {
	t.Parallel()
	log := &sqlLog{}
	tr := newFixtureWith(t, own, log.option())
	tr.migrate(t)
	const reading = "EXISTS (SELECT 1 FROM urdr_paused WHERE name = $1),"
	const accounts = 12
	run := func(f *fixture, round int) {
		t.Helper()
		var reacted atomic.Int32
		urdr.React(urdr.NewReactor(f.app, "bonus", urdr.WithWorkers(1)), f.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
			reacted.Add(1)
			return nil
		})
		const positions = "LEFT JOIN urdr_followers"
		before := log.with(positions)
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); f.app.Run(ctx) }()
		defer func() { stop(); <-done }()
		// Caught up on every shard, with its positions read: once it has its
		// shards, and once more when the process listens for notices.
		urdrtest.Settle(t, f.app)
		eventually(t, "the reactor's read of its positions", func() bool { return log.with(positions) > before })
		for last, since := log.with(positions), time.Now(); time.Since(since) < 300*time.Millisecond; time.Sleep(10 * time.Millisecond) {
			if now := log.with(positions); now != last {
				last, since = now, time.Now()
			}
		}
		reads := log.with(reading)
		for i := range accounts {
			if _, err := f.deposit.Execute(t.Context(), depositReq(fmt.Sprintf("account-%d", i), 1)); err != nil {
				t.Fatal(err)
			}
		}
		eventually(t, "the reactions", func() bool { return int(reacted.Load()) == accounts })
		urdrtest.Settle(t, f.app)
		// The store's poll can tell of an event before the process has noted
		// that it appended it: the reactor reads that one.
		if got := log.with(reading) - reads; got > accounts/3 {
			t.Errorf("process %d: the reactor read %d rounds for the first %d events of its process on shards it had caught up on, want few or none", round, got, accounts)
		}
	}
	run(tr, 1)
	// Another process, on shards that have events.
	again := newFixtureFor(tr.db, tr.another)
	run(again, 2)
}

// A reaction to an event its process appended, with no read, is to the event
// a read would give: decoded from what was stored, and through the stream's
// upcaster.
func TestAReactionWithNoReadIsToTheUpcastEvent(t *testing.T) {
	t.Parallel()
	log := &sqlLog{}
	tr := newFixtureWith(t, own, log.option())
	// A withdrawal is read as a deposit of nothing.
	tr.accounts.Upcast(func(e *testv1.AccountEvent) *testv1.AccountEvent {
		if e.HasWithdrawn() {
			return testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{}.Build()}.Build()
		}
		return e
	})
	var deposits, withdrawals atomic.Int64
	urdr.React(urdr.NewReactor(tr.app, "bonus", urdr.WithWorkers(1)), tr.accounts, func(_ context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		if r.Event.HasWithdrawn() {
			withdrawals.Add(1)
		}
		deposits.Add(1)
		return nil
	})
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	ctx := t.Context()
	settled(t, log, func() {
		was := deposits.Load()
		if _, err := tr.deposit.Execute(ctx, depositReq("a", 100)); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the reaction", func() bool { return deposits.Load() == was+1 })
	})
	const reading = "EXISTS (SELECT 1 FROM urdr_paused WHERE name = $1),"
	reads, was := log.with(reading), deposits.Load()
	const n = 10
	for i := range n {
		if _, err := tr.withdraw.Execute(ctx, withdrawReq("a", 1)); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the reaction to a withdrawal", func() bool { return deposits.Load() == was+int64(i)+1 })
	}
	if withdrawals.Load() != 0 {
		t.Errorf("%d reactions were to a withdrawal as the command made it, want every one upcast", withdrawals.Load())
	}
	if got := log.with(reading) - reads; got == n {
		t.Errorf("the reactor read a round for each of %d events: the test is not of a reaction with no read", n)
	}
}

// A reactor paused by its own process reacts to nothing after Pause
// returns, the events its process appends neither, which it would not read.
func TestAReactorPausedByItsProcessDoesNotReactToItsProcesssEvents(t *testing.T) {
	t.Parallel()
	log := &sqlLog{}
	tr := newFixtureWith(t, own, log.option())
	var reacted atomic.Int64
	r := urdr.NewReactor(tr.app, "bonus", urdr.WithWorkers(1))
	urdr.React(r, tr.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		reacted.Add(1)
		return nil
	})
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	ctx := awaitCtx(t)
	deposit := func() {
		t.Helper()
		if _, err := tr.deposit.Execute(ctx, depositReq("a", 1)); err != nil {
			t.Fatal(err)
		}
	}
	settled(t, log, func() {
		was := reacted.Load()
		deposit()
		eventually(t, "the reaction", func() bool { return reacted.Load() == was+1 })
	})
	// The reactor knows where it is: it would react to the next with no read.
	for range 3 {
		was := reacted.Load()
		deposit()
		eventually(t, "the reaction", func() bool { return reacted.Load() == was+1 })
	}
	was := reacted.Load()
	if err := r.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	deposit()
	deposit()
	urdrtest.Settle(t, tr.app)
	status, err := tr.app.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := reacted.Load() - was; got != 0 || len(status.Reactors) != 1 || status.Reactors[0].Behind != 2 {
		t.Fatalf("the paused reactor reacted %d times and is behind as %+v; want no reaction and the two events behind", got, status.Reactors)
	}
	if err := r.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reactions once resumed", func() bool { return reacted.Load() == was+2 })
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

// A reactor whose handlers take one case of a stream's events passes the
// others its own process appended in one statement each, with no round: no
// handler runs for them, and Await returns for them.
func TestAReactorPassesTheEventsNoHandlerTakesInOneStatement(t *testing.T) {
	t.Parallel()
	log := &sqlLog{}
	tr := newFixtureWith(t, own, log.option())
	var deposits, any atomic.Int64
	r := urdr.NewReactor(tr.app, "deposits", urdr.WithWorkers(1))
	urdr.ReactTo(r, tr.accounts, (*testv1.AccountEvent).GetDeposited, func(context.Context, urdr.Reaction[*testv1.AccountEvent], *testv1.Deposited) error {
		deposits.Add(1)
		return nil
	})
	// A reactor with a handler of every case takes them all.
	urdr.React(urdr.NewReactor(tr.app, "all", urdr.WithWorkers(1)), tr.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		any.Add(1)
		return nil
	})
	// So does one whose accessor cannot be asked which cases it takes: it
	// panics on the empty message of a case.
	urdr.ReactTo(urdr.NewReactor(tr.app, "careful", urdr.WithWorkers(1)), tr.accounts,
		func(e *testv1.AccountEvent) *testv1.Deposited {
			if e.HasWithdrawn() && e.GetWithdrawn().GetAmount() == 0 {
				panic("a withdrawal of nothing")
			}
			return e.GetDeposited()
		},
		func(context.Context, urdr.Reaction[*testv1.AccountEvent], *testv1.Deposited) error { return nil })
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	ctx := awaitCtx(t)
	res, err := tr.deposit.Execute(ctx, depositReq("a", 100))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Await(ctx, res.Token); err != nil {
		t.Fatal(err)
	}
	// A reactor that reads its positions, as when its process begins to
	// listen, takes a round for what they tell it is behind on.
	// Await reads the reactor's positions itself, so it is not what waits.
	settled(t, log, func() {
		was := deposits.Load()
		if _, err := tr.deposit.Execute(ctx, depositReq("a", 1)); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the reaction to a deposit", func() bool { return deposits.Load() == was+1 })
	})
	urdrtest.Settle(t, tr.app)
	const progress, passing = "urdr: another process recorded the progress", "UPDATE urdr_followers SET seq = $3, updated_at = now()"
	sent := func(part, name string) int {
		log.mu.Lock()
		defer log.mu.Unlock()
		n := 0
		for i, sql := range log.sent {
			if strings.Contains(sql, part) && log.args[i] == name {
				n++
			}
		}
		return n
	}
	progressOf := func(name string) int { return sent(progress, name) }
	before, beforeAll, beforeCareful := progressOf("deposits"), progressOf("all"), progressOf("careful")
	reactions, taken := any.Load(), deposits.Load()
	passes := sent(passing, "deposits")
	const n = 10
	for range n {
		res, err := tr.withdraw.Execute(ctx, withdrawReq("a", 1))
		if err != nil {
			t.Fatal(err)
		}
		// The reactor passes the withdrawal, which Await waits for.
		if err := r.Await(ctx, res.Token); err != nil {
			t.Fatal(err)
		}
	}
	urdrtest.Settle(t, tr.app)
	// The store's poll can tell of an event before the process has noted
	// that it appended it: the reactor then passes that one in a round.
	got, recorded := sent(passing, "deposits")-passes, progressOf("deposits")-before
	if got == 0 || got+recorded != n || deposits.Load() != taken {
		t.Errorf("the reactor sent %d statements that pass events, recorded the progress of %d rounds and ran its handler %d times more for %d events it does not take; want a statement or a round for each, statements among them, and no reaction",
			got, recorded, deposits.Load()-taken, n)
	}
	if got := sent(passing, "all") + sent(passing, "careful"); got != 0 {
		t.Errorf("the reactors that take every case sent %d statements that pass events, want none", got)
	}
	if got := progressOf("all") - beforeAll; got == 0 || any.Load()-reactions != n {
		t.Errorf("the reactor of every case recorded its progress %d times and ran its handler %d times for %d events; want a reaction to each", got, any.Load()-reactions, n)
	}
	if got := progressOf("careful") - beforeCareful; got == 0 {
		t.Errorf("the reactor whose accessor panics on an empty message recorded no progress for %d events; want it to take every case", n)
	}
	if _, err := tr.deposit.Execute(ctx, depositReq("a", 5)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reaction to a deposit after the withdrawals", func() bool { return deposits.Load() == taken+1 })
}

// A paused reactor passes nothing, the events no handler takes neither:
// its position stays until it is resumed.
func TestAPausedReactorPassesNoEvent(t *testing.T) {
	t.Parallel()
	tr := newFixtureWith(t, own, nil)
	var deposits atomic.Int64
	r := urdr.NewReactor(tr.app, "deposits", urdr.WithWorkers(1))
	urdr.ReactTo(r, tr.accounts, (*testv1.AccountEvent).GetDeposited, func(context.Context, urdr.Reaction[*testv1.AccountEvent], *testv1.Deposited) error {
		deposits.Add(1)
		return nil
	})
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	ctx := awaitCtx(t)
	withdraw := func() string {
		t.Helper()
		res, err := tr.withdraw.Execute(ctx, withdrawReq("a", 1))
		if err != nil {
			t.Fatal(err)
		}
		return res.Token
	}
	res, err := tr.deposit.Execute(ctx, depositReq("a", 100))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Await(ctx, res.Token); err != nil {
		t.Fatal(err)
	}
	// The reactor passes a withdrawal while it runs.
	if err := r.Await(ctx, withdraw()); err != nil {
		t.Fatal(err)
	}
	if err := r.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	withdraw()
	last := withdraw()
	urdrtest.Settle(t, tr.app)
	status, err := tr.app.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Reactors) != 1 || status.Reactors[0].Behind != 2 {
		t.Fatalf("the paused reactor is behind as %+v, want the two withdrawals since it was paused", status.Reactors)
	}
	if err := r.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Await(ctx, last); err != nil {
		t.Fatal(err)
	}
	if deposits.Load() != 1 {
		t.Errorf("the handler ran %d times, want once for the deposit", deposits.Load())
	}
}

// An upcaster may give a stored event another case, and a function that is
// no accessor of a case may return a message for some of a case's events:
// the reactor passes none of the events either could take.
func TestAReactorPassesNoEventAnUpcasterOrAFunctionMayTake(t *testing.T) {
	t.Parallel()
	tr := newFixture(t)
	// A withdrawal is read as a deposit of nothing.
	tr.accounts.Upcast(func(e *testv1.AccountEvent) *testv1.AccountEvent {
		if e.HasWithdrawn() {
			return testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{}.Build()}.Build()
		}
		return e
	})
	var upcast, large atomic.Int64
	urdr.ReactTo(urdr.NewReactor(tr.app, "deposits"), tr.accounts, (*testv1.AccountEvent).GetDeposited,
		func(_ context.Context, _ urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
			if d.GetAmount() == 0 {
				upcast.Add(1)
			}
			return nil
		})
	urdr.ReactTo(urdr.NewReactor(tr.app, "large"), tr.accounts,
		func(e *testv1.AccountEvent) *testv1.Deposited {
			if d := e.GetDeposited(); d.GetAmount() > 50 {
				return d
			}
			return nil
		},
		func(context.Context, urdr.Reaction[*testv1.AccountEvent], *testv1.Deposited) error {
			large.Add(1)
			return nil
		})
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	ctx := t.Context()
	for _, amount := range []int64{100, 10} {
		if _, err := tr.deposit.Execute(ctx, depositReq("a", amount)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tr.withdraw.Execute(ctx, withdrawReq("a", 1)); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, tr.app)
	if upcast.Load() != 1 || large.Load() != 1 {
		t.Errorf("reactions to the withdrawal read as a deposit = %d, to the deposit over 50 = %d; want 1 and 1", upcast.Load(), large.Load())
	}
}

// Another process's event that the store sees while the process waits for
// an append of its own does not wait for that append: one that takes long
// would keep the reactors from the events of every other process.
func TestAnotherProcesssEventDoesNotWaitForASlowAppend(t *testing.T) {
	t.Parallel()
	_, another := testStore(t)
	slow, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	free := func() { once.Do(func() { close(release) }) }
	defer free()
	app := urdr.New(another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	// The append of a deposit to the slow account stays in flight.
	urdr.On(urdr.NewInline(app, "slow"), accounts, func(_ context.Context, _ store.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		if e.ID == "slow" {
			close(slow)
			<-release
		}
		return nil
	})
	var reacted atomic.Int32
	urdr.React(urdr.NewReactor(app, "bonus"), accounts, func(_ context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		if r.ID == "other" {
			reacted.Add(1)
		}
		return nil
	})
	deposit := testv1.NewAccountServiceDepositCommand(accounts, Account.Deposit)
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	urdrtest.Settle(t, app)
	done := make(chan error, 1)
	go func() {
		_, err := deposit.Execute(t.Context(), depositReq("slow", 1))
		done <- err
	}()
	<-slow
	// Another process appends meanwhile.
	other := urdr.New(another())
	elsewhere := testv1.NewAccountServiceDepositCommand(urdr.NewStream[Account, *testv1.AccountEvent](other, "account"), Account.Deposit)
	if _, err := elsewhere.Execute(t.Context(), depositReq("other", 1)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reaction to the other process's event while the append is in flight", func() bool { return reacted.Load() == 1 })
	free()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
