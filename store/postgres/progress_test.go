package postgres_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/store/postgres"
)

// statementGaps counts the statements of a read and runs move once, after the
// one numbered at.
type statementGaps struct {
	statements, at int
	move           func()
}

func (*statementGaps) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (g *statementGaps) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {
	if g.statements++; g.statements == g.at && g.move != nil {
		g.move()
	}
}

// progressFixture is a Cell with one shard and one stream. Its reader reports
// to gaps, and everything else goes through a Cell of another pool.
type progressFixture struct {
	urdr.Cell
	t      *testing.T
	pool   *pgxpool.Pool
	reader urdr.Cell
	gaps   *statementGaps
	// events is how many events the stream has, and first where it begins.
	events uint64
	first  string
}

func newProgressFixture(t *testing.T) *progressFixture {
	t.Helper()
	gaps := &statementGaps{}
	traced := tracedPool(t, gaps)
	t.Cleanup(traced.Close)
	cfg := traced.Config()
	cfg.ConnConfig.Tracer = nil
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	f := &progressFixture{t: t, pool: pool, gaps: gaps}
	if f.Cell, err = postgres.NewCell(t.Context(), pool, postgres.WithShards(1)); err != nil {
		t.Fatal(err)
	}
	if f.reader, err = postgres.NewCell(t.Context(), traced, postgres.WithShards(1)); err != nil {
		t.Fatal(err)
	}
	f.first = f.add()
	f.add()
	return f
}

// add appends an event to the stream and returns its position.
func (f *progressFixture) add() string {
	f.t.Helper()
	out, err := f.CommitDecision(f.t.Context(), v.CommitDecisionRequest_builder{
		StreamType: "account", StreamId: "1", ExpectedVersion: f.events, Command: "deposit", CommandId: fmt.Sprint(f.events),
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "deposited"}.Build()},
	}.Build())
	if err != nil {
		f.t.Fatal(err)
	}
	f.events++
	return tokens.End(f.t, out.GetToken())
}

func (f *progressFixture) start(name string) {
	f.t.Helper()
	if _, err := f.StartSubscriber(f.t.Context(), v.StartSubscriberRequest_builder{Subscriber: name}.Build()); err != nil {
		f.t.Fatal(err)
	}
}

// pull expects a grant of this many events.
func (f *progressFixture) pull(name string, events uint64) string {
	f.t.Helper()
	d, err := f.PullDelivery(f.t.Context(), v.PullDeliveryRequest_builder{Subscriber: name, MaxParked: 1}.Build())
	if err != nil {
		f.t.Fatal(err)
	}
	if n := uint64(len(d.GetGrant().GetRecords())); n != events {
		f.t.Fatalf("%s got %d events, want %d", name, n, events)
	}
	return d.GetGrant().GetGrantId()
}

// park fails the first event, so that name holds the whole stream and its lane
// has passed one event. The retry waits for catchUp, however long that takes.
func (f *progressFixture) park(name string) {
	f.t.Helper()
	_, err := f.Ack(f.t.Context(), v.AckRequest_builder{Subscriber: name, GrantId: f.pull(name, f.events), ThroughPosition: f.first,
		Park: []*v.ParkedEvent{v.ParkedEvent_builder{Position: f.first, Error: "unlucky"}.Build()}}.Build())
	if err != nil {
		f.t.Fatal(err)
	}
	if _, err := f.pool.Exec(f.t.Context(), `UPDATE urdr_grants SET retry_at='infinity' WHERE name=$1`, name); err != nil {
		f.t.Fatal(err)
	}
	f.passed(name, 1)
}

// pass moves the lane over the other events of the parked stream.
func (f *progressFixture) pass(name string) {
	f.t.Helper()
	f.pull(name, 0)
	f.passed(name, f.events)
}

// catchUp handles all events of the parked stream. Resuming makes them due.
func (f *progressFixture) catchUp(name string) {
	f.t.Helper()
	for _, paused := range []bool{true, false} {
		if _, err := f.PauseSubscriber(f.t.Context(), v.PauseSubscriberRequest_builder{Subscriber: name, Paused: paused}.Build()); err != nil {
			f.t.Fatal(err)
		}
	}
	if _, err := f.Ack(f.t.Context(), v.AckRequest_builder{Subscriber: name, GrantId: f.pull(name, f.events)}.Build()); err != nil {
		f.t.Fatal(err)
	}
}

func (f *progressFixture) passed(name string, events uint64) {
	f.t.Helper()
	var checkpoint uint64
	if err := f.pool.QueryRow(f.t.Context(), `SELECT checkpoint FROM urdr_grants WHERE name=$1`, name).Scan(&checkpoint); err != nil || checkpoint != events {
		f.t.Fatalf("the lane of %s is at %d (%v), want %d", name, checkpoint, err, events)
	}
}

// counts is what a read says about one subscriber.
type counts struct {
	total, behind uint64
	parked        int
	lag           bool
}

func (f *progressFixture) read(names []string) []counts {
	f.t.Helper()
	ps, err := f.reader.SubscriberProgress(f.t.Context(), names)
	if err != nil {
		f.t.Fatal(err)
	}
	var out []counts
	for i, p := range ps {
		if p.Name != names[i] {
			f.t.Fatalf("progress %d is of %s, want %s", i, p.Name, names[i])
		}
		out = append(out, counts{p.TotalEvents, p.Behind, p.Parked, p.Lag > 0})
	}
	return out
}

// Whatever commits between two statements of a read, the read reports the
// progress of all subscribers as it was at one time.
func TestSubscriberProgressIsReadAtOneTime(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		// set prepares each of two subscribers and move changes it.
		set, move func(*progressFixture, string)
		// then follows the moves of both.
		then func(*progressFixture)
		// These are the counts of both, for a stream of n events before the move.
		before, after func(n uint64) counts
	}{
		"lanes pass held events": {
			set:    (*progressFixture).park,
			move:   (*progressFixture).pass,
			before: func(n uint64) counts { return counts{n, n, 1, true} },
			after:  func(n uint64) counts { return counts{n, n, 1, true} },
		},
		"parked streams catch up": {
			set:    func(f *progressFixture, name string) { f.park(name); f.pass(name) },
			move:   (*progressFixture).catchUp,
			before: func(n uint64) counts { return counts{n, n, 1, true} },
			after:  func(n uint64) counts { return counts{n, 0, 0, false} },
		},
		"parked streams catch up before a new event": {
			set:    func(f *progressFixture, name string) { f.park(name); f.pass(name) },
			move:   (*progressFixture).catchUp,
			then:   func(f *progressFixture) { f.add() },
			before: func(n uint64) counts { return counts{n, n, 1, true} },
			after:  func(n uint64) counts { return counts{n + 1, 1, 0, true} },
		},
		"streams are parked": {
			set:    func(*progressFixture, string) {},
			move:   (*progressFixture).park,
			before: func(n uint64) counts { return counts{n, n, 0, true} },
			after:  func(n uint64) counts { return counts{n, n, 1, true} },
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newProgressFixture(t)
			// New subscribers read the same log for each gap, until a read
			// ends before it reaches the gap.
			for gap := 1; ; gap++ {
				busy := []string{fmt.Sprintf("ledger-%d", gap), fmt.Sprintf("mail-%d", gap)}
				idle := fmt.Sprintf("index-%d", gap)
				names := []string{busy[0], idle, busy[1]}
				for _, name := range names {
					f.start(name)
				}
				for _, name := range busy {
					tc.set(f, name)
				}
				n, moved := f.events, false
				before := []counts{tc.before(n), {n, n, 0, true}, tc.before(n)}
				if got := f.read(names); !slices.Equal(got, before) {
					t.Fatalf("progress = %+v before the move, want %+v", got, before)
				}
				*f.gaps = statementGaps{at: gap, move: func() {
					for _, name := range busy {
						tc.move(f, name)
					}
					if tc.then != nil {
						tc.then(f)
					}
					moved = true
				}}
				got := f.read(names)
				f.gaps.move = nil
				if !moved {
					if gap == 1 {
						t.Fatal("no statement was traced")
					}
					return
				}
				after := []counts{tc.after(n), {f.events, f.events, 0, true}, tc.after(n)}
				if !slices.Equal(got, before) && !slices.Equal(got, after) {
					t.Errorf("progress = %+v with a move after statement %d of %d, want %+v or %+v", got, gap, f.gaps.statements, before, after)
				}
				if got := f.read(names); !slices.Equal(got, after) {
					t.Fatalf("progress = %+v after the move, want %+v", got, after)
				}
			}
		})
	}
}

// Without parked streams, one statement reads any number of subscribers.
func TestSubscriberProgressTakesOneStatement(t *testing.T) {
	t.Parallel()
	f := newProgressFixture(t)
	names := []string{"ledger", "mail", "index"}
	for _, name := range names {
		f.start(name)
	}
	f.park("ledger")
	f.pass("ledger")
	f.catchUp("ledger")
	*f.gaps = statementGaps{}
	if got, want := f.read(names), []counts{{2, 0, 0, false}, {2, 2, 0, true}, {2, 2, 0, true}}; !slices.Equal(got, want) || f.gaps.statements != 1 {
		t.Fatalf("progress = %+v in %d statements, want %+v in one", got, f.gaps.statements, want)
	}
}
