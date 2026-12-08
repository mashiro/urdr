package urdr_test

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/coord/coordtest"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

// named returns the ended spans with the name.
func (tr *traced) named(name string) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, s := range tr.spans.Ended() {
		if s.Name() == name {
			out = append(out, s)
		}
	}
	return out
}

// spanWhere returns an ended span with the name that ok accepts, failing
// the test when there is none within ten seconds.
func (tr *traced) spanWhere(t *testing.T, name string, ok func(sdktrace.ReadOnlySpan) bool) sdktrace.ReadOnlySpan {
	t.Helper()
	var found sdktrace.ReadOnlySpan
	eventually(t, "a span named "+name+" as wanted", func() bool {
		for _, s := range tr.named(name) {
			if ok(s) {
				found = s
				return true
			}
		}
		return false
	})
	return found
}

// linksTo reports whether the span has a link to the other span.
func linksTo(s sdktrace.ReadOnlySpan, other trace.SpanContext) bool {
	return slices.ContainsFunc(s.Links(), func(l sdktrace.Link) bool {
		return l.SpanContext.TraceID() == other.TraceID() && l.SpanContext.SpanID() == other.SpanID()
	})
}

// linksToTrace reports whether the span has a link into the trace.
func linksToTrace(s sdktrace.ReadOnlySpan, id trace.TraceID) bool {
	return slices.ContainsFunc(s.Links(), func(l sdktrace.Link) bool { return l.SpanContext.TraceID() == id })
}

// isRoot reports whether the span has no parent.
func isRoot(s sdktrace.ReadOnlySpan) bool { return !s.Parent().IsValid() }

func TestABackgroundProjectionsRoundIsTraced(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	ledger := urdr.NewBackground(tr.app, "ledger")
	urdr.On(ledger, tr.accounts, func(_ context.Context, w *urdr.Writes, e urdr.Envelope[*testv1.AccountEvent]) error {
		w.Exec(`SELECT $1::bigint`, int64(e.Position))
		return nil
	})
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	ctx, request := tr.tracer.Start(context.Background(), "request")
	res, err := tr.deposit.Execute(ctx, depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	request.End()
	urdrtest.Settle(t, tr.app)

	command := tr.span(t, "urdr.command urdrtest.v1.DepositRequest")
	// The round that read the event: a trace of its own, linked to the
	// command that appended it.
	round := tr.spanWhere(t, "urdr.advance ledger", func(s sdktrace.ReadOnlySpan) bool {
		return attr(s, "urdr.position").AsInt64() == int64(res.Position)
	})
	if !isRoot(round) || round.SpanContext().TraceID() == request.SpanContext().TraceID() {
		t.Error("the round is not a trace of its own")
	}
	if !linksTo(round, command.SpanContext()) {
		t.Errorf("the round has the links %v, want one to the command that appended its event", round.Links())
	}
	if attr(round, "urdr.projection").AsString() != "ledger" || attr(round, "urdr.events").AsInt64() != 1 ||
		attr(round, "urdr.statements").AsInt64() != 1 {
		t.Errorf("the round's attributes = %v, want the projection, one event and the statement its handler queued", round.Attributes())
	}
	// The event's span stays the command's child, and links to the round
	// it was applied in.
	project := tr.span(t, "urdr.project ledger")
	if project.Parent().SpanID() != command.SpanContext().SpanID() {
		t.Error("urdr.project is not a child of the command")
	}
	if !linksTo(project, round.SpanContext()) {
		t.Errorf("urdr.project has the links %v, want one to its round", project.Links())
	}
	// A round of each projection that read events, and no other.
	for _, s := range tr.named("urdr.advance ledger") {
		if attr(s, "urdr.events").AsInt64() == 0 {
			t.Error("a round that read no event left a span")
		}
	}
}

func TestAReactorsRoundIsTraced(t *testing.T) {
	t.Parallel()
	t.Run("own lease", func(t *testing.T) { reactorsRoundIsTraced(t, own, false) })
	// Under one of the store's Leases, the lease has spans of its own.
	t.Run("leases", func(t *testing.T) {
		leases := &coordtest.SharedLeases{}
		reactorsRoundIsTraced(t, func() (coord.Signal, coord.Leases) { return nil, leases }, true)
	})
}

func reactorsRoundIsTraced(t *testing.T, c components, leased bool) {
	t.Parallel()
	tr := newTracedWith(t, c, nil)
	urdr.React(urdr.NewReactor(tr.app, "bonus"), tr.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error { return nil })
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	ctx, request := tr.tracer.Start(context.Background(), "request")
	res, err := tr.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	request.End()
	urdrtest.Settle(t, tr.app)

	command := tr.span(t, "urdr.command urdrtest.v1.OpenRequest")
	round := tr.spanWhere(t, "urdr.advance bonus", func(s sdktrace.ReadOnlySpan) bool {
		return attr(s, "urdr.position").AsInt64() == int64(res.Position)
	})
	if !isRoot(round) || !linksTo(round, command.SpanContext()) {
		t.Errorf("the round has the parent %v and the links %v, want none and a link to the command", round.Parent(), round.Links())
	}
	if attr(round, "urdr.reactor").AsString() != "bonus" || attr(round, "urdr.events").AsInt64() != 1 {
		t.Errorf("the round's attributes = %v, want the reactor and one event", round.Attributes())
	}
	reaction := tr.span(t, "urdr.react bonus")
	if reaction.Parent().SpanID() != command.SpanContext().SpanID() || !linksTo(reaction, round.SpanContext()) {
		t.Errorf("urdr.react has the parent %v and the links %v, want the command and a link to its round", reaction.Parent(), reaction.Links())
	}
	if leased {
		// The lease the round holds is taken and released inside it.
		for _, name := range []string{"urdr.lease.acquire", "urdr.lease.release"} {
			lease := tr.spanWhere(t, name, func(s sdktrace.ReadOnlySpan) bool {
				return s.Parent().SpanID() == round.SpanContext().SpanID()
			})
			if got := attr(lease, "urdr.lease").AsString(); got != "urdr:follower:bonus" {
				t.Errorf("%s names the lease %q", name, got)
			}
		}
	}
}

func TestAReactorPartitionsRoundNamesItsPartition(t *testing.T) {
	t.Parallel()
	tr := newTracedOn(t, func(trace.TracerProvider) []postgrestest.Option {
		return []postgrestest.Option{postgrestest.MaxConns(16)}
	})
	urdr.React(urdr.NewReactor(tr.app, "bonus", urdr.WithPartitions(2)), tr.accounts,
		func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error { return nil })
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	if _, err := tr.open.Execute(t.Context(), openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, tr.app)

	for i, name := range []string{"urdr.advance bonus#0/2", "urdr.advance bonus#1/2"} {
		round := tr.span(t, name)
		if attr(round, "urdr.reactor").AsString() != "bonus" || attr(round, "urdr.partition").AsInt64() != int64(i) {
			t.Errorf("%s has the attributes %v, want the reactor and partition %d", name, round.Attributes(), i)
		}
	}
}

func TestARelaysRoundIsTheParentOfItsPublish(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	b := &broker{}
	urdr.Publish(urdr.NewRelay(tr.app, "broker", b), tr.accounts)
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	ctx, request := tr.tracer.Start(context.Background(), "request")
	res, err := tr.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	request.End()
	urdrtest.Settle(t, tr.app)

	round := tr.spanWhere(t, "urdr.advance broker", func(s sdktrace.ReadOnlySpan) bool {
		return attr(s, "urdr.position").AsInt64() == int64(res.Position)
	})
	if !isRoot(round) || !linksToTrace(round, request.SpanContext().TraceID()) {
		t.Errorf("the round has the parent %v and the links %v, want none and a link to the command", round.Parent(), round.Links())
	}
	published := tr.span(t, "urdr.publish broker")
	if published.Parent().SpanID() != round.SpanContext().SpanID() {
		t.Error("urdr.publish is not a child of the relay's round")
	}
}

// notified returns the notices of the span's "urdr.notified" events.
func notified(s sdktrace.ReadOnlySpan) []string {
	var out []string
	for _, e := range s.Events() {
		if e.Name != "urdr.notified" {
			continue
		}
		for _, kv := range e.Attributes {
			if kv.Key == "urdr.notices" {
				out = append(out, kv.Value.AsStringSlice()...)
			}
		}
	}
	return out
}

func TestANoticeIsAnEventOfTheWorkItWakes(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	ledger := urdr.NewBackground(tr.app, "ledger", urdr.WithSchema(ledgerTable, "ledger"))
	urdr.On(ledger, tr.accounts, projectLedger)
	tr.migrate(t)
	list := testv1.NewAccountServiceListLedgerQuery(ledger, listLedger(tr.db))
	// Run inside a span, which is not the notices' parent.
	running, process := tr.tracer.Start(t.Context(), "process")
	defer process.End()
	urdrtest.RunContext(running, t, tr.app)
	ctx, request := tr.tracer.Start(awaitCtx(t), "request")
	defer request.End()

	// A notice wakes the projection's round, and another the query that
	// waits for the projection, unless they were quicker: commands go on
	// until each was woken once.
	woken := func(name string) func() bool {
		return func() bool {
			if slices.ContainsFunc(tr.named(name), func(s sdktrace.ReadOnlySpan) bool { return len(notified(s)) > 0 }) {
				return true
			}
			res, err := tr.deposit.Execute(ctx, depositReq("1", 1))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := list(ctx, listLedgerReq("1", res.Position, "", 0)); err != nil {
				t.Fatal(err)
			}
			return false
		}
	}
	eventually(t, "a notice wakes a round of the projection", woken("urdr.advance ledger"))
	eventually(t, "a notice wakes a query waiting for the projection", woken("urdr.await ledger"))
	// The event is in its span: a round's, which began after the notice
	// came, has it at its start, with how long the notice waited.
	for _, name := range []string{"urdr.advance ledger", "urdr.await ledger"} {
		for _, s := range tr.named(name) {
			for _, e := range s.Events() {
				if e.Name != "urdr.notified" {
					continue
				}
				if e.Time.Before(s.StartTime()) || e.Time.After(s.EndTime()) {
					t.Errorf("%s from %v to %v has urdr.notified at %v, want it in the span", name, s.StartTime(), s.EndTime(), e.Time)
				}
				waited := slices.IndexFunc(e.Attributes, func(kv attribute.KeyValue) bool { return kv.Key == "urdr.waited" })
				if name == "urdr.advance ledger" && (waited < 0 || !e.Time.Equal(s.StartTime()) || e.Attributes[waited].Value.AsFloat64() <= 0) {
					t.Errorf("the round's urdr.notified is at %v with %v, want it at the round's start %v with urdr.waited", e.Time, e.Attributes, s.StartTime())
				}
			}
		}
	}
	// A notice has no span of its own.
	if spans := tr.named("urdr.notified"); len(spans) > 0 {
		t.Errorf("%d spans named urdr.notified, want none: a notice is an event of the work it wakes", len(spans))
	}
	// NOTIFY follows the command's transaction, so it links to the
	// command. (Building the ledger's tables announced events too, with
	// no command.)
	sent := tr.spanWhere(t, "urdr.notify", func(s sdktrace.ReadOnlySpan) bool {
		return slices.Contains(attr(s, "urdr.notices").AsStringSlice(), "events") &&
			linksToTrace(s, request.SpanContext().TraceID())
	})
	if !isRoot(sent) {
		t.Errorf("urdr.notify has the parent %v, want none", sent.Parent())
	}
}

// With a Signal that loses every notice, the looks at the database find
// the events, and the round they wake is traced as any other.
func TestWhatAPollFindsHasNoNotifiedSpan(t *testing.T) {
	t.Parallel()
	signal := &coordtest.LostSignal{}
	tr := newTracedWith(t, func() (coord.Signal, coord.Leases) { return signal, nil }, nil)
	ledger := urdr.NewBackground(tr.app, "ledger")
	urdr.On(ledger, tr.accounts, func(context.Context, *urdr.Writes, urdr.Envelope[*testv1.AccountEvent]) error { return nil })
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	res, err := tr.open.Execute(t.Context(), openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	// The projection read the event, which only a poll told it of, and
	// the notices of both changes went to the Signal.
	tr.spanWhere(t, "urdr.advance ledger", func(s sdktrace.ReadOnlySpan) bool {
		return attr(s, "urdr.position").AsInt64() == int64(res.Position)
	})
	urdrtest.Settle(t, tr.app)
	tr.spanWhere(t, "urdr.notify", func(s sdktrace.ReadOnlySpan) bool {
		return slices.Contains(attr(s, "urdr.notices").AsStringSlice(), "advanced")
	})
	if signal.Published.Load() == 0 {
		t.Fatal("nothing was published to the Signal: the store did not use it")
	}
	if received := tr.named("urdr.notified"); len(received) > 0 {
		t.Errorf("%d urdr.notified spans, the first of %v, want none", len(received), attr(received[0], "urdr.notices").AsStringSlice())
	}
}

func TestAwaitingAProjectionIsTracedInsideTheRequest(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	ledger := urdr.NewBackground(tr.app, "ledger", urdr.WithSchema(ledgerTable, "ledger"))
	urdr.On(ledger, tr.accounts, projectLedger)
	tr.migrate(t)
	list := testv1.NewAccountServiceListLedgerQuery(ledger, listLedger(tr.db))
	urdrtest.Run(t, tr.app)

	res, err := tr.deposit.Execute(t.Context(), depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	ctx, request := tr.tracer.Start(awaitCtx(t), "request")
	if _, err := list(ctx, listLedgerReq("1", res.Position, "", 0)); err != nil {
		t.Fatal(err)
	}
	request.End()

	await := tr.span(t, "urdr.await ledger")
	if await.Parent().SpanID() != request.SpanContext().SpanID() {
		t.Error("urdr.await is not a child of the request")
	}
	// It looked at the database, unless the projection's round told it.
	if attr(await, "urdr.projection").AsString() != "ledger" || attr(await, "urdr.position").AsInt64() != int64(res.Position) ||
		attr(await, "urdr.polls").AsInt64() < 1 && !attr(await, "urdr.local").AsBool() {
		t.Errorf("urdr.await's attributes = %v, want the projection, the position and at least one look", await.Attributes())
	}
}

// A query waiting for a projection while a round of it in the same
// process applies the event learns from the round that the projection
// passed it, without looking at the database.
func TestAwaitLearnsFromARoundInItsProcess(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	applying, release := make(chan struct{}, 1), make(chan struct{})
	ledger := urdr.NewBackground(tr.app, "ledger", urdr.WithSchema(ledgerTable, "ledger"))
	urdr.On(ledger, tr.accounts, func(ctx context.Context, w *urdr.Writes, e urdr.Envelope[*testv1.AccountEvent]) error {
		select {
		case applying <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		return projectLedger(ctx, w, e)
	})
	tr.migrate(t)
	list := testv1.NewAccountServiceListLedgerQuery(ledger, listLedger(tr.db))
	urdrtest.Run(t, tr.app)

	res, err := tr.deposit.Execute(t.Context(), depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	// The round is applying the event: the query begins to wait, and
	// only then does the round go on.
	<-applying
	listed := make(chan error, 1)
	go func() {
		_, err := list(awaitCtx(t), listLedgerReq("1", res.Position, "", 0))
		listed <- err
	}()
	eventually(t, "the query waits for the projection", func() bool {
		return slices.ContainsFunc(tr.spans.Started(), func(s sdktrace.ReadWriteSpan) bool { return s.Name() == "urdr.await ledger" })
	})
	close(release)
	if err := <-listed; err != nil {
		t.Fatal(err)
	}
	await := tr.span(t, "urdr.await ledger")
	if !attr(await, "urdr.local").AsBool() || attr(await, "urdr.polls").AsInt64() != 0 {
		t.Errorf("urdr.await's attributes = %v, want urdr.local and no look at the database", await.Attributes())
	}

	// Once the round has ended, a query finds the place in the database.
	if _, err := list(awaitCtx(t), listLedgerReq("1", res.Position, "", 0)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the second wait ends", func() bool { return len(tr.named("urdr.await ledger")) == 2 })
	if again := tr.named("urdr.await ledger")[1]; attr(again, "urdr.local").AsBool() || attr(again, "urdr.polls").AsInt64() != 1 {
		t.Errorf("the second urdr.await's attributes = %v, want one look at the database", again.Attributes())
	}
}

func TestRunningDueScheduledCommandsIsTraced(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	urdr.React(urdr.NewReactor(tr.app, "later"), tr.accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		if r.Event.WhichEvent() != testv1.AccountEvent_Opened_case {
			return nil
		}
		return tr.deposit.Schedule(ctx, r, "now/"+r.ID, time.Now(), depositReq(r.ID, 1))
	})
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	if _, err := tr.open.Execute(t.Context(), openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, tr.app)

	reaction := tr.span(t, "urdr.react later")
	fired := tr.span(t, "urdr.scheduled urdrtest.v1.DepositRequest")
	if fired.Parent().SpanID() != reaction.SpanContext().SpanID() {
		t.Error("the scheduled command is not a child of the reaction that scheduled it")
	}
	// The round that claimed it: a trace of its own, which the command's
	// span links to.
	round := tr.spanWhere(t, "urdr.schedule", func(s sdktrace.ReadOnlySpan) bool { return linksTo(fired, s.SpanContext()) })
	if !isRoot(round) || attr(round, "urdr.due").AsInt64() < 1 {
		t.Errorf("urdr.schedule has the parent %v and the attributes %v, want none and the commands due", round.Parent(), round.Attributes())
	}
	if round.StartTime().After(fired.StartTime()) || round.EndTime().Before(fired.EndTime()) {
		t.Error("urdr.schedule does not span the command it ran")
	}
}

func TestARoundWithNothingToReadLeavesNoSpan(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	tr.migrate(t)
	s := tr.another()
	s.Trace(tr.tp)
	ctx := t.Context()
	apply := func(context.Context, *sql.Tx, []store.Record, *store.ProjectionVersion) ([]store.Statement, error) {
		return nil, nil
	}
	react := func(_ context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
		return len(records), nil, nil
	}
	// Nothing stored: neither round has anything to read.
	if _, _, err := s.Advance(ctx, "ledger", 10, false, apply); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, err := s.React(ctx, "bonus", "bonus", 10, react); err != nil {
		t.Fatal(err)
	}
	if n := len(tr.named("urdr.advance ledger")) + len(tr.named("urdr.advance bonus")); n > 0 {
		t.Fatalf("%d round spans with no event stored, want none", n)
	}

	if _, err := tr.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	// One round each reads the event, and the next finds nothing again.
	for range 2 {
		eventually(t, "the projection reads the event", func() bool {
			_, _, err := s.Advance(ctx, "ledger", 10, false, apply)
			if err != nil {
				t.Fatal(err)
			}
			return len(tr.named("urdr.advance ledger")) > 0
		})
		eventually(t, "the reactor reads the event", func() bool {
			_, _, _, _, err := s.React(ctx, "bonus", "bonus", 10, react)
			if err != nil {
				t.Fatal(err)
			}
			return len(tr.named("urdr.advance bonus")) > 0
		})
	}
	if a, r := len(tr.named("urdr.advance ledger")), len(tr.named("urdr.advance bonus")); a != 1 || r != 1 {
		t.Errorf("%d projection and %d reactor round spans for one event, want one each", a, r)
	}
}

// sqlTraced makes the pool report its statements to the provider, as an
// application does with otelpgx.
func sqlTraced(tp trace.TracerProvider) []postgrestest.Option {
	return []postgrestest.Option{func(cfg *pgxpool.Config) {
		cfg.ConnConfig.Tracer = otelpgx.NewTracer(otelpgx.WithTracerProvider(tp))
	}}
}

func TestARoundsSpanIsTheParentOfItsStatements(t *testing.T) {
	t.Parallel()
	tr := newTracedOn(t, sqlTraced)
	// With a schema, so that its rounds check the version of its tables.
	ledger := urdr.NewBackground(tr.app, "ledger", urdr.WithSchema(ledgerTable, "ledger"))
	urdr.On(ledger, tr.accounts, func(context.Context, *urdr.Writes, urdr.Envelope[*testv1.AccountEvent]) error { return nil })
	urdr.React(urdr.NewReactor(tr.app, "bonus"), tr.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error { return nil })
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	res, err := tr.open.Execute(t.Context(), openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, tr.app)

	// statements returns the statements run directly under the span.
	statements := func(parent sdktrace.ReadOnlySpan) []string {
		var out []string
		for _, s := range tr.spans.Ended() {
			if s.InstrumentationScope().Name == "github.com/exaring/otelpgx" && s.Parent().SpanID() == parent.SpanContext().SpanID() {
				out = append(out, s.Name())
			}
		}
		return out
	}
	at := func(s sdktrace.ReadOnlySpan) bool { return attr(s, "urdr.position").AsInt64() == int64(res.Position) }
	for _, name := range []string{"urdr.advance ledger", "urdr.advance bonus"} {
		round := tr.spanWhere(t, name, at)
		// The lock or lease, the read, and what records the position.
		got := statements(round)
		if len(got) < 2 {
			t.Errorf("%s is the parent of the statements %q, want those of its round", name, got)
		}
		if name == "urdr.advance ledger" {
			// The lock, the version of the tables and the read are sent
			// together: the round takes four round trips, and its
			// handlers'.
			got = slices.DeleteFunc(got, func(name string) bool { return name == "pool.acquire" })
			if want := []string{"BEGIN", "batch start", "WITH", "COMMIT"}; !slices.Equal(got, want) {
				t.Errorf("%s is the parent of the statements %q, want %q", name, got, want)
			}
		}
	}
	migrate := tr.span(t, "urdr.migrate")
	if len(statements(migrate)) == 0 {
		t.Error("urdr.migrate is the parent of no statement")
	}
	// Seeding the reactor is in a span of its own, in Migrate and in Run.
	seeds := tr.named("urdr.seed bonus")
	if len(seeds) != 2 {
		t.Fatalf("%d urdr.seed spans, want Migrate's and Run's", len(seeds))
	}
	for _, seed := range seeds {
		if !isRoot(seed) && seed.Parent().SpanID() != migrate.SpanContext().SpanID() {
			t.Error("a urdr.seed is neither a child of urdr.migrate nor a trace of its own")
		}
		if len(statements(seed)) == 0 {
			t.Error("urdr.seed is the parent of no statement")
		}
	}
}

func TestWhatRunDoesBesidesFollowingIsTraced(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	ledger := urdr.NewBackground(tr.app, "ledger", urdr.WithSchema(ledgerTable, "ledger"))
	urdr.On(ledger, tr.accounts, projectLedger)
	failing := errors.New("the mail server is down")
	mailer := urdr.NewReactor(tr.app, "mailer")
	urdr.React(mailer, tr.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error { return failing })
	tr.migrate(t)

	// Migrating records the reactor's names and builds the new
	// projection's tables, inside its span.
	migrate := tr.span(t, "urdr.migrate")
	if build := tr.span(t, "urdr.rebuild ledger"); build.Parent().SpanID() != migrate.SpanContext().SpanID() {
		t.Error("building a projection's tables is not a child of urdr.migrate")
	}
	seed := tr.span(t, "urdr.seed mailer")
	if seed.Parent().SpanID() != migrate.SpanContext().SpanID() {
		t.Error("seeding a reactor as the application migrates is not a child of urdr.migrate")
	}
	if attr(seed, "urdr.reactor").AsString() != "mailer" {
		t.Errorf("urdr.seed's attributes = %v, want the reactor", seed.Attributes())
	}

	urdrtest.Run(t, tr.app)
	res, err := tr.open.Execute(t.Context(), openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	// What Run does once as it starts: each is a trace of its own, the
	// seeding too, which Migrate did before in its span.
	for _, name := range []string{"urdr.register", "urdr.purge"} {
		if s := tr.span(t, name); !isRoot(s) {
			t.Errorf("%s has a parent", name)
		}
	}
	tr.spanWhere(t, "urdr.seed mailer", isRoot)
	// The reaction fails: the failure is recorded, and the reactor waits
	// before it tries again.
	at := func(s sdktrace.ReadOnlySpan) bool { return attr(s, "urdr.position").AsInt64() == int64(res.Position) }
	report := tr.spanWhere(t, "urdr.report mailer", at)
	if attr(report, "urdr.reactor").AsString() != "mailer" {
		t.Errorf("urdr.report's attributes = %v, want the reactor", report.Attributes())
	}
	// Skipping the event ends the wait.
	skip, end := tr.tracer.Start(t.Context(), "operator")
	eventually(t, "the failing event is skipped", func() bool {
		return mailer.SkipFailed(skip, res.Position) == nil
	})
	end.End()
	tr.spanWhere(t, "urdr.backoff mailer", at)
	if s := tr.spanWhere(t, "urdr.skip mailer", func(s sdktrace.ReadOnlySpan) bool { return s.Status().Code != codes.Error }); s.Parent().SpanID() != end.SpanContext().SpanID() {
		t.Error("urdr.skip is not a child of the span it was asked in")
	}

	// The gauges read the status from the database when collected.
	var rm metricdata.ResourceMetrics
	if err := tr.metrics.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	tr.span(t, "urdr.observe")
}

func TestWhatRunDoesIsNotUnderTheSpanRunWasCalledIn(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	ledger := urdr.NewBackground(tr.app, "ledger")
	urdr.On(ledger, tr.accounts, func(context.Context, *urdr.Writes, urdr.Envelope[*testv1.AccountEvent]) error { return nil })
	urdr.React(urdr.NewReactor(tr.app, "later"), tr.accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		if r.Event.WhichEvent() != testv1.AccountEvent_Opened_case {
			return nil
		}
		return tr.deposit.Schedule(ctx, r, "now/"+r.ID, time.Now(), depositReq(r.ID, 1))
	})
	failing := errors.New("the mail server is down")
	urdr.React(urdr.NewReactor(tr.app, "mailer"), tr.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error { return failing })
	tr.migrate(t)
	// An application that starts Run inside a span, which then lasts as
	// long as the process.
	ctx, process := tr.tracer.Start(t.Context(), "process")
	defer process.End()
	urdrtest.RunContext(ctx, t, tr.app)
	res, err := tr.open.Execute(t.Context(), openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	tr.spanWhere(t, "urdr.report mailer", func(s sdktrace.ReadOnlySpan) bool {
		return attr(s, "urdr.position").AsInt64() == int64(res.Position)
	})
	tr.span(t, "urdr.scheduled urdrtest.v1.DepositRequest")
	for _, name := range []string{"urdr.advance ledger", "urdr.advance mailer", "urdr.backoff mailer", "urdr.schedule",
		"urdr.register", "urdr.purge"} {
		tr.span(t, name)
	}
	// Run's own, not the one of the migration before it.
	tr.spanWhere(t, "urdr.seed mailer", isRoot)
	for _, s := range tr.spans.Ended() {
		if s.SpanContext().TraceID() == process.SpanContext().TraceID() {
			t.Errorf("%s is in the trace of the span Run was called in", s.Name())
		}
	}
}

// listenSpy is a Store that records whether its Listen was called, and
// whether a call's context held a span.
type listenSpy struct {
	store.Store
	calls, spans *atomic.Int64
}

func (s listenSpy) Listen(ctx context.Context, notify func(coord.Notice)) error {
	s.calls.Add(1)
	if trace.SpanContextFromContext(ctx).IsValid() {
		s.spans.Add(1)
	}
	return s.Store.Listen(ctx, notify)
}

// What an adapter does for as long as it listens is not under the span
// Run was called in either: Run calls the Store's Listen with a context
// that holds no span, which this checks on PostgreSQL. That the spans of
// the rounds an adapter runs meanwhile are then traces of their own is
// checked where there are such rounds (store/sql/trace_test.go).
func TestRunListensOutsideTheSpanItWasCalledIn(t *testing.T) {
	t.Parallel()
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	db, another := testStore(t)
	var calls, inSpan atomic.Int64
	f := newFixtureFor(db, func() store.Store { return listenSpy{Store: another(), calls: &calls, spans: &inSpan} },
		urdr.WithExtensions(func(x *urdr.Extender) { x.TracerProvider(tp) }))
	f.migrate(t)
	ctx, process := tp.Tracer("test").Start(t.Context(), "process")
	defer process.End()
	urdrtest.RunContext(ctx, t, f.app)
	if _, err := f.open.Execute(t.Context(), openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	eventually(t, "Run listens to the store", func() bool { return calls.Load() > 0 })
	if n := inSpan.Load(); n > 0 {
		t.Errorf("%d of %d calls of the Store's Listen were in a span, want none: Run was called in one", n, calls.Load())
	}
}

// statementCounter counts the statements a pool runs, with a span around
// them or without, and passes them on to the tracer it wraps.
type statementCounter struct {
	pgx.QueryTracer
	n atomic.Int64
}

func (c *statementCounter) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	c.n.Add(1)
	return c.QueryTracer.TraceQueryStart(ctx, conn, data)
}

// The looks that find nothing to do start no span, and they are not in
// the span Run was called in either: an instrumented driver would report
// each of their statements under it, for as long as the process runs.
func TestAnIdleAppsStatementsAreNotUnderTheSpanRunWasCalledIn(t *testing.T) {
	t.Parallel()
	statements := &statementCounter{}
	tr := newTracedOn(t, func(tp trace.TracerProvider) []postgrestest.Option {
		return []postgrestest.Option{func(cfg *pgxpool.Config) {
			statements.QueryTracer = otelpgx.NewTracer(otelpgx.WithTracerProvider(tp))
			cfg.ConnConfig.Tracer = statements
		}}
	})
	// With a schema, so that its rounds check the version of its tables.
	ledger := urdr.NewBackground(tr.app, "ledger", urdr.WithSchema(ledgerTable, "ledger"))
	urdr.On(ledger, tr.accounts, func(context.Context, *urdr.Writes, urdr.Envelope[*testv1.AccountEvent]) error { return nil })
	urdr.React(urdr.NewReactor(tr.app, "bonus"), tr.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error { return nil })
	tr.migrate(t)
	ctx, process := tr.tracer.Start(t.Context(), "process")
	defer process.End()
	urdrtest.RunContext(ctx, t, tr.app)
	// Run has started, and from then on its looks go on with nothing to
	// find: Listen's polls, the sequencer's, the followers' when woken.
	urdrtest.Settle(t, tr.app)
	tr.span(t, "urdr.register")
	tr.span(t, "urdr.purge")
	started := statements.n.Load()
	eventually(t, "the idle app has looked at the database a few more times", func() bool {
		return statements.n.Load() >= started+5
	})
	for _, s := range tr.spans.Started() {
		if s.SpanContext().TraceID() == process.SpanContext().TraceID() && s.SpanContext().SpanID() != process.SpanContext().SpanID() {
			t.Errorf("%s (%s) is in the trace of the span Run was called in", s.Name(), s.InstrumentationScope().Name)
		}
	}
}

func TestOperationsAreTracedInTheSpanTheyAreCalledIn(t *testing.T) {
	t.Parallel()
	t.Run("own lease", func(t *testing.T) { operationsAreTraced(t, own, false) })
	t.Run("leases", func(t *testing.T) {
		leases := &coordtest.SharedLeases{}
		operationsAreTraced(t, func() (coord.Signal, coord.Leases) { return nil, leases }, true)
	})
}

func operationsAreTraced(t *testing.T, c components, leased bool) {
	t.Parallel()
	tr := newTracedWith(t, c, nil)
	skipper := urdr.NewReactor(tr.app, "skipper")
	urdr.React(skipper, tr.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		return urdr.Skip(errors.New("unlucky"))
	})
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	res, err := tr.deposit.Execute(t.Context(), depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reactor passes the event", func() bool { return passed(t, tr.db, "skipper", res.Position) })

	ctx, operator := tr.tracer.Start(t.Context(), "operator")
	// Skipped again: not an error.
	if err := skipper.Retry(ctx, res.Position); err != nil {
		t.Fatal(err)
	}
	if err := tr.accounts.Delete(ctx, "1"); err != nil {
		t.Fatal(err)
	}
	operator.End()

	retry := tr.span(t, "urdr.retry skipper")
	if retry.Parent().SpanID() != operator.SpanContext().SpanID() || retry.Status().Code == codes.Error {
		t.Errorf("urdr.retry has the parent %v and the status %v, want the span it was called in and no error", retry.Parent(), retry.Status())
	}
	if attr(retry, "urdr.reactor").AsString() != "skipper" || attr(retry, "urdr.position").AsInt64() != int64(res.Position) {
		t.Errorf("urdr.retry's attributes = %v, want the reactor and the position", retry.Attributes())
	}
	// The reaction it ran again is in the command's trace, linked to it.
	tr.spanWhere(t, "urdr.react skipper", func(s sdktrace.ReadOnlySpan) bool { return linksTo(s, retry.SpanContext()) })
	if leased {
		// Waiting for a reaction in progress takes the partition's lease.
		for _, name := range []string{"urdr.lease.acquire", "urdr.lease.release"} {
			tr.spanWhere(t, name, func(s sdktrace.ReadOnlySpan) bool { return s.Parent().SpanID() == retry.SpanContext().SpanID() })
		}
	}
	deleted := tr.span(t, "urdr.delete account")
	if deleted.Parent().SpanID() != operator.SpanContext().SpanID() || deleted.Status().Code == codes.Error {
		t.Errorf("urdr.delete has the parent %v and the status %v, want the span it was called in and no error", deleted.Parent(), deleted.Status())
	}
	if got := attr(deleted, "urdr.stream").AsString(); got != "account-1" {
		t.Errorf("urdr.delete names the stream %q", got)
	}
}

func TestARequestIsTraced(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	ledger := urdr.NewBackground(tr.app, "ledger", urdr.WithReset(resetLedger))
	urdr.On(ledger, tr.accounts, projectLedger)
	tr.migrate(t, ledgerTable)
	urdrtest.Run(t, tr.app)
	// Asked for in a span, as the admin server does: the request runs
	// later, in a trace of its own.
	ctx, operator := tr.tracer.Start(t.Context(), "operator")
	id, err := tr.another().Request(ctx, store.Request{Kind: store.RequestRebuild, Name: "ledger", Actor: "ops"})
	if err != nil {
		t.Fatal(err)
	}
	operator.End()

	request := tr.span(t, "urdr.request rebuild ledger")
	if !isRoot(request) || request.Status().Code == codes.Error {
		t.Errorf("urdr.request has the parent %v and the status %v, want none and no error", request.Parent(), request.Status())
	}
	if attr(request, "urdr.request").AsInt64() != int64(id) || attr(request, "urdr.request.kind").AsString() != "rebuild" ||
		attr(request, "urdr.request.name").AsString() != "ledger" {
		t.Errorf("urdr.request's attributes = %v, want the request's id, kind and name", request.Attributes())
	}
	// The work is its child.
	tr.spanWhere(t, "urdr.rebuild ledger", func(s sdktrace.ReadOnlySpan) bool {
		return s.Parent().SpanID() == request.SpanContext().SpanID()
	})
}
