package urdr_test

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

// traced is a fixture whose spans and metrics are recorded.
type traced struct {
	*fixture
	spans   *tracetest.SpanRecorder
	tp      trace.TracerProvider
	tracer  trace.Tracer
	metrics *sdkmetric.ManualReader
}

func newTraced(t *testing.T) *traced {
	t.Helper()
	return newTracedOn(t, nil)
}

// newTracedOn is newTraced on a pool that pgOpts configures with the
// tracer provider, for tests that record the statements too.
func newTracedOn(t *testing.T, pgOpts func(trace.TracerProvider) []poolOption) *traced {
	t.Helper()
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	metrics := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(metrics))
	var opts []poolOption
	if pgOpts != nil {
		opts = pgOpts(tp)
	}
	return &traced{
		fixture: newFixtureOn(t, opts, urdr.WithExtensions(func(x *urdr.Extender) {
			x.TracerProvider(tp)
			x.MeterProvider(mp)
		})),
		spans:   spans,
		tp:      tp,
		tracer:  tp.Tracer("test"),
		metrics: metrics,
	}
}

// span returns the ended span with the name, failing the test when there is
// none within ten seconds.
func (tr *traced) span(t *testing.T, name string) sdktrace.ReadOnlySpan {
	t.Helper()
	var found sdktrace.ReadOnlySpan
	eventually(t, "a span named "+name, func() bool {
		for _, s := range tr.spans.Ended() {
			if s.Name() == name {
				found = s
				return true
			}
		}
		return false
	})
	return found
}

func attr(s sdktrace.ReadOnlySpan, key string) attribute.Value {
	for _, kv := range s.Attributes() {
		if string(kv.Key) == key {
			return kv.Value
		}
	}
	return attribute.Value{}
}

// commandCounts returns the urdr.commands counter by outcome.
func commandCounts(t *testing.T, metrics *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := metrics.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	counts := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "urdr.commands" {
				continue
			}
			for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
				outcome, _ := dp.Attributes.Value("urdr.outcome")
				counts[outcome.AsString()] += dp.Value
			}
		}
	}
	return counts
}

func TestACommandIsTracedInsideTheRequest(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	tr.migrate(t)
	ctx, request := tr.tracer.Start(context.Background(), "request")

	res, err := tr.deposit.Execute(ctx, depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	_, err = tr.withdraw.Execute(ctx, withdrawReq("1", 100))
	wantCode(t, err, connect.CodeFailedPrecondition)
	request.End()

	accepted := tr.span(t, "urdr.command urdrtest.v1.DepositRequest")
	if accepted.Parent().SpanID() != request.SpanContext().SpanID() {
		t.Error("the command span is not a child of the request span")
	}
	if got := attr(accepted, "urdr.outcome").AsString(); got != "accepted" {
		t.Errorf("outcome = %q, want accepted", got)
	}
	if attr(accepted, "urdr.stream").AsString() != "account-1" || attr(accepted, "urdr.token").AsString() != res.Token {
		t.Errorf("attributes = %v", accepted.Attributes())
	}
	rejected := tr.span(t, "urdr.command urdrtest.v1.WithdrawRequest")
	if got := attr(rejected, "urdr.outcome").AsString(); got != "rejected" {
		t.Errorf("outcome = %q, want rejected", got)
	}

	counts := commandCounts(t, tr.metrics)
	if counts["accepted"] != 1 || counts["rejected"] != 1 {
		t.Errorf("urdr.commands = %v, want one accepted and one rejected", counts)
	}
}

func TestAReactionContinuesTheTraceOfTheCommandThatCausedIt(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	reacting.OnEvery(urdr.NewAction(tr.app, "bonus"), tr.accounts, "bonus", func(ctx context.Context, r reacting.Event[*testv1.AccountEvent]) error {
		if r.Event.WhichEvent() != testv1.AccountEvent_Opened_case {
			return nil
		}
		_, _, err := tr.deposit.Send(ctx, r.A, "deposit", depositReq(r.ID, 100))
		return err
	})
	tr.migrate(t)
	run(t, tr.app)
	ctx, request := tr.tracer.Start(context.Background(), "request")
	if _, err := tr.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	request.End()

	reaction := tr.span(t, "urdr.react bonus")
	sent := tr.span(t, "urdr.command urdrtest.v1.DepositRequest")
	if reaction.SpanContext().TraceID() != request.SpanContext().TraceID() {
		t.Error("the reaction is not in the request's trace")
	}
	if sent.Parent().SpanID() != reaction.SpanContext().SpanID() {
		t.Error("the command the reaction sent is not a child of the reaction")
	}
}

func TestAScheduledCommandContinuesTheTraceOfTheReactionThatScheduledIt(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	reacting.OnEvery(urdr.NewAction(tr.app, "later"), tr.accounts, "later", func(ctx context.Context, r reacting.Event[*testv1.AccountEvent]) error {
		if r.Event.WhichEvent() != testv1.AccountEvent_Opened_case {
			return nil
		}
		return tr.deposit.Schedule(ctx, r.A, "now/"+r.ID, time.Now(), depositReq(r.ID, 1))
	})
	tr.migrate(t)
	run(t, tr.app)
	ctx, request := tr.tracer.Start(context.Background(), "request")
	if _, err := tr.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	request.End()

	reaction := tr.span(t, "urdr.react later")
	fired := tr.span(t, "urdr.scheduled urdrtest.v1.DepositRequest")
	if fired.Parent().SpanID() != reaction.SpanContext().SpanID() || fired.SpanContext().TraceID() != request.SpanContext().TraceID() {
		t.Error("the scheduled command does not continue the reaction's trace")
	}
}

// logged keeps the records of one message and the trace their context
// carried.
type logged struct {
	slog.Handler
	msg   string
	mu    sync.Mutex
	trace []trace.SpanContext
}

func (l *logged) Enabled(context.Context, slog.Level) bool { return true }

func (l *logged) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == l.msg {
		l.mu.Lock()
		l.trace = append(l.trace, trace.SpanContextFromContext(ctx))
		l.mu.Unlock()
	}
	return nil
}

func (l *logged) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *logged) WithGroup(string) slog.Handler      { return l }

// Not parallel: it replaces slog's default logger.
func TestWhatAScheduledCommandLogsIsInItsTrace(t *testing.T) {
	tr := newTraced(t)
	rejected := &logged{msg: "urdr: a scheduled command was rejected"}
	// SetDefault also points the log package at the handler; put both
	// back.
	logger, writer, flags := slog.Default(), log.Writer(), log.Flags()
	defer func() {
		slog.SetDefault(logger)
		log.SetOutput(writer)
		log.SetFlags(flags)
	}()
	slog.SetDefault(slog.New(rejected))
	reacting.OnEvery(urdr.NewAction(tr.app, "later"), tr.accounts, "later", func(ctx context.Context, r reacting.Event[*testv1.AccountEvent]) error {
		if r.Event.WhichEvent() != testv1.AccountEvent_Opened_case {
			return nil
		}
		// Deposit refuses an amount that is not positive.
		return tr.deposit.Schedule(ctx, r.A, "now/"+r.ID, time.Now(), depositReq(r.ID, 0))
	})
	tr.migrate(t)
	run(t, tr.app)
	if _, err := tr.open.Execute(t.Context(), openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}

	fired := tr.span(t, "urdr.scheduled urdrtest.v1.DepositRequest")
	eventually(t, "the rejection logged", func() bool {
		rejected.mu.Lock()
		defer rejected.mu.Unlock()
		return len(rejected.trace) > 0
	})
	rejected.mu.Lock()
	defer rejected.mu.Unlock()
	if got := rejected.trace[0]; got.SpanID() != fired.SpanContext().SpanID() {
		t.Errorf("the rejection was logged in span %v, want the scheduled command's %v", got.SpanID(), fired.SpanContext().SpanID())
	}
}

func TestCommandDurationsAreMeasuredInSeconds(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	tr.migrate(t)
	if _, err := tr.open.Execute(t.Context(), openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	var rm metricdata.ResourceMetrics
	if err := tr.metrics.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "urdr.command.duration" {
				continue
			}
			for _, dp := range m.Data.(metricdata.Histogram[float64]).DataPoints {
				// The SDK's default boundaries, 0, 5, 10, ..., suit
				// milliseconds; in seconds every command would fall in the
				// first bucket.
				if len(dp.Bounds) == 0 || dp.Bounds[0] > 0.001 || dp.Bounds[len(dp.Bounds)-1] > 60 {
					t.Errorf("urdr.command.duration has the bucket boundaries %v, want ones for seconds", dp.Bounds)
				}
				if dp.Count != 1 || dp.Sum <= 0 || dp.Sum > 10 {
					t.Errorf("urdr.command.duration counted %d commands taking %vs, want one taking a few milliseconds", dp.Count, dp.Sum)
				}
			}
			return
		}
	}
	t.Error("no urdr.command.duration")
}

func TestARepeatedCommandIsTracedAsReplayed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	tr := newTraced(t)
	tr.migrate(t)

	for range 2 {
		if _, err := tr.deposit.Execute(ctx, withID(depositReq("1", 1), "k")); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		_, err := tr.withdraw.Execute(ctx, withID(withdrawReq("1", 100), "w"))
		wantCode(t, err, connect.CodeFailedPrecondition)
	}
	outcomes := map[string]int{}
	for _, s := range tr.spans.Ended() {
		outcomes[s.Name()+" "+attr(s, "urdr.outcome").AsString()]++
	}
	for _, want := range []string{
		"urdr.command urdrtest.v1.DepositRequest accepted", "urdr.command urdrtest.v1.DepositRequest replayed",
		"urdr.command urdrtest.v1.WithdrawRequest rejected", "urdr.command urdrtest.v1.WithdrawRequest replayed",
	} {
		if outcomes[want] != 1 {
			t.Errorf("%q: %d spans, want 1 (all: %v)", want, outcomes[want], outcomes)
		}
	}
}

func TestADeliveredEventLinksToTheCommandThatAppendedIt(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	tr.migrate(t)
	ctx := awaitCtx(t)
	client := eventClient(t, tr.fixture)

	res, err := tr.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	stream, err := client.Subscribe(ctx, &urdrv1.SubscribeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	receive(t, stream, 1)

	command := tr.span(t, "urdr.command urdrtest.v1.DepositRequest")
	delivery := tr.span(t, "urdr.deliver account")
	if delivery.SpanKind() != trace.SpanKindProducer {
		t.Errorf("delivery span kind = %v, want producer", delivery.SpanKind())
	}
	if attr(delivery, "urdr.position").AsString() != endOf(t, res.Token) {
		t.Errorf("delivery attributes = %v", delivery.Attributes())
	}
	links := delivery.Links()
	if len(links) != 1 || links[0].SpanContext.SpanID() != command.SpanContext().SpanID() {
		t.Errorf("delivery links %v, want the command's span", links)
	}
}

func TestHowFarObserversAreIsAMetric(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	urdr.Observe(urdr.NewView(tr.app, "stuck"), tr.accounts, func(context.Context, urdr.Delivery[*testv1.AccountEvent]) error {
		return errors.New("stuck")
	})
	tr.migrate(t)
	for _, amount := range []int64{1, 2} {
		if _, err := tr.deposit.Execute(context.Background(), depositReq("1", amount)); err != nil {
			t.Fatal(err)
		}
	}
	run(t, tr.app)

	gauges := map[string]int64{}
	eventually(t, "the observer is reported stopped", func() bool {
		var rm metricdata.ResourceMetrics
		if err := tr.metrics.Collect(context.Background(), &rm); err != nil {
			t.Fatal(err)
		}
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if g, ok := m.Data.(metricdata.Gauge[int64]); ok {
					for _, dp := range g.DataPoints {
						gauges[m.Name] = dp.Value
					}
				}
			}
		}
		return gauges["urdr.stopped"] == 1
	})
	if gauges["urdr.lag.events"] != 2 {
		t.Errorf("urdr.lag.events = %d, want 2", gauges["urdr.lag.events"])
	}
}

func TestAnAuthorizationDenialIsTracedApartFromRejections(t *testing.T) {
	t.Parallel()
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	metrics := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(metrics))
	_, another := testStore(t)
	app := urdr.New(another(), urdr.WithExtensions(func(x *urdr.Extender) {
		x.TracerProvider(tp)
		x.MeterProvider(mp)
	}))
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	open := urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount,
		urdr.WithAuthorization(func(context.Context, *testv1.OpenRequest) *connect.Error {
			return connect.NewError(connect.CodePermissionDenied, "not allowed")
		}))
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, err := open.Execute(t.Context(), openReq("1", "a@example.com"))
	wantCode(t, err, connect.CodePermissionDenied)

	tr := &traced{spans: spans}
	if got := attr(tr.span(t, "urdr.command urdrtest.v1.OpenRequest"), "urdr.outcome").AsString(); got != "denied" {
		t.Errorf("outcome = %q, want denied", got)
	}
	counts := commandCounts(t, metrics)
	if counts["denied"] != 1 || counts["rejected"] != 0 {
		t.Errorf("urdr.commands = %v, want one denied", counts)
	}
}

// A command refused for a stale version is "stale", not a failure.
func TestAStaleVersionIsTracedAsStale(t *testing.T) {
	t.Parallel()
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	metrics := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(metrics))
	_, another := testStore(t)
	app := urdr.New(another(), urdr.WithExtensions(func(x *urdr.Extender) {
		x.TracerProvider(tp)
		x.MeterProvider(mp)
	}))
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	withdraw := testv1.NewAccountServiceWithdrawCommand(accounts, Account.Withdraw)
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, err := withdraw.Execute(t.Context(), expecting(withdrawReq("1", 1), 3))
	wantCode(t, err, connect.CodeAborted)

	tr := &traced{spans: spans}
	span := tr.span(t, "urdr.command urdrtest.v1.WithdrawRequest")
	if got := attr(span, "urdr.outcome").AsString(); got != "stale" || span.Status().Code == codes.Error {
		t.Errorf("outcome = %q, status %v; want stale, not an error", got, span.Status())
	}
	if counts := commandCounts(t, metrics); counts["stale"] != 1 {
		t.Errorf("urdr.commands = %v, want one stale", counts)
	}
}

// A stale scheduled command whose rejection could not be recorded is
// traced as the failure it is, and as stale once the retry records it.
func TestAStaleRejectionNotRecordedIsTracedAsAFailure(t *testing.T) {
	t.Parallel()
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	metrics := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(metrics))
	_, another := testStore(t)
	fs := &faultyStore{Cell: another()}
	app := urdr.New(fs, urdr.WithExtensions(func(x *urdr.Extender) {
		x.TracerProvider(tp)
		x.MeterProvider(mp)
	}))
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	withdraw := testv1.NewAccountServiceWithdrawCommand(accounts, Account.Withdraw)
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	fs.failNext(faultReject, 1)
	if _, err := scheduleNew(t.Context(), withdraw, "w", time.Now(), expecting(withdrawReq("1", 1), 3)); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	urdrtest.Settle(t, app)

	var failed bool
	for _, s := range spans.Ended() {
		if s.Name() == "urdr.command urdrtest.v1.WithdrawRequest" && attr(s, "urdr.outcome").AsString() == "internal" {
			failed = s.Status().Code == codes.Error
		}
	}
	if !failed {
		t.Error("no internal span marked as an error for the rejection not recorded")
	}
	if counts := commandCounts(t, metrics); counts["internal"] != 1 || counts["stale"] != 1 {
		t.Errorf("urdr.commands = %v, want one internal and one stale", counts)
	}
}

// A group and a background observer pass events of stream types they
// have no handler for: no span, not counted as applied.
func TestEventsWithNoHandlerAreNotTraced(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	others := urdr.NewStream[Account, *testv1.AccountEvent](tr.app, "other")
	note := urdr.NewCommand(others, (*testv1.NoopRequest).GetAccountId, func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
		return urdr.Events(testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 1}.Build()}.Build()), nil
	})
	var reacted, projected []string
	var mu sync.Mutex
	reacting.OnEvery(urdr.NewAction(tr.app, "mailer"), tr.accounts, "mailer", func(_ context.Context, r reacting.Event[*testv1.AccountEvent]) error {
		mu.Lock()
		defer mu.Unlock()
		reacted = append(reacted, r.Position)
		return nil
	})
	urdr.Observe(urdr.NewView(tr.app, "seen"), tr.accounts, func(_ context.Context, e urdr.Delivery[*testv1.AccountEvent]) error {
		mu.Lock()
		defer mu.Unlock()
		projected = append(projected, e.Position)
		return nil
	})
	tr.migrate(t)
	run(t, tr.app)
	ctx := context.Background()
	for range 3 {
		if _, err := note.Execute(ctx, testv1.NoopRequest_builder{AccountId: "n"}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	res, err := tr.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, tr.app)

	mu.Lock()
	// SERIALIZABLE may repeat a callback after rolling its transaction back.
	// Every attempt must still belong only to the handled event.
	if len(reacted) == 0 || len(projected) == 0 ||
		slices.ContainsFunc(reacted, func(key string) bool { return key != endOf(t, res.Token) }) ||
		slices.ContainsFunc(projected, func(key string) bool { return key != endOf(t, res.Token) }) {
		t.Errorf("reacted to %v and projected %v, want only %s", reacted, projected, endOf(t, res.Token))
	}
	mu.Unlock()
	var spans []string
	for _, s := range tr.spans.Ended() {
		if s.Name() == "urdr.react mailer" || s.Name() == "urdr.react seen" {
			spans = append(spans, s.Name())
		}
	}
	if len(spans) != len(reacted)+len(projected) {
		t.Errorf("spans %v, want one span per handled attempt", spans)
	}
	var rm metricdata.ResourceMetrics
	if err := tr.metrics.Collect(ctx, &rm); err != nil {
		t.Fatal(err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "urdr.events.applied" {
				continue
			}
			for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
				want := int64(len(reacted))
				if v, ok := dp.Attributes.Value("urdr.reactor"); ok && v.AsString() == "seen" {
					want = int64(len(projected))
				}
				if dp.Value != want {
					t.Errorf("%v applied %d attempts, want %d", dp.Attributes.ToSlice(), dp.Value, want)
				}
			}
		}
	}
	s, err := ops.ReadStatus(ctx, tr.app)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range s.Groups {
		if r.Behind != 0 {
			t.Errorf("group %s is %d events behind", r.Name, r.Behind)
		}
	}
}

// A reaction's span names the event's case and group, and metrics report
// the group by name.
func TestAPartitionedReactorIsNamedWithItsPartition(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	reacting.OnEvery(urdr.NewAction(tr.app, "mailer", urdr.WithWorkers(2)), tr.accounts, "mailer", func(context.Context, reacting.Event[*testv1.AccountEvent]) error {
		return nil
	})
	tr.migrate(t)
	if _, err := tr.open.Execute(context.Background(), openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	run(t, tr.app)
	urdrtest.Settle(t, tr.app)

	reaction := tr.span(t, "urdr.react mailer")
	if got := attr(reaction, "urdr.event").AsString(); got != "opened" {
		t.Errorf("urdr.event = %q, want opened", got)
	}
	if got := attr(reaction, "urdr.reactor").AsString(); got != "mailer" {
		t.Errorf("urdr.reactor = %q, want mailer", got)
	}
	var rm metricdata.ResourceMetrics
	if err := tr.metrics.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			var sets []attribute.Set
			switch d := m.Data.(type) {
			case metricdata.Gauge[int64]:
				for _, dp := range d.DataPoints {
					sets = append(sets, dp.Attributes)
				}
			case metricdata.Sum[int64]:
				for _, dp := range d.DataPoints {
					sets = append(sets, dp.Attributes)
				}
			}
			for _, set := range sets {
				if r, _ := set.Value("urdr.reactor"); r.AsString() != "" {
					if r.AsString() != "mailer" {
						t.Errorf("%s: urdr.reactor = %q, want mailer", m.Name, r.AsString())
					}
					seen[m.Name] = true
				}
			}
		}
	}
	for _, name := range []string{"urdr.lag.events", "urdr.events.applied"} {
		if !seen[name] {
			t.Errorf("%s was not reported for mailer", name)
		}
	}
}

// The database keeps no record of what a handler skips, so the counter has to
// include it, beside what WithGiveUpAfter skips.
func TestSkippedEventsAreCounted(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	tr := newTraced(t)
	for name, err := range map[string]error{"decides": urdr.Skip(errors.New("not mine")), "expires": errors.New("down")} {
		reacting.OnEvery(urdr.NewAction(tr.app, name, urdr.WithGiveUpAfter(time.Millisecond)), tr.accounts, name, func(context.Context, reacting.Event[*testv1.AccountEvent]) error {
			return err
		}, urdr.WithOptionalProcessing())
	}
	tr.migrate(t)
	if _, err := tr.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	run(t, tr.app)
	urdrtest.Settle(t, tr.app)
	var rm metricdata.ResourceMetrics
	if err := tr.metrics.Collect(ctx, &rm); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "urdr.events.skipped" {
				continue
			}
			for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
				name, _ := dp.Attributes.Value("urdr.reactor")
				got[name.AsString()] = dp.Value
			}
		}
	}
	// A crash or a lost grant can count an event again.
	if len(got) != 2 || got["decides"] < 1 || got["expires"] < 1 {
		t.Errorf("counted %v, want the event for each group", got)
	}
}

type observeScans struct {
	urdr.Cell
	due atomic.Int64
}

func (c *observeScans) ScanState(ctx context.Context, r *urdrv1.ScanStateRequest) (*urdrv1.ScanStateResponse, error) {
	if strings.HasPrefix(r.GetPrefix(), "due/") && r.GetPoller() == "" {
		c.due.Add(1)
	}
	return c.Cell.ScanState(ctx, r)
}

func TestMetricsDoNotScanSchedules(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	cell := &observeScans{Cell: open()}
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	app := urdr.New(cell, urdr.WithExtensions(func(x *urdr.Extender) { x.MeterProvider(mp) }))
	stream := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	entered, release := make(chan struct{}), make(chan struct{})
	cmd := urdr.NewCommand(stream, (*testv1.DepositRequest).GetAccountId, func(s Account, ctx context.Context, r *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return s.Deposit(ctx, r)
	}, urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId), urdr.WithTargetRules[*testv1.DepositRequest]("test"))
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := scheduleNew(t.Context(), cmd, "due", time.Now().Add(-time.Second), depositReq("a", 1)); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	defer close(release)
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("timer did not run")
	}
	before := cell.due.Load()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	if n := cell.due.Load() - before; n != 0 {
		t.Errorf("collecting metrics scanned due/ %d times", n)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "urdr.scheduled.overdue" {
				points := m.Data.(metricdata.Gauge[int64]).DataPoints
				if len(points) != 1 || points[0].Value != 1 {
					t.Fatalf("overdue = %v, want 1", points)
				}
				return
			}
		}
	}
	t.Fatal("no overdue sample from timer worker")
}
