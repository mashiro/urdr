package urdr_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/coord/coordtest"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

// reacted keeps the positions of the events a reactor reacted to, in
// order.
type reacted struct {
	mu        sync.Mutex
	positions []uint64
}

func (r *reacted) react(_ context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.positions = append(r.positions, re.Position)
	return nil
}

func (r *reacted) to() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.positions)
}

// witness registers a reactor that is not paused on the accounts, which
// Settle waits for. A test of what a paused reactor leaves undone settles
// after the events it stores: once the witness has reacted to them, a
// reactor beside it that reacted too has had the notices and the time
// to, so that finding it has not means something. A reactor beside it
// takes connections of its own: the tests size their pools for both.
func witness(app *urdr.App, accounts *urdr.Stream[Account, *testv1.AccountEvent]) *reacted {
	seen := &reacted{}
	urdr.React(urdr.NewReactor(app, "witness"), accounts, seen.react)
	return seen
}

// settled waits for the app to settle, and checks that the witness has
// then reacted to the event at each position.
func (r *reacted) settled(t *testing.T, app *urdr.App, positions ...uint64) {
	t.Helper()
	urdrtest.Settle(t, app)
	got := r.to()
	for _, p := range positions {
		if !slices.Contains(got, p) {
			t.Fatalf("the witness reacted to %v when Settle returned, want the event at %d among them", got, p)
		}
	}
}

// reactor returns the status of the reactor partition of the name.
func reactor(t *testing.T, app *urdr.App, name string) urdr.Progress {
	t.Helper()
	s, err := app.Status(awaitCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range s.Reactors {
		if p.Name == name {
			return p
		}
	}
	t.Fatalf("no reactor %s in %+v", name, s)
	return urdr.Progress{}
}

func TestAPausedReactorWaitsWithItsEventsUntilItIsResumed(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	// Two reactors need more connections than the default pool has.
	f := newFixtureOn(t, partitioned)
	mailer := urdr.NewReactor(f.app, "mailer")
	mails, seen := &reacted{}, &reacted{}
	urdr.React(mailer, f.accounts, mails.react)
	// A reactor that is not paused, which Settle waits for.
	urdr.React(urdr.NewReactor(f.app, "witness"), f.accounts, seen.react)
	f.migrate(t)
	urdrtest.Run(t, f.app)

	first := deposits(t, f, 1)
	urdrtest.Settle(t, f.app)
	if err := mailer.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	wantCode(t, mailer.Pause(ctx), connect.CodeFailedPrecondition)
	second := deposits(t, f, 2)
	third := deposits(t, f, 3)
	// Settle waits for the witness, and not for the paused reactor.
	urdrtest.Settle(t, f.app)
	if got, want := seen.to(), []uint64{first.Position, second.Position, third.Position}; !slices.Equal(got, want) {
		t.Errorf("the witness reacted to %v when Settle returned, want %v", got, want)
	}
	if got := mails.to(); !slices.Equal(got, []uint64{first.Position}) {
		t.Errorf("the paused reactor reacted to %v, want only the event before the pause, at %d", got, first.Position)
	}
	if p := reactor(t, f.app, "mailer"); !p.Paused || p.Behind != 2 || p.Position != first.Position || p.Err != nil {
		t.Errorf("progress = %+v, want it paused at %d, 2 events behind, with no failure", p, first.Position)
	}
	if p := reactor(t, f.app, "witness"); p.Paused {
		t.Errorf("progress = %+v, want the other reactor not paused", p)
	}
	if err := mailer.Err(); err != nil {
		t.Errorf("Err = %v, want none while paused", err)
	}
	if err := f.app.Check(ctx); err != nil {
		t.Errorf("Check = %v, want a paused reactor not to fail it", err)
	}

	if err := mailer.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	wantCode(t, mailer.Resume(ctx), connect.CodeFailedPrecondition)
	urdrtest.Settle(t, f.app)
	if got, want := mails.to(), []uint64{first.Position, second.Position, third.Position}; !slices.Equal(got, want) {
		t.Errorf("the resumed reactor reacted to %v, want each event once: %v", got, want)
	}
	if p := reactor(t, f.app, "mailer"); p.Paused || p.Behind != 0 {
		t.Errorf("progress = %+v, want it resumed and caught up", p)
	}
}

func TestAPauseHoldsInEveryProcessAndAfterARestart(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	// A process that runs nothing pauses the reactor, before any process
	// has run it.
	operator := urdr.NewReactor(f.app, "mailer", urdr.WithPartitions(2))
	f.migrate(t)
	if err := operator.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	first := deposits(t, f, 1)

	mails := &reacted{}
	var seen *reacted
	start := func() (*urdr.App, context.CancelFunc, <-chan struct{}) {
		app := urdr.New(f.another())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		urdr.React(urdr.NewReactor(app, "mailer", urdr.WithPartitions(2)), accounts, mails.react)
		seen = witness(app, accounts)
		runCtx, stop := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			app.Run(runCtx)
			close(done)
		}()
		t.Cleanup(func() {
			stop()
			<-done
		})
		return app, stop, done
	}
	app, stop, done := start()
	seen.settled(t, app, first.Position)
	if got := mails.to(); len(got) != 0 {
		t.Errorf("the reactor paused before it first ran reacted to %v, want nothing", got)
	}
	for _, name := range []string{"mailer#0/2", "mailer#1/2"} {
		if p := reactor(t, app, name); !p.Paused {
			t.Errorf("progress = %+v, want every partition paused", p)
		}
	}
	stop()
	<-done

	// The next process finds it paused too.
	app, _, _ = start()
	second := deposits(t, f, 2)
	seen.settled(t, app, second.Position)
	if got := mails.to(); len(got) != 0 {
		t.Errorf("the paused reactor reacted to %v, want nothing", got)
	}
	// Resumed from the process that does not run it.
	if err := operator.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, app)
	if got, want := mails.to(), []uint64{first.Position, second.Position}; !slices.Equal(got, want) {
		t.Errorf("the resumed reactor reacted to %v, want each event once: %v", got, want)
	}
}

// A pause and a resume are in the database: with a Signal that tells of
// neither, the process running the reactor still finds both there, the
// resume later.
func TestAPauseAndAResumeAreFoundWithoutTheirNotices(t *testing.T) {
	t.Parallel()
	for name, signal := range map[string]func() coord.Signal{
		"lost": func() coord.Signal { return &coordtest.LostSignal{} },
		"down": func() coord.Signal { return &coordtest.DownSignal{} },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			// Two reactors need more connections than the default pool
			// has.
			f := newFixtureWith(t, func() (coord.Signal, coord.Leases) { return signal(), nil }, partitioned)
			// The fixture's process runs nothing: it stores the events
			// and pauses the reactor that another process runs.
			operator := urdr.NewReactor(f.app, "mailer")
			f.migrate(t)
			worker := urdr.New(f.another())
			var mails reacted
			accounts := urdr.NewStream[Account, *testv1.AccountEvent](worker, "account")
			urdr.React(urdr.NewReactor(worker, "mailer"), accounts, mails.react)
			seen := witness(worker, accounts)
			urdrtest.Run(t, worker)

			first := deposits(t, f, 1)
			urdrtest.Settle(t, worker)
			if err := operator.Pause(ctx); err != nil {
				t.Fatal(err)
			}
			second := deposits(t, f, 2)
			seen.settled(t, worker, second.Position)
			if got := mails.to(); !slices.Equal(got, []uint64{first.Position}) {
				t.Errorf("the paused reactor reacted to %v, want only the event before the pause, at %d", got, first.Position)
			}
			if err := operator.Resume(ctx); err != nil {
				t.Fatal(err)
			}
			urdrtest.Settle(t, worker)
			if got, want := mails.to(), []uint64{first.Position, second.Position}; !slices.Equal(got, want) {
				t.Errorf("the resumed reactor reacted to %v, want each event once: %v", got, want)
			}
		})
	}
}

func TestAPauseStopsTheReactionsOfABatchAlreadyRead(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	mailer := urdr.NewReactor(f.app, "mailer")
	seen := witness(f.app, f.accounts)
	var mails reacted
	entered, release := make(chan struct{}), make(chan struct{})
	urdr.React(mailer, f.accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		if err := mails.react(ctx, re); err != nil {
			return err
		}
		if re.Event.GetDeposited().GetAmount() == 13 {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			// Giving up on the event is written with the position, so the
			// position is recorded after this reaction rather than after
			// the batch.
			return urdr.Skip(errors.New("unlucky"))
		}
		return nil
	})
	f.migrate(t)
	// One batch: the three events are there to read when Run starts.
	first := deposits(t, f, 13)
	second := deposits(t, f, 2)
	third := deposits(t, f, 3)
	f.readable(t, 3)
	urdrtest.Run(t, f.app)

	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("the reactor did not begin the first reaction")
	}
	if err := mailer.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	close(release)
	// The reaction in progress finishes and is recorded.
	eventually(t, "the reaction that was in progress is recorded", func() bool { return passed(t, f.db, "mailer", first.Position) })
	// An event stored once the position is recorded, which the reactor
	// would go on to after the batch's other two.
	fourth := deposits(t, f, 4)
	seen.settled(t, f.app, third.Position, fourth.Position)
	if got := mails.to(); !slices.Equal(got, []uint64{first.Position}) {
		t.Errorf("the reactor reacted to %v, want only the reaction in progress when it was paused, to %d", got, first.Position)
	}
	if p := reactor(t, f.app, "mailer"); !p.Paused || p.Position != first.Position || p.Behind != 3 {
		t.Errorf("progress = %+v, want it paused at %d with the batch's other 2 events and the one stored since to go", p, first.Position)
	}

	if err := mailer.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	if got, want := mails.to(), []uint64{first.Position, second.Position, third.Position, fourth.Position}; !slices.Equal(got, want) {
		t.Errorf("the resumed reactor reacted to %v, want each event once: %v", got, want)
	}
}

func TestPausingForgetsTheFailureAReactorRetries(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	mailer := urdr.NewReactor(f.app, "mailer")
	seen := witness(f.app, f.accounts)
	var mails reacted
	var fixed atomic.Bool
	urdr.React(mailer, f.accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		if !fixed.Load() && re.Event.GetDeposited().GetAmount() == 13 {
			return errors.New("unlucky")
		}
		return mails.react(ctx, re)
	})
	f.migrate(t)
	urdrtest.Run(t, f.app)

	failing := deposits(t, f, 13)
	last := deposits(t, f, 2)
	eventually(t, "the failure is recorded", func() bool { return reactor(t, f.app, "mailer").Failing == failing.Position })
	// The process reports the error once it has recorded the failure:
	// waited for, so that finding none below is the pause's doing.
	eventually(t, "the reactor reports the error it retries", func() bool { return mailer.Err() != nil })
	if err := mailer.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	// It stops retrying once it finds that it is paused: at its next
	// attempt at the latest.
	eventually(t, "the reactor retries nothing", func() bool { return mailer.Err() == nil })
	if p := reactor(t, f.app, "mailer"); !p.Paused || p.Err != nil || p.Failing != 0 {
		t.Errorf("progress = %+v, want it paused with the failure forgotten", p)
	}
	seen.settled(t, f.app, failing.Position, last.Position)
	if got := mails.to(); len(got) != 0 {
		t.Errorf("the paused reactor reacted to %v, want nothing", got)
	}

	fixed.Store(true)
	if err := mailer.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	if got, want := mails.to(), []uint64{failing.Position, last.Position}; !slices.Equal(got, want) {
		t.Errorf("the resumed reactor reacted to %v, want %v", got, want)
	}
}

// A reaction that is in progress when the reactor is paused and then
// fails is a failure of the paused reactor: it is neither recorded nor
// retried, and the reaction is tried again once the reactor is resumed.
func TestAReactionThatFailsAfterThePauseIsTriedAgainOnceResumed(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	tr := newTracedOn(t, func(trace.TracerProvider) []postgrestest.Option { return partitioned })
	mailer := urdr.NewReactor(tr.app, "mailer")
	seen := witness(tr.app, tr.accounts)
	var mails reacted
	var tries atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	urdr.React(mailer, tr.accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		if tries.Add(1) == 1 {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			return errors.New("the mail server went down")
		}
		return mails.react(ctx, re)
	})
	tr.migrate(t)
	urdrtest.Run(t, tr.app)

	first := deposits(t, tr.fixture, 1)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("the reactor did not begin the reaction")
	}
	if err := mailer.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	close(release)
	// The partition reports the failure, and is told that the reactor is
	// paused: nothing is recorded.
	tr.spanWhere(t, "urdr.report mailer", func(s sdktrace.ReadOnlySpan) bool {
		return attr(s, "urdr.position").AsInt64() == int64(first.Position) && s.Status().Code != codes.Error
	})
	second := deposits(t, tr.fixture, 2)
	seen.settled(t, tr.app, first.Position, second.Position)
	if p := reactor(t, tr.app, "mailer"); !p.Paused || p.Err != nil || p.Failing != 0 || p.Position != 0 || p.Behind != 2 {
		t.Errorf("progress = %+v, want it paused before both events, with no failure recorded", p)
	}
	if err := mailer.Err(); err != nil {
		t.Errorf("Err = %v, want none while paused", err)
	}
	if got := tries.Load(); got != 1 {
		t.Errorf("the reaction was tried %d times, want only the one in progress when the reactor was paused", got)
	}
	if got := len(tr.named("urdr.backoff mailer")); got != 0 {
		t.Errorf("the paused reactor waited to retry %d times, want it to wait for the resume alone", got)
	}

	if err := mailer.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, tr.app)
	if got, want := mails.to(), []uint64{first.Position, second.Position}; !slices.Equal(got, want) {
		t.Errorf("the resumed reactor reacted to %v, want the reaction that failed tried again, and the next: %v", got, want)
	}
}

// WithGiveUpAfter counts from the first failure after the resume: the
// time an event failed for before the pause, and the pause, do not count.
func TestAResumedReactorGivesUpCountingFromItsResume(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	const after = 300 * time.Millisecond
	down := func(_ context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		if r.ID == "stuck" {
			return errors.New("the mail server rejects it")
		}
		return nil
	}
	mail := urdr.NewReactor(f.app, "mail", urdr.WithGiveUpAfter(after))
	urdr.React(mail, f.accounts, down)
	// A reactor that fails on the same event and is not paused: once it
	// has given up on it, the time to give up has passed since the event
	// began failing.
	clock := urdr.NewReactor(f.app, "clock", urdr.WithGiveUpAfter(after))
	urdr.React(clock, f.accounts, down)
	f.migrate(t)
	urdrtest.Run(t, f.app)
	skipped := func(r *urdr.Reactor) int {
		t.Helper()
		sk, err := r.Skipped(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return len(sk)
	}

	stuck, err := f.deposit.Execute(ctx, depositReq("stuck", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the failure is recorded", func() bool { return reactor(t, f.app, "mail").Failing == stuck.Position })
	if err := mail.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reactor that is not paused gives up on the event", func() bool { return skipped(clock) == 1 })
	if n := skipped(mail); n != 0 {
		t.Fatalf("the paused reactor gave up on %d events, want none while it is paused", n)
	}

	resumed := time.Now()
	if err := mail.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the resumed reactor gives up on the event", func() bool { return skipped(mail) == 1 })
	if d := time.Since(resumed); d < after {
		t.Errorf("gave up %v after it was resumed, want it to count %v from the first failure after the resume", d, after)
	}
	urdrtest.Settle(t, f.app)
}

// A reactor whose partitions change while it is paused stays paused
// under its new names, and when resumed goes on from where it was: no
// event that waited is lost.
func TestAReactorRepartitionedWhilePausedGoesOnWhenResumed(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	f.migrate(t)
	var mails reacted
	var seen *reacted
	start := func(opts ...urdr.ReactorOption) (*urdr.App, *urdr.Reactor, context.CancelFunc, <-chan struct{}) {
		app := urdr.New(f.another())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		mailer := urdr.NewReactor(app, "mailer", opts...)
		urdr.React(mailer, accounts, mails.react)
		seen = witness(app, accounts)
		runCtx, stop := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			app.Run(runCtx)
			close(done)
		}()
		t.Cleanup(func() {
			stop()
			<-done
		})
		return app, mailer, stop, done
	}
	// to stores a deposit to each account, the streams of several
	// partitions, and returns the events' positions.
	to := func(ids ...string) []uint64 {
		t.Helper()
		var positions []uint64
		for _, id := range ids {
			res, err := f.deposit.Execute(ctx, depositReq(id, 1))
			if err != nil {
				t.Fatal(err)
			}
			positions = append(positions, res.Position)
		}
		return positions
	}

	app, mailer, stop, done := start()
	before := to("a", "b")
	urdrtest.Settle(t, app)
	if err := mailer.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	waiting := to("c", "d", "e", "f")
	seen.settled(t, app, waiting...)
	stop()
	<-done

	// The next version runs it in three partitions.
	app, mailer, _, _ = start(urdr.WithPartitions(3))
	waiting = append(waiting, to("g", "h")...)
	seen.settled(t, app, waiting[len(waiting)-2:]...)
	if got := mails.to(); !slices.Equal(got, before) {
		t.Errorf("the paused reactor reacted to %v, want only the events before the pause: %v", got, before)
	}
	for _, name := range []string{"mailer#0/3", "mailer#1/3", "mailer#2/3"} {
		if p := reactor(t, app, name); !p.Paused || p.Position != before[1] {
			t.Errorf("progress = %+v, want the partition paused where the reactor was, at %d", p, before[1])
		}
	}

	if err := mailer.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, app)
	// The partitions react at the same time, each to its streams' events
	// in order.
	got := mails.to()
	slices.Sort(got)
	if want := append(slices.Clone(before), waiting...); !slices.Equal(got, want) {
		t.Errorf("the resumed reactor reacted to %v, want each event once: %v", got, want)
	}
}

func TestAPausedRelayPublishesNothingUntilItIsResumed(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	b := &broker{}
	relay := urdr.NewRelay(f.app, "broker", b)
	urdr.Publish(relay, f.accounts)
	seen := witness(f.app, f.accounts)
	f.migrate(t)
	urdrtest.Run(t, f.app)

	first := deposits(t, f, 1)
	urdrtest.Settle(t, f.app)
	if err := relay.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	second := deposits(t, f, 2)
	seen.settled(t, f.app, second.Position)
	if got, want := ids(b.messages()), []string{strconv.FormatUint(first.Position, 10)}; !slices.Equal(got, want) {
		t.Errorf("the broker took %v from the paused relay, want only %v", got, want)
	}
	if p := reactor(t, f.app, "broker"); !p.Paused || p.Behind != 1 {
		t.Errorf("progress = %+v, want the relay paused, an event behind", p)
	}

	if err := relay.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	want := []string{strconv.FormatUint(first.Position, 10), strconv.FormatUint(second.Position, 10)}
	if got := ids(b.messages()); !slices.Equal(got, want) {
		t.Errorf("the broker took %v, want each deposit once: %v", got, want)
	}
}

func TestAnOperatorPausesAndResumesAReactor(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	var mails reacted
	urdr.React(urdr.NewReactor(f.app, "mailer"), f.accounts, mails.react)
	// A projection, which is no reactor to pause, and which Settle waits
	// for as it does for a witness.
	ledger := urdr.NewBackground(f.app, "ledger")
	f.migrate(t)
	urdrtest.Run(t, f.app)
	actor := func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			return next(urdr.WithActor(ctx, "ops"), spec, stream)
		}
	}
	srv := httptest.NewServer(f.app.AdminHandler(urdr.Interceptors(actor)))
	t.Cleanup(srv.Close)
	inApp := urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))

	// A projection, and a name nothing has, are not reactors.
	for _, name := range []string{"ledger", "nothing", "mailer#0/1"} {
		_, err := inApp.PauseReactor(ctx, urdrv1.PauseReactorRequest_builder{Name: name}.Build())
		wantCode(t, err, connect.CodeNotFound)
		_, err = inApp.ResumeReactor(ctx, urdrv1.ResumeReactorRequest_builder{Name: name}.Build())
		wantCode(t, err, connect.CodeNotFound)
	}
	_, err := inApp.ResumeReactor(ctx, urdrv1.ResumeReactorRequest_builder{Name: "mailer"}.Build())
	wantCode(t, err, connect.CodeFailedPrecondition)

	if _, err := inApp.PauseReactor(ctx, urdrv1.PauseReactorRequest_builder{Name: "mailer"}.Build()); err != nil {
		t.Fatal(err)
	}
	_, err = inApp.PauseReactor(ctx, urdrv1.PauseReactorRequest_builder{Name: "mailer"}.Build())
	wantCode(t, err, connect.CodeFailedPrecondition)
	deposited := deposits(t, f, 1)
	urdrtest.Settle(t, f.app)
	if err := ledger.Await(ctx, deposited.Position); err != nil {
		t.Fatal(err)
	}
	if got := mails.to(); len(got) != 0 {
		t.Errorf("the paused reactor reacted to %v, want nothing", got)
	}
	status, err := inApp.GetStatus(ctx, &urdrv1.GetStatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if rs := status.GetReactors(); len(rs) != 1 || rs[0].GetName() != "mailer" || !rs[0].GetPaused() || rs[0].GetBehind() != 1 {
		t.Errorf("reactors = %v, want mailer paused, an event behind", rs)
	}
	if ps := status.GetProjections(); len(ps) != 1 || ps[0].GetName() != "ledger" || ps[0].GetPaused() {
		t.Errorf("projections = %v, want the ledger, not paused", ps)
	}

	// The standalone server resumes it on the database alone.
	standalone := standaloneClient(t, f)
	awaitRecorded(t, standalone)
	if _, err := standalone.ResumeReactor(ctx, urdrv1.ResumeReactorRequest_builder{Name: "mailer"}.Build()); err != nil {
		t.Fatal(err)
	}
	_, err = standalone.ResumeReactor(ctx, urdrv1.ResumeReactorRequest_builder{Name: "mailer"}.Build())
	wantCode(t, err, connect.CodeFailedPrecondition)
	urdrtest.Settle(t, f.app)
	if got := mails.to(); !slices.Equal(got, []uint64{deposited.Position}) {
		t.Errorf("the resumed reactor reacted to %v, want the deposit at %d", got, deposited.Position)
	}

	list, err := inApp.ListRequests(ctx, urdrv1.ListRequestsRequest_builder{Name: "mailer"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	rs := list.GetRequests()
	if len(rs) != 2 {
		t.Fatalf("requests = %v, want the resume and the pause", rs)
	}
	for i, want := range []struct {
		kind  urdrv1.RequestKind
		actor string
	}{{urdrv1.RequestKind_REQUEST_KIND_RESUME, ""}, {urdrv1.RequestKind_REQUEST_KIND_PAUSE, "ops"}} {
		if r := rs[i]; r.GetKind() != want.kind || r.GetActor() != want.actor || r.GetPosition() != 0 ||
			r.GetState() != urdrv1.RequestState_REQUEST_STATE_SUCCEEDED || r.GetFinishedAt() == nil {
			t.Errorf("request %d = %v, want a %v by %q, succeeded", i, r, want.kind, want.actor)
		}
	}
}

func TestPausingAndResumingAReactorIsTracedAndAMetric(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	mailer := urdr.NewReactor(tr.app, "mailer")
	urdr.React(mailer, tr.accounts, (&reacted{}).react)
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	paused := func() int64 {
		var rm metricdata.ResourceMetrics
		if err := tr.metrics.Collect(t.Context(), &rm); err != nil {
			t.Fatal(err)
		}
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if g, ok := m.Data.(metricdata.Gauge[int64]); ok && m.Name == "urdr.paused" {
					if len(g.DataPoints) != 1 {
						t.Fatalf("urdr.paused has %d data points, want the reactor's", len(g.DataPoints))
					}
					if v, _ := g.DataPoints[0].Attributes.Value("urdr.reactor"); v.AsString() != "mailer" {
						t.Errorf("urdr.paused's attributes = %v, want the reactor", g.DataPoints[0].Attributes)
					}
					return g.DataPoints[0].Value
				}
			}
		}
		t.Fatal("no urdr.paused among the metrics")
		return 0
	}

	ctx, operator := tr.tracer.Start(t.Context(), "operator")
	if err := mailer.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	if got := paused(); got != 1 {
		t.Errorf("urdr.paused = %d while the reactor is paused, want 1", got)
	}
	wantCode(t, mailer.Pause(ctx), connect.CodeFailedPrecondition)
	if err := mailer.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	operator.End()
	if got := paused(); got != 0 {
		t.Errorf("urdr.paused = %d once the reactor is resumed, want 0", got)
	}
	ok := func(s sdktrace.ReadOnlySpan) bool { return s.Status().Code != codes.Error }
	for _, name := range []string{"urdr.pause mailer", "urdr.resume mailer"} {
		s := tr.spanWhere(t, name, ok)
		if s.Parent().SpanID() != operator.SpanContext().SpanID() {
			t.Errorf("%s is not a child of the span it was asked in", name)
		}
		if attr(s, "urdr.reactor").AsString() != "mailer" {
			t.Errorf("%s's attributes = %v, want the reactor", name, s.Attributes())
		}
	}
	// The pause that was refused failed.
	tr.spanWhere(t, "urdr.pause mailer", func(s sdktrace.ReadOnlySpan) bool { return s.Status().Code == codes.Error })
}

func TestANewReactorWithNewEventsOnlyStartsAfterTheEventsThereAre(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	// Stored before the reactor first runs.
	old := deposits(t, f, 1, 2)
	f.readable(t, 2)

	var fresh, whole reacted
	start := func(name string, r *reacted, opts ...urdr.ReactorOption) *urdr.App {
		app := urdr.New(f.another())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		urdr.React(urdr.NewReactor(app, name, opts...), accounts, r.react)
		urdrtest.Run(t, app)
		urdrtest.Settle(t, app)
		return app
	}
	app := start("fresh", &fresh, urdr.WithNewEventsOnly())
	if p := reactor(t, app, "fresh"); p.Position != old.Position || p.Behind != 0 {
		t.Errorf("progress = %+v, want the new reactor at the last event there was, %d", p, old.Position)
	}
	// Without the option a new reactor starts from the first event.
	start("whole", &whole)
	if got := whole.to(); len(got) != 2 {
		t.Errorf("a new reactor without the option reacted to %v, want the 2 events there were", got)
	}

	added := deposits(t, f, 3)
	urdrtest.Settle(t, app)
	if got := fresh.to(); !slices.Equal(got, []uint64{added.Position}) {
		t.Errorf("the reactor reacted to %v, want only the event stored after it first ran, at %d", got, added.Position)
	}
}

func TestWithNewEventsOnlyDoesNothingForAReactorThatHasRun(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixtureOn(t, partitioned)
	f.migrate(t)
	var mails reacted
	start := func(opts ...urdr.ReactorOption) (*urdr.App, context.CancelFunc, <-chan struct{}) {
		app := urdr.New(f.another())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		urdr.React(urdr.NewReactor(app, "mailer", opts...), accounts, mails.react)
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			app.Run(runCtx)
			close(done)
		}()
		t.Cleanup(func() {
			stop()
			<-done
		})
		return app, stop, done
	}
	// It runs once before any event is stored: its position is recorded.
	app, stop, done := start()
	urdrtest.Settle(t, app)
	first := deposits(t, f, 1)
	urdrtest.Settle(t, app)
	stop()
	<-done
	// Stored while no process runs the reactor.
	second := deposits(t, f, 2)
	third := deposits(t, f, 3)

	// The next version adds the option, and partitions.
	app, _, _ = start(urdr.WithNewEventsOnly(), urdr.WithPartitions(2))
	urdrtest.Settle(t, app)
	if got, want := mails.to(), []uint64{first.Position, second.Position, third.Position}; !slices.Equal(got, want) {
		t.Errorf("the reactor reacted to %v, want what was stored while it did not run too: %v", got, want)
	}
}

// On a database with no events yet, too, the reactor's place is decided
// by Migrate: there is no event to record it after, and it is no longer
// new, so that an event stored before Run first runs the reactor is
// reacted to.
func TestMigrateDecidesWhereANewReactorWithNewEventsOnlyStarts(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var fresh reacted
	urdr.React(urdr.NewReactor(f.app, "fresh", urdr.WithNewEventsOnly()), f.accounts, fresh.react)
	f.migrate(t)
	// Stored, and there to read, before Run starts: a reactor that Run
	// placed would start after it.
	first := deposits(t, f, 1)
	f.readable(t, 1)
	urdrtest.Run(t, f.app)
	second := deposits(t, f, 2)
	urdrtest.Settle(t, f.app)
	if got, want := fresh.to(), []uint64{first.Position, second.Position}; !slices.Equal(got, want) {
		t.Errorf("the reactor reacted to %v, want the events stored once the application had migrated: %v", got, want)
	}
}

func TestANewReactorWithNewEventsOnlyReactsToWhatIsStoredAfterMigrate(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	// Stored before the application with the reactor migrates.
	old := deposits(t, f, 1, 2)
	f.readable(t, 2)

	app := urdr.New(f.another())
	var fresh reacted
	urdr.React(urdr.NewReactor(app, "fresh", urdr.WithNewEventsOnly()), urdr.NewStream[Account, *testv1.AccountEvent](app, "account"), fresh.react)
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if p := reactor(t, app, "fresh"); p.Position != old.Position || p.Behind != 0 {
		t.Errorf("progress = %+v, want the new reactor at the last event there was when it migrated, %d", p, old.Position)
	}
	// Stored between Migrate and Run: by another process, or by this one
	// serving before its Run has started the reactor.
	between := deposits(t, f, 3)
	// Migrating again, as every process does when it starts, moves
	// nothing.
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	after := deposits(t, f, 4)
	urdrtest.Settle(t, app)
	if got, want := fresh.to(), []uint64{between.Position, after.Position}; !slices.Equal(got, want) {
		t.Errorf("the reactor reacted to %v, want the events stored after it migrated: %v", got, want)
	}
}

// Migrate leaves a reactor that something is recorded for as it is. A
// deploy's migration, by a process that registers the reactor with
// other partitions than the processes still running it, moves it
// nowhere and forgets no failure of theirs. The first Run with the new
// partitions moves the reactor, from where the old ones are by then, so
// that what they reacted to after the migration is not reacted to
// again.
func TestMigrateLeavesAReactorWithOtherPartitionsToRun(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	f.migrate(t)
	var mails reacted
	var fixed atomic.Bool
	// version is a process of a deployment that runs the reactor in n
	// partitions.
	version := func(n int) *urdr.App {
		app := urdr.New(f.another())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		urdr.React(urdr.NewReactor(app, "mailer", urdr.WithPartitions(n)), accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
			if !fixed.Load() && re.Event.GetDeposited().GetAmount() == 13 {
				return errors.New("unlucky")
			}
			return mails.react(ctx, re)
		})
		return app
	}
	var stored []uint64
	to := func(amount int64, ids ...string) uint64 {
		t.Helper()
		for _, id := range ids {
			res, err := f.deposit.Execute(ctx, depositReq(id, amount))
			if err != nil {
				t.Fatal(err)
			}
			stored = append(stored, res.Position)
		}
		return stored[len(stored)-1]
	}
	once := func(when string) {
		t.Helper()
		got := mails.to()
		slices.Sort(got)
		if !slices.Equal(got, stored) {
			t.Fatalf("%s the reactor has reacted to %v, want each event once: %v", when, got, stored)
		}
	}
	// failing reports whether a partition of the running reactor has
	// the failure on the event recorded.
	failing := func(app *urdr.App, position uint64) bool {
		t.Helper()
		s, err := app.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return slices.ContainsFunc(s.Reactors, func(p urdr.Progress) bool { return p.Failing == position })
	}

	// The deployment before runs the reactor in two partitions, one of
	// which is failing on an event when the next one migrates.
	old := version(2)
	runCtx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		old.Run(runCtx)
		close(done)
	}()
	t.Cleanup(func() {
		stop()
		<-done
	})
	to(1, "a", "b", "c")
	urdrtest.Settle(t, old)
	unlucky := to(13, "d")
	eventually(t, "the failure is recorded", func() bool { return failing(old, unlucky) })

	// The next deployment's migration, with one partition.
	next := version(1)
	if err := next.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if p := reactor(t, next, "mailer"); p.Position != 0 {
		t.Errorf("progress under the new name after Migrate = %+v, want nothing recorded: Run moves the reactor", p)
	}
	if !failing(old, unlucky) {
		t.Error("Migrate with other partitions forgot the failure of a partition that is still running")
	}
	// The old processes go on meanwhile.
	to(1, "e", "f")
	fixed.Store(true)
	urdrtest.Settle(t, old)
	once("before the old process stopped,")
	stop()
	<-done

	// The next deployment's process moves the reactor as it first runs
	// it: from where the old partitions stopped, not from where they
	// were when it migrated.
	urdrtest.Run(t, next)
	last := to(1, "g")
	urdrtest.Settle(t, next)
	once("after the next deployment ran,")
	if p := reactor(t, next, "mailer"); p.Position != last {
		t.Errorf("progress under the new name = %+v, want it at the last event, %d", p, last)
	}
}
