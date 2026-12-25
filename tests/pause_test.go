package urdr_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

// reacted keeps the keys of the events a group reacted to, in order.
type reacted struct {
	mu   sync.Mutex
	keys []string
}

func (r *reacted) react(_ context.Context, re reacting.Event[*testv1.AccountEvent]) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.keys = append(r.keys, re.Position)
	return nil
}

func (r *reacted) to() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.keys)
}

// witness registers a group that is not paused on the accounts, which
// Settle waits for. A test of what a paused group leaves undone settles
// after the events it stores: once the witness has reacted to them, a
// group beside it that reacted too has had the notices and the time
// to, so that finding it has not means something. A group beside it
// takes connections of its own: the tests size their pools for both.
func witness(app *urdr.App, accounts *urdr.Stream[Account, *testv1.AccountEvent]) *reacted {
	seen := &reacted{}
	reacting.OnEvery(urdr.NewAction(app, "witness"), accounts, "witness", seen.react)
	return seen
}

// settled waits for the app to settle, and checks that the witness has
// then reacted to the event at each key.
func (r *reacted) settled(t *testing.T, app *urdr.App, keys ...string) {
	t.Helper()
	urdrtest.Settle(t, app)
	got := r.to()
	for _, k := range keys {
		if !slices.Contains(got, k) {
			t.Fatalf("the witness reacted to %v when Settle returned, want the event at %s among them", got, k)
		}
	}
}

// group returns the status of the group partition of the name.
func reactor(t *testing.T, app *urdr.App, name string) urdr.Progress {
	t.Helper()
	s, err := ops.ReadStatus(awaitCtx(t), app)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range s.Groups {
		if p.Name == name {
			return p
		}
	}
	t.Fatalf("no group %s in %+v", name, s)
	return urdr.Progress{}
}

func TestAPausedReactorWaitsWithItsEventsUntilItIsResumed(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	// Two groups need more connections than the default pool has.
	f := newFixtureOn(t, partitioned)
	mailer := urdr.NewAction(f.app, "mailer")
	mails, seen := &reacted{}, &reacted{}
	reacting.OnEvery(mailer, f.accounts, "mailer", mails.react)
	// A group that is not paused, which Settle waits for.
	reacting.OnEvery(urdr.NewAction(f.app, "witness"), f.accounts, "witness", seen.react)
	f.migrate(t)
	urdrtest.Run(t, f.app)

	first := deposits(t, f, 1)
	urdrtest.Settle(t, f.app)
	if err := ops.Pause(ctx, mailer); err != nil {
		t.Fatal(err)
	}
	wantCode(t, ops.Pause(ctx, mailer), connect.CodeFailedPrecondition)
	second := deposits(t, f, 2)
	third := deposits(t, f, 3)
	// Settle waits for the witness, and not for the paused group.
	urdrtest.Settle(t, f.app)
	if got, want := seen.to(), []string{endOf(t, first.Token), endOf(t, second.Token), endOf(t, third.Token)}; !slices.Equal(got, want) {
		t.Errorf("the witness reacted to %v when Settle returned, want %v", got, want)
	}
	if got := mails.to(); !slices.Equal(got, []string{endOf(t, first.Token)}) {
		t.Errorf("the paused group reacted to %v, want only the event before the pause, at %s", got, endOf(t, first.Token))
	}
	if p := reactor(t, f.app, "mailer"); !p.Paused || p.Behind != 2 || p.Err != nil {
		t.Errorf("progress = %+v, want it paused, 2 events behind, with no failure", p)
	}
	if p := reactor(t, f.app, "witness"); p.Paused {
		t.Errorf("progress = %+v, want the other group not paused", p)
	}
	if err := mailer.Err(); err != nil {
		t.Errorf("Err = %v, want none while paused", err)
	}
	if err := f.app.Check(ctx); err != nil {
		t.Errorf("Check = %v, want a paused group not to fail it", err)
	}

	if err := ops.Resume(ctx, mailer); err != nil {
		t.Fatal(err)
	}
	wantCode(t, ops.Resume(ctx, mailer), connect.CodeFailedPrecondition)
	urdrtest.Settle(t, f.app)
	if got, want := mails.to(), []string{endOf(t, first.Token), endOf(t, second.Token), endOf(t, third.Token)}; !slices.Equal(got, want) {
		t.Errorf("the resumed group reacted to %v, want each event once: %v", got, want)
	}
	if p := reactor(t, f.app, "mailer"); p.Paused || p.Behind != 0 {
		t.Errorf("progress = %+v, want it resumed and caught up", p)
	}
}

func TestAPauseHoldsInEveryProcessAndAfterARestart(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	// A process that runs nothing pauses the group, before any process
	// has run it.
	operator := urdr.NewAction(f.app, "mailer", urdr.WithWorkers(2))
	reacting.OnEvery(operator, f.accounts, "mailer", (&reacted{}).react)
	f.migrate(t)
	if err := ops.Pause(ctx, operator); err != nil {
		t.Fatal(err)
	}
	first := deposits(t, f, 1)

	mails := &reacted{}
	var seen *reacted
	start := func() (*urdr.App, func()) {
		app := urdr.New(f.another())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		reacting.OnEvery(urdr.NewAction(app, "mailer", urdr.WithWorkers(2)), accounts, "mailer", mails.react)
		seen = witness(app, accounts)
		return app, run(t, app)
	}
	app, stop := start()
	seen.settled(t, app, endOf(t, first.Token))
	if got := mails.to(); len(got) != 0 {
		t.Errorf("the group paused before it first ran reacted to %v, want nothing", got)
	}
	if p := reactor(t, app, "mailer"); !p.Paused {
		t.Errorf("progress = %+v, want mailer paused", p)
	}
	stop()

	// The next process finds it paused too.
	app, _ = start()
	second := deposits(t, f, 2)
	seen.settled(t, app, endOf(t, second.Token))
	if got := mails.to(); len(got) != 0 {
		t.Errorf("the paused group reacted to %v, want nothing", got)
	}
	// Resumed from the process that does not run it.
	if err := ops.Resume(ctx, operator); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, app)
	if got, want := mails.to(), []string{endOf(t, first.Token), endOf(t, second.Token)}; !slices.Equal(got, want) {
		t.Errorf("the resumed group reacted to %v, want each event once: %v", got, want)
	}
}

func TestAPauseAllowsTheGrantedBatchToFinish(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	mailer := urdr.NewAction(f.app, "mailer")
	seen := witness(f.app, f.accounts)
	var mails reacted
	entered, release := make(chan struct{}), make(chan struct{})
	reacting.OnEvery(mailer, f.accounts, "mailer", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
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
			return urdr.Skip(errors.New("unlucky"))
		}
		return nil
	}, urdr.WithOptionalProcessing())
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
		t.Fatal("the group did not begin the first reaction")
	}
	if err := ops.Pause(ctx, mailer); err != nil {
		t.Fatal(err)
	}
	close(release)
	// A pause stops new grants. The grant in flight can still finish and ack.
	eventually(t, "the grant is acknowledged", func() bool { return passed(t, f.cell, "mailer", third.Token) })
	fourth := deposits(t, f, 4)
	seen.settled(t, f.app, endOf(t, third.Token), endOf(t, fourth.Token))
	if got := mails.to(); !slices.Equal(got, []string{endOf(t, first.Token), endOf(t, second.Token), endOf(t, third.Token)}) {
		t.Errorf("reactions while paused = %v", got)
	}
	if p := reactor(t, f.app, "mailer"); !p.Paused || p.Behind != 1 {
		t.Errorf("progress = %+v, want one ungranted event", p)
	}
	if err := ops.Resume(ctx, mailer); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	if got, want := mails.to(), []string{endOf(t, first.Token), endOf(t, second.Token), endOf(t, third.Token), endOf(t, fourth.Token)}; !slices.Equal(got, want) {
		t.Errorf("the resumed group reacted to %v, want each event once: %v", got, want)
	}
}

func TestPausingForgetsTheFailureAReactorRetries(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	mailer := urdr.NewAction(f.app, "mailer")
	seen := witness(f.app, f.accounts)
	var mails reacted
	var fixed atomic.Bool
	reacting.OnEvery(mailer, f.accounts, "mailer", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
		if !fixed.Load() && re.Event.GetDeposited().GetAmount() == 13 {
			return errors.New("unlucky")
		}
		return mails.react(ctx, re)
	})
	f.migrate(t)
	urdrtest.Run(t, f.app)

	failing := deposits(t, f, 13)
	last := deposits(t, f, 2)
	failingKey, lastKey := endOf(t, failing.Token), endOf(t, last.Token)
	eventually(t, "the failure is recorded", func() bool { return reactor(t, f.app, "mailer").Failing == failingKey })
	// The process reports the error once it has recorded the failure:
	// waited for, so that finding none below is the pause's doing.
	eventually(t, "the group reports the error it retries", func() bool { return mailer.Err() != nil })
	if err := ops.Pause(ctx, mailer); err != nil {
		t.Fatal(err)
	}
	// It stops retrying once it finds that it is paused: at its next
	// attempt at the latest.
	eventually(t, "the group retries nothing", func() bool { return mailer.Err() == nil })
	if p := reactor(t, f.app, "mailer"); !p.Paused || p.Err != nil || p.Failing != "" {
		t.Errorf("progress = %+v, want it paused with the failure forgotten", p)
	}
	seen.settled(t, f.app, failingKey, lastKey)
	if got := mails.to(); len(got) != 0 {
		t.Errorf("the paused group reacted to %v, want nothing", got)
	}

	fixed.Store(true)
	if err := ops.Resume(ctx, mailer); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	if got, want := mails.to(), []string{failingKey, lastKey}; !slices.Equal(got, want) {
		t.Errorf("the resumed group reacted to %v, want %v", got, want)
	}
}

// A reaction that is in progress when the group is paused and then
// fails is a failure of the paused group: it is neither shown nor
// retried, and the reaction is tried again once the group is resumed.
func TestAReactionThatFailsAfterThePauseIsTriedAgainOnceResumed(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	tr := newTracedOn(t, func(trace.TracerProvider) []poolOption { return partitioned })
	mailer := urdr.NewAction(tr.app, "mailer")
	seen := witness(tr.app, tr.accounts)
	var mails reacted
	var tries atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	reacting.OnEvery(mailer, tr.accounts, "mailer", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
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
		t.Fatal("the group did not begin the reaction")
	}
	if err := ops.Pause(ctx, mailer); err != nil {
		t.Fatal(err)
	}
	close(release)
	second := deposits(t, tr.fixture, 2)
	seen.settled(t, tr.app, endOf(t, first.Token), endOf(t, second.Token))
	if p := reactor(t, tr.app, "mailer"); !p.Paused || p.Err != nil || p.Failing != "" || p.Behind != 2 {
		t.Errorf("progress = %+v, want it paused before both events, with no failure shown", p)
	}
	eventually(t, "Err is nil while paused", func() bool { return mailer.Err() == nil })
	if got := tries.Load(); got != 1 {
		t.Errorf("the reaction was tried %d times, want only the one in progress when the group was paused", got)
	}

	if err := ops.Resume(ctx, mailer); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, tr.app)
	if got, want := mails.to(), []string{endOf(t, first.Token), endOf(t, second.Token)}; !slices.Equal(got, want) {
		t.Errorf("the resumed group reacted to %v, want the reaction that failed tried again, and the next: %v", got, want)
	}
}

// holdMailRetry lets the Cell record the failure but keeps the single mail
// worker from retrying before the test has paused it.
type holdMailRetry struct {
	urdr.Cell
	paused <-chan struct{}
}

func (c holdMailRetry) Ack(ctx context.Context, r *urdrv1.AckRequest) (*urdrv1.AckResponse, error) {
	resp, err := c.Cell.Ack(ctx, r)
	if err == nil && r.GetSubscriber() == "mail" && len(r.GetPark()) > 0 {
		select {
		case <-c.paused:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return resp, err
}

// WithGiveUpAfter counts from the first failure after the resume: the
// time an event failed for before the pause, and the pause, do not count.
func TestAResumedReactorGivesUpCountingFromItsResume(t *testing.T) {
	db, open := testStore(t, partitioned...)
	paused := make(chan struct{})
	f := newFixtureFor(db, func() urdr.Cell { return holdMailRetry{open(), paused} })
	ctx := awaitCtx(t)
	const after = 300 * time.Millisecond
	down := func(_ context.Context, r reacting.Event[*testv1.AccountEvent]) error {
		if r.ID == "stuck" {
			return errors.New("the mail server rejects it")
		}
		return nil
	}
	mail := urdr.NewAction(f.app, "mail", urdr.WithGiveUpAfter(after))
	reacting.OnEvery(mail, f.accounts, "mail", down, urdr.WithOptionalProcessing())
	// A group that fails on the same event and is not paused: once it
	// has given up on it, the time to give up has passed since the event
	// began failing.
	clock := urdr.NewAction(f.app, "clock", urdr.WithGiveUpAfter(after))
	reacting.OnEvery(clock, f.accounts, "clock", down, urdr.WithOptionalProcessing())
	f.migrate(t)
	urdrtest.Run(t, f.app)
	skipped := func(name string) int {
		t.Helper()
		return len(skips(t, f.cell, name))
	}

	stuck, err := f.deposit.Execute(ctx, depositReq("stuck", 1))
	if err != nil {
		t.Fatal(err)
	}
	stuckKey := endOf(t, stuck.Token)
	eventually(t, "the failure is recorded", func() bool { return reactor(t, f.app, "mail").Failing == stuckKey })
	if err := ops.Pause(ctx, mail); err != nil {
		t.Fatal(err)
	}
	close(paused)
	eventually(t, "the group that is not paused gives up on the event", func() bool { return skipped("clock") == 1 })
	if n := skipped("mail"); n != 0 {
		t.Fatalf("the paused group gave up on %d events, want none while it is paused", n)
	}

	resumed := time.Now()
	if err := ops.Resume(ctx, mail); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the resumed group gives up on the event", func() bool { return skipped("mail") == 1 })
	if d := time.Since(resumed); d < after {
		t.Errorf("gave up %v after it was resumed, want it to count %v from the first failure after the resume", d, after)
	}
	urdrtest.Settle(t, f.app)
}

// A group whose partitions change while it is paused stays paused
// under its new names, and when resumed goes on from where it was: no
// event that waited is lost.
func TestAReactorRepartitionedWhilePausedGoesOnWhenResumed(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	f.migrate(t)
	var mails reacted
	var seen *reacted
	start := func(opts ...urdr.GroupOption) (*urdr.App, *urdr.Action, func()) {
		app := urdr.New(f.another())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		mailer := urdr.NewAction(app, "mailer", opts...)
		reacting.OnEvery(mailer, accounts, "mailer", mails.react)
		seen = witness(app, accounts)
		return app, mailer, run(t, app)
	}
	// to stores a deposit to each account and returns the events' keys.
	to := func(ids ...string) []string {
		t.Helper()
		var keys []string
		for _, id := range ids {
			res, err := f.deposit.Execute(ctx, depositReq(id, 1))
			if err != nil {
				t.Fatal(err)
			}
			keys = append(keys, endOf(t, res.Token))
		}
		return keys
	}

	app, mailer, stop := start()
	before := to("a", "b")
	urdrtest.Settle(t, app)
	if err := ops.Pause(ctx, mailer); err != nil {
		t.Fatal(err)
	}
	waiting := to("c", "d", "e", "f")
	seen.settled(t, app, waiting...)
	stop()

	// The next version runs it with three workers.
	app, mailer, _ = start(urdr.WithWorkers(3))
	waiting = append(waiting, to("g", "h")...)
	seen.settled(t, app, waiting[len(waiting)-2:]...)
	gotBefore := mails.to()
	slices.Sort(gotBefore)
	wantBefore := slices.Clone(before)
	slices.Sort(wantBefore)
	if !slices.Equal(gotBefore, wantBefore) {
		t.Errorf("the paused group reacted to %v, want only the events before the pause: %v", gotBefore, wantBefore)
	}
	if p := reactor(t, app, "mailer"); !p.Paused || p.Behind != uint64(len(waiting)) {
		t.Errorf("progress = %+v, want the group paused with %d waiting", p, len(waiting))
	}

	if err := ops.Resume(ctx, mailer); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, app)
	got := mails.to()
	slices.Sort(got)
	want := append(slices.Clone(before), waiting...)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("the resumed group reacted to %v, want each event once: %v", got, want)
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
	if err := ops.Pause(ctx, relay); err != nil {
		t.Fatal(err)
	}
	second := deposits(t, f, 2)
	seen.settled(t, f.app, endOf(t, second.Token))
	if got, want := ids(b.messages()), []string{endOf(t, first.Token)}; !slices.Equal(got, want) {
		t.Errorf("the broker took %v from the paused relay, want only %v", got, want)
	}
	if p := reactor(t, f.app, "broker"); !p.Paused || p.Behind != 1 {
		t.Errorf("progress = %+v, want the relay paused, an event behind", p)
	}

	if err := ops.Resume(ctx, relay); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	want := []string{endOf(t, first.Token), endOf(t, second.Token)}
	if got := ids(b.messages()); !slices.Equal(got, want) {
		t.Errorf("the broker took %v, want each deposit once: %v", got, want)
	}
}

func TestAnOperatorPausesAndResumesAReactor(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	var mails reacted
	reacting.OnEvery(urdr.NewAction(f.app, "mailer"), f.accounts, "mailer", mails.react)
	// The ledger keeps running while the mailer is paused.
	ledger := reacting.NewRelay(f.app, "ledger")
	f.migrate(t)
	urdrtest.Run(t, f.app)
	inApp := operatorClient(t, f.app)

	// Reject unknown names and partition identifiers.
	for _, name := range []string{"nothing", "mailer#0/1"} {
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
	if err := ledger.Await(ctx, deposited.Token); err != nil {
		t.Fatal(err)
	}
	if got := mails.to(); len(got) != 0 {
		t.Errorf("the paused group reacted to %v, want nothing", got)
	}
	status, err := inApp.GetStatus(ctx, &urdrv1.GetStatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if rs := status.GetReactors(); len(rs) != 2 || rs[1].GetName() != "mailer" || !rs[1].GetPaused() || rs[1].GetBehind() != 1 {
		t.Fatalf("groups = %v", rs)
	}
	if ps := status.GetReactors(); len(ps) != 2 || ps[0].GetName() != "ledger" || ps[0].GetPaused() {
		t.Errorf("groups = %v, want the ledger, not paused", ps)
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
	if got := mails.to(); !slices.Equal(got, []string{endOf(t, deposited.Token)}) {
		t.Errorf("the resumed group reacted to %v, want the deposit at %s", got, endOf(t, deposited.Token))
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
		if r := rs[i]; r.GetKind() != want.kind || r.GetActor() != want.actor || r.GetPosition() != "" || r.GetRequestedAt() == nil {
			t.Errorf("request %d = %v, want a %v by %q", i, r, want.kind, want.actor)
		}
	}
}

func TestPausingAndResumingAReactorIsTracedAndAMetric(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	mailer := urdr.NewAction(tr.app, "mailer")
	reacting.OnEvery(mailer, tr.accounts, "mailer", (&reacted{}).react)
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
						t.Fatalf("urdr.paused has %d data points, want the group's", len(g.DataPoints))
					}
					if v, _ := g.DataPoints[0].Attributes.Value("urdr.reactor"); v.AsString() != "mailer" {
						t.Errorf("urdr.paused's attributes = %v, want the group", g.DataPoints[0].Attributes)
					}
					return g.DataPoints[0].Value
				}
			}
		}
		t.Fatal("no urdr.paused among the metrics")
		return 0
	}

	// Collection is enabled once App.Run starts.
	deposits(t, tr.fixture, 1)
	urdrtest.Settle(t, tr.app)
	ctx, operator := tr.tracer.Start(t.Context(), "operator")
	if err := ops.Pause(ctx, mailer); err != nil {
		t.Fatal(err)
	}
	if got := paused(); got != 1 {
		t.Errorf("urdr.paused = %d while the group is paused, want 1", got)
	}
	wantCode(t, ops.Pause(ctx, mailer), connect.CodeFailedPrecondition)
	if err := ops.Resume(ctx, mailer); err != nil {
		t.Fatal(err)
	}
	operator.End()
	if got := paused(); got != 0 {
		t.Errorf("urdr.paused = %d once the group is resumed, want 0", got)
	}
	ok := func(s sdktrace.ReadOnlySpan) bool { return s.Status().Code != codes.Error }
	for _, name := range []string{"urdr.pause mailer", "urdr.resume mailer"} {
		s := tr.spanWhere(t, name, ok)
		if s.Parent().SpanID() != operator.SpanContext().SpanID() {
			t.Errorf("%s is not a child of the span it was asked in", name)
		}
		if attr(s, "urdr.reactor").AsString() != "mailer" {
			t.Errorf("%s's attributes = %v, want the group", name, s.Attributes())
		}
	}
	// The pause that was refused failed.
	tr.spanWhere(t, "urdr.pause mailer", func(s sdktrace.ReadOnlySpan) bool { return s.Status().Code == codes.Error })
}

func TestANewReactorFromNowStartsAfterTheEventsThereAre(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	// Stored before the group first runs.
	deposits(t, f, 1, 2)
	f.readable(t, 2)

	var fresh, whole reacted
	start := func(name string, r *reacted, opts ...urdr.GroupOption) *urdr.App {
		app := urdr.New(f.another())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		reacting.OnEvery(urdr.NewAction(app, name, opts...), accounts, name, r.react)
		urdrtest.Run(t, app)
		urdrtest.Settle(t, app)
		return app
	}
	app := start("fresh", &fresh, urdr.WithStart(urdr.FromNow()))
	if p := reactor(t, app, "fresh"); p.Behind != 0 {
		t.Errorf("progress = %+v, want the new group caught up", p)
	}
	// Without the option a new group starts from the first event.
	start("whole", &whole)
	if got := whole.to(); len(got) != 2 {
		t.Errorf("a new group without the option reacted to %v, want the 2 events there were", got)
	}

	added := deposits(t, f, 3)
	urdrtest.Settle(t, app)
	if got := fresh.to(); !slices.Equal(got, []string{endOf(t, added.Token)}) {
		t.Errorf("the group reacted to %v, want only the event stored after it first ran, at %s", got, endOf(t, added.Token))
	}
}

func TestWithStartDoesNothingForAReactorThatHasRun(t *testing.T) {
	t.Parallel()
	f := newFixtureOn(t, partitioned)
	f.migrate(t)
	var mails reacted
	start := func(opts ...urdr.GroupOption) (*urdr.App, func()) {
		app := urdr.New(f.another())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		reacting.OnEvery(urdr.NewAction(app, "mailer", opts...), accounts, "mailer", mails.react)
		return app, run(t, app)
	}
	// It runs once before any event is stored: its position is recorded.
	app, stop := start()
	urdrtest.Settle(t, app)
	first := deposits(t, f, 1)
	urdrtest.Settle(t, app)
	stop()
	// Stored while no process runs the group.
	second := deposits(t, f, 2)
	third := deposits(t, f, 3)

	// The next version adds the option, and workers.
	app, _ = start(urdr.WithStart(urdr.FromNow()), urdr.WithWorkers(2))
	urdrtest.Settle(t, app)
	if got, want := mails.to(), []string{endOf(t, first.Token), endOf(t, second.Token), endOf(t, third.Token)}; !slices.Equal(got, want) {
		t.Errorf("the group reacted to %v, want what was stored while it did not run too: %v", got, want)
	}
}

// On a database with no events yet, too, the group's place is decided
// by Migrate: there is no event to record it after, and it is no longer
// new, so that an event stored before Run first runs the group is
// reacted to.
func TestMigrateDecidesWhereANewReactorFromNowStarts(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var fresh reacted
	reacting.OnEvery(urdr.NewAction(f.app, "fresh", urdr.WithStart(urdr.FromNow())), f.accounts, "fresh", fresh.react)
	f.migrate(t)
	// Stored, and there to read, before Run starts: a group that Run
	// placed would start after it.
	first := deposits(t, f, 1)
	f.readable(t, 1)
	urdrtest.Run(t, f.app)
	second := deposits(t, f, 2)
	urdrtest.Settle(t, f.app)
	if got, want := fresh.to(), []string{endOf(t, first.Token), endOf(t, second.Token)}; !slices.Equal(got, want) {
		t.Errorf("the group reacted to %v, want the events stored once the application had migrated: %v", got, want)
	}
}

func TestANewReactorFromNowReactsToWhatIsStoredAfterMigrate(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	// Stored before the application with the group migrates.
	deposits(t, f, 1, 2)
	f.readable(t, 2)

	app := urdr.New(f.another())
	var fresh reacted
	reacting.OnEvery(urdr.NewAction(app, "fresh", urdr.WithStart(urdr.FromNow())), urdr.NewStream[Account, *testv1.AccountEvent](app, "account"), "fresh", fresh.react)
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if p := reactor(t, app, "fresh"); p.Behind != 0 {
		t.Errorf("progress = %+v, want the new group caught up when it migrated", p)
	}
	// Stored between Migrate and Run: by another process, or by this one
	// serving before its Run has started the group.
	between := deposits(t, f, 3)
	// Migrating again, as every process does when it starts, moves
	// nothing.
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	after := deposits(t, f, 4)
	urdrtest.Settle(t, app)
	if got, want := fresh.to(), []string{endOf(t, between.Token), endOf(t, after.Token)}; !slices.Equal(got, want) {
		t.Errorf("the group reacted to %v, want the events stored after it migrated: %v", got, want)
	}
}

// Migrate leaves a group that something is recorded for as it is:
// changing worker counts between deployments preserves both cursor
// progress and any recorded failure.
func TestMigrateLeavesAReactorWithOtherWorkersToRun(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	f.migrate(t)
	var mails reacted
	var fixed atomic.Bool
	// version is a process of a deployment that runs the group with n
	// workers.
	version := func(n int) *urdr.App {
		app := urdr.New(f.another())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		reacting.OnEvery(urdr.NewAction(app, "mailer", urdr.WithWorkers(n)), accounts, "mailer", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
			if !fixed.Load() && re.Event.GetDeposited().GetAmount() == 13 {
				return errors.New("unlucky")
			}
			return mails.react(ctx, re)
		})
		return app
	}
	var stored []string
	to := func(amount int64, ids ...string) string {
		t.Helper()
		for _, id := range ids {
			res, err := f.deposit.Execute(ctx, depositReq(id, amount))
			if err != nil {
				t.Fatal(err)
			}
			stored = append(stored, endOf(t, res.Token))
		}
		return stored[len(stored)-1]
	}
	once := func(when string) {
		t.Helper()
		got := mails.to()
		slices.Sort(got)
		want := slices.Clone(stored)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("%s the group has reacted to %v, want each event once: %v", when, got, want)
		}
	}
	failing := func(app *urdr.App, key string) bool {
		t.Helper()
		s, err := ops.ReadStatus(ctx, app)
		if err != nil {
			t.Fatal(err)
		}
		return slices.ContainsFunc(s.Groups, func(p urdr.Progress) bool { return p.Failing == key })
	}

	old := version(2)
	stop := run(t, old)
	to(1, "a", "b", "c")
	urdrtest.Settle(t, old)
	unlucky := to(13, "d")
	eventually(t, "the failure is recorded", func() bool { return failing(old, unlucky) })

	// The next deployment's migration, with one worker.
	next := version(1)
	if err := next.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if !failing(old, unlucky) {
		t.Error("Migrate with other workers forgot the failure of a running group")
	}
	// The old processes go on meanwhile.
	to(1, "e", "f")
	fixed.Store(true)
	urdrtest.Settle(t, old)
	once("before the old process stopped,")
	stop()

	urdrtest.Run(t, next)
	to(1, "g")
	urdrtest.Settle(t, next)
	once("after the next deployment ran,")
	if p := reactor(t, next, "mailer"); p.Behind != 0 {
		t.Errorf("progress = %+v, want it caught up", p)
	}
}
