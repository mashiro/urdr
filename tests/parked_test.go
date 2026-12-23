package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// moodyReactor fails on the accounts it is told to. It does not see urdr's
// database.
type moodyReactor struct {
	mu    sync.Mutex
	bad   map[string]bool
	tries map[string]int
	seen  map[string][]int64
}

func newMoodyReactor(bad ...string) *moodyReactor {
	m := &moodyReactor{bad: map[string]bool{}, tries: map[string]int{}, seen: map[string][]int64{}}
	for _, id := range bad {
		m.bad[id] = true
	}
	return m
}

func (m *moodyReactor) react(_ context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.bad[r.ID] {
		m.tries[r.ID]++
		return errors.New("no address")
	}
	m.seen[r.ID] = append(m.seen[r.ID], r.Event.GetDeposited().GetAmount())
	return nil
}

func (m *moodyReactor) mend(ids ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range ids {
		delete(m.bad, id)
	}
}

func (m *moodyReactor) tried(id string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.tries[id]
}

func (m *moodyReactor) got(id string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return fmt.Sprint(m.seen[id])
}

func depositTo(t *testing.T, f *fixture, id string, amount int64) string {
	t.Helper()
	res, err := f.deposit.Execute(t.Context(), depositReq(id, amount))
	if err != nil {
		t.Fatal(err)
	}
	return res.Token
}

func parkedStreams(t *testing.T, r *urdr.Reactor) []urdr.Parked {
	t.Helper()
	parked, next, err := r.Parked(t.Context(), "", 100)
	if err != nil || next != "" {
		t.Fatal(next, err)
	}
	return parked
}

func TestAReactorGoesOnWithOtherStreamsWhileOneFails(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newSingleShardFixture(t)
	m := newMoodyReactor("bad")
	mail := urdr.NewReactor(f.app, "mail", urdr.WithMaxBackoff(50*time.Millisecond), urdr.WithHandlerVersion(3))
	urdr.React(mail, f.accounts, m.react)
	f.migrate(t)
	stop := run(t, f.app)

	stuck := depositTo(t, f, "bad", 1)
	eventually(t, "the stream is parked", func() bool { return len(parkedStreams(t, mail)) == 1 })
	depositTo(t, f, "bad", 2)
	if err := mail.Await(ctx, depositTo(t, f, "good", 1)); err != nil {
		t.Fatal(err)
	}
	if passed(t, f.cell, "mail", stuck) {
		t.Error("a wait for the failed event passed")
	}
	p := parkedStreams(t, mail)[0]
	if p.Type != "account" || p.ID != "bad" || p.Version != 1 || p.Position != stuck || p.Error == "" || p.Failures == 0 || p.Since.IsZero() || p.RetryAt.IsZero() {
		t.Errorf("parked = %+v", p)
	}
	if mail.Err() == nil {
		t.Error("Err is nil while the stream fails")
	}
	st := reactor(t, f.app, "mail")
	if st.Parked != 1 || st.Behind != 2 || st.Lag <= 0 || st.Failing != stuck || st.Err == nil {
		t.Errorf("progress = %+v", st)
	}
	list, err := adminClient(t, f).ListParkedStreams(ctx, urdrv1.ListParkedStreamsRequest_builder{Name: "mail"}.Build())
	if err != nil || len(list.GetStreams()) != 1 || list.GetStreams()[0].GetStreamId() != "bad" || list.GetStreams()[0].GetPosition() != stuck {
		t.Errorf("admin lists %v, %v", list, err)
	}

	status, err := adminClient(t, f).GetStatus(ctx, &urdrv1.GetStatusRequest{})
	if err != nil || len(status.GetReactors()) != 1 || status.GetReactors()[0].GetParked() != 1 || status.GetReactors()[0].GetHandlerVersion() != 3 {
		t.Errorf("admin status = %v, %v", status, err)
	}

	// Another process takes over where this one stopped.
	stop()
	depositTo(t, f, "bad", 3)
	run(t, f.app)
	m.mend("bad")
	urdrtest.Settle(t, f.app)
	if got := m.got("bad"); got != "[1 2 3]" {
		t.Errorf("reactions to the parked stream = %v, want them in order, once", got)
	}
	if len(parkedStreams(t, mail)) != 0 {
		t.Error("the stream stays parked")
	}
	eventually(t, "Err clears", func() bool { return mail.Err() == nil })
	if st := reactor(t, f.app, "mail"); st.Parked != 0 || st.Behind != 0 || st.Failing != "" {
		t.Errorf("progress = %+v", st)
	}
}

func TestMaxParkedStopsTheShard(t *testing.T) {
	t.Parallel()
	for _, limit := range []int{0, 1} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			t.Parallel()
			f := newSingleShardFixture(t)
			m := newMoodyReactor("a", "b")
			mail := urdr.NewReactor(f.app, "mail", urdr.WithMaxParked(limit), urdr.WithMaxBackoff(20*time.Millisecond), urdr.WithMaxRetries(0))
			urdr.React(mail, f.accounts, m.react)
			f.migrate(t)
			depositTo(t, f, "a", 1)
			depositTo(t, f, "b", 1)
			last := depositTo(t, f, "good", 1)
			run(t, f.app)
			// The stream at which the shard waits is retried without a bound.
			waits := []string{"a", "b"}[limit]
			eventually(t, "the shard retries", func() bool { return m.tried(waits) >= 5 })
			if got := len(parkedStreams(t, mail)); got != limit {
				t.Errorf("%d streams are parked, want %d", got, limit)
			}
			if passed(t, f.cell, "mail", last) || m.got("good") != "[]" {
				t.Error("the shard went on without room to park")
			}
			m.mend("a", "b")
			if limit > 0 { // Its only try is used up.
				if err := mail.Pause(t.Context()); err != nil {
					t.Fatal(err)
				}
				if err := mail.Resume(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			urdrtest.Settle(t, f.app)
			if m.got("a") != "[1]" || m.got("b") != "[1]" || m.got("good") != "[1]" {
				t.Errorf("reactions = %v", m.seen)
			}
		})
	}
}

func TestMaxRetriesLeavesTheStreamToAnOperator(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newSingleShardFixture(t)
	m := newMoodyReactor("bad")
	mail := urdr.NewReactor(f.app, "mail", urdr.WithMaxRetries(2), urdr.WithMaxBackoff(5*time.Millisecond))
	urdr.React(mail, f.accounts, m.react)
	f.migrate(t)
	run(t, f.app)
	stuck := depositTo(t, f, "bad", 1)
	depositTo(t, f, "bad", 2)
	stopped := func() bool {
		p := parkedStreams(t, mail)
		return len(p) == 1 && p[0].RetryAt.IsZero()
	}
	eventually(t, "the retries end", stopped)
	if got := m.tried("bad"); got != 3 {
		t.Errorf("tried %d times, want once and two retries", got)
	}

	// Pause and Resume give every parked stream its retries again.
	if err := mail.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	if err := mail.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, "it is retried after Resume", func() bool { return m.tried("bad") == 6 && stopped() })

	// SkipFailed goes on after the event.
	m.mend("bad")
	if err := mail.SkipFailed(ctx, stuck); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	if got := m.got("bad"); got != "[2]" {
		t.Errorf("reactions = %v, want only the later event", got)
	}
	if err := mail.Retry(ctx, stuck); err != nil {
		t.Fatal(err)
	}
	if got := m.got("bad"); got != "[2 1]" {
		t.Errorf("reactions = %v after Retry", got)
	}
}

func TestMaxBackoffBoundsTheWait(t *testing.T) {
	t.Parallel()
	f := newSingleShardFixture(t)
	m := newMoodyReactor("bad")
	quick := urdr.NewReactor(f.app, "quick", urdr.WithMaxBackoff(2*time.Millisecond))
	slow := urdr.NewReactor(f.app, "slow")
	urdr.React(quick, f.accounts, m.react)
	urdr.React(slow, f.accounts, m.react)
	f.migrate(t)
	stop := run(t, f.app)
	depositTo(t, f, "bad", 1)
	eventually(t, "it fails often", func() bool { return len(parkedStreams(t, quick)) == 1 && parkedStreams(t, quick)[0].Failures >= 20 })
	stop()
	q, s := parkedStreams(t, quick)[0], parkedStreams(t, slow)
	if len(s) != 1 || s[0].Failures >= q.Failures {
		t.Errorf("failures with a short backoff = %d, with the default = %+v", q.Failures, s)
	}
	if v := panics(func() { urdr.WithMaxBackoff(0) }); v == nil {
		t.Error("WithMaxBackoff(0) did not panic")
	}
	if v := panics(func() { urdr.WithMaxParked(-1) }); v == nil {
		t.Error("WithMaxParked(-1) did not panic")
	}
	if v := panics(func() { urdr.WithMaxRetries(-2) }); v == nil {
		t.Error("WithMaxRetries(-2) did not panic")
	}
	f = newSingleShardFixture(t)
	if v := panics(func() {
		urdr.NewReactor(f.app, "both", urdr.WithMaxRetries(3), urdr.WithGiveUpAfter(time.Hour))
	}); v == nil {
		t.Error("retries that end twice did not panic")
	}
}

func TestDeletingAParkedStream(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newSingleShardFixture(t)
	m := newMoodyReactor("bad")
	mail := urdr.NewReactor(f.app, "mail", urdr.WithMaxBackoff(5*time.Millisecond))
	urdr.React(mail, f.accounts, m.react)
	f.migrate(t)
	run(t, f.app)
	depositTo(t, f, "bad", 1)
	eventually(t, "the stream is parked", func() bool { return len(parkedStreams(t, mail)) == 1 })
	if err := mail.Await(ctx, depositTo(t, f, "good", 1)); err != nil {
		t.Fatal(err)
	}
	wantCode(t, f.accounts.Delete(ctx, "bad"), connect.CodeFailedPrecondition)
	if err := f.accounts.Delete(ctx, "bad", urdr.WithIgnoredSubscribers("mail")); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	if len(parkedStreams(t, mail)) != 0 {
		t.Error("the deleted stream stays parked")
	}
}

// An operator's retry handled the second event. It stays marked until the
// parked stream has passed it.
func TestAParkedStreamKeepsWhatWasRetriedByHand(t *testing.T) {
	t.Parallel()
	f := newSingleShardFixture(t)
	m := newMoodyReactor("bad")
	mail := urdr.NewReactor(f.app, "mail", urdr.WithMaxBackoff(5*time.Millisecond))
	urdr.React(mail, f.accounts, m.react)
	f.migrate(t)
	depositTo(t, f, "bad", 1)
	pos := depositTo(t, f, "bad", 2)
	if _, err := f.cell.SkipEvent(t.Context(), urdrv1.SkipEventRequest_builder{Subscriber: "mail", Position: pos}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := cellstate.Retry(t.Context(), f.cell, "mail", 0, pos, func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	run(t, f.app)
	eventually(t, "the event is retried", func() bool { return m.tried("bad") >= 3 })
	m.mend("bad")
	urdrtest.Settle(t, f.app)
	if got := m.got("bad"); got != "[1]" {
		t.Errorf("reactions = %s, want the first event only", got)
	}
}
