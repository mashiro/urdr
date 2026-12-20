package urdr_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// seen collects the metadata of the events an transaction callback applies.
type seen struct {
	mu   sync.Mutex
	meta map[uint64]urdr.Metadata
}

func (s *seen) project(_ context.Context, e urdr.Delivery[*testv1.AccountEvent]) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.meta[e.Version] = e.Metadata
	return nil
}

func (s *seen) at(version uint64) (urdr.Metadata, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.meta[version]
	return m, ok
}

func TestEventsRecordWhereTheyCameFrom(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	s := &seen{meta: map[uint64]urdr.Metadata{}}
	urdr.Observe(urdr.NewReactor(f.app, "metadata"), f.accounts, s.project)
	bonus := urdr.NewReactor(f.app, "bonus")
	urdr.React(bonus, f.accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		switch r.Event.WhichEvent() {
		case testv1.AccountEvent_Opened_case:
			if _, _, err := f.deposit.Send(ctx, r, depositReq(r.ID, 100)); err != nil {
				return err
			}
			return f.withdraw.Schedule(ctx, r, "now/"+r.ID, time.Now(), withdrawReq(r.ID, 1))
		case testv1.AccountEvent_Deposited_case, testv1.AccountEvent_Withdrawn_case,
			testv1.AccountEvent_MoneyIn_case:
		}
		return nil
	})
	f.migrate(t)
	run(t, f.app)
	client := eventClient(t, f)

	ctx := urdr.WithCorrelationID(urdr.WithActor(awaitCtx(t), "user:7"), "request-1")
	opened, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the scheduled withdrawal is made", func() bool { _, ok := s.at(3); return ok })

	open, _ := s.at(1)
	if open.Command != "urdrtest.v1.OpenRequest" || open.RunID == "" || open.CausedBy != "" ||
		open.CorrelationID != "request-1" || open.Actor != "user:7" {
		t.Errorf("the opening's metadata = %+v", open)
	}
	for v, command := range map[uint64]string{2: "urdrtest.v1.DepositRequest", 3: "urdrtest.v1.WithdrawRequest"} {
		m, _ := s.at(v)
		if m.Command != command || m.CausedBy != opened.Token || m.CorrelationID != "request-1" || m.Actor != "user:7" {
			t.Errorf("version %d's metadata = %+v; want %s caused by %s in request-1 by user:7", v, m, command, opened.Token)
		}
		if m.RunID == open.RunID || m.RunID == "" {
			t.Errorf("version %d's run id = %q, want a run of its own", v, m.RunID)
		}
	}

	// Subscribers get it too.
	stream, err := client.Subscribe(ctx, &urdrv1.SubscribeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	got := receive(t, stream, 1)[0].GetMetadata()
	if got.GetCommand() != open.Command || got.GetRunId() != open.RunID || got.GetCorrelationId() != "request-1" || got.GetActor() != "user:7" {
		t.Errorf("the subscriber's metadata = %v", got)
	}
}

func TestHistoryScopesAnOlderLocalCause(t *testing.T) {
	accountApps(t, testHistoryScopesAnOlderLocalCause)
}

func testHistoryScopesAnOlderLocalCause(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	first, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	second, err := f.deposit.Execute(ctx, depositReq("1", 2))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Exec(ctx, `UPDATE urdr_events SET caused_by = $1 WHERE version = 2`, localToken(first.Token)); err != nil {
		t.Fatal(err)
	}
	page, err := f.accounts.History(ctx, "1", 1, 1)
	if err != nil || len(page.Events) != 1 || page.Events[0].Position != second.Token || page.Events[0].Metadata.CausedBy != first.Token {
		t.Fatalf("history = %+v, %v", page, err)
	}
}

func TestARequestsRunIsItsCorrelationByDefault(t *testing.T) {
	accountApps(t, testARequestsRunIsItsCorrelationByDefault)
}

func testARequestsRunIsItsCorrelationByDefault(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	s := &seen{meta: map[uint64]urdr.Metadata{}}
	urdr.Observe(urdr.NewReactor(f.app, "metadata"), f.accounts, s.project)
	f.migrate(t)

	if _, err := f.deposit.Execute(context.Background(), depositReq("1", 1)); err != nil {
		t.Fatal(err)
	}
	run(t, f.app)
	eventually(t, "metadata delivered", func() bool { _, ok := s.at(1); return ok })
	m, _ := s.at(1)
	if m.CorrelationID == "" || m.CorrelationID != m.RunID || m.Actor != "" {
		t.Errorf("metadata = %+v; want the run id as the correlation id and no actor", m)
	}
}
