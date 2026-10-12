package urdr_test

import (
	"bytes"
	"context"
	"database/sql"
	"sync"
	"testing"

	"connectrpc.com/connect"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

func TestPersonalDataIsStoredEncrypted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	urdr.On(urdr.NewInline(f.app, "emails"), f.accounts, projectEmails)
	f.migrate(t, emailsTable)

	res, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if res.State.Email != "a@example.com" {
		t.Errorf("state email = %q", res.State.Email)
	}
	var data []byte
	if err := f.db.QueryRow(`SELECT data FROM urdr_events`).Scan(&data); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(data, []byte("a@example.com")) {
		t.Error("the stored event holds the email in the clear")
	}
	var id string
	if err := f.db.QueryRow(`SELECT account_id FROM emails WHERE email = 'a@example.com'`).Scan(&id); err != nil {
		t.Fatalf("the projection did not see the email: %v", err)
	}
}

func TestForgettingASubjectMakesItsDataUnreadable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.accounts.SnapshotEvery(1, "account-1")
	f.migrate(t)

	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.refer.Execute(ctx, testv1.ReferRequest_builder{AccountId: "1", ReferrerId: "r9", ReferrerEmail: "r@example.com"}.Build()); err != nil {
		t.Fatal(err)
	}

	// The referrer's data is theirs, keyed by the referrer_id field.
	if err := f.app.Forget(ctx, "r9"); err != nil {
		t.Fatal(err)
	}
	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	if res.State.ReferrerEmail != "" || res.State.Email != "a@example.com" {
		t.Errorf("after forgetting r9: %+v, want only the referrer's email gone", res.State)
	}

	// The account's own data is keyed by its stream; the snapshot holding
	// it goes too.
	if err := f.app.Forget(ctx, "account-1"); err != nil {
		t.Fatal(err)
	}
	res, err = f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	if res.State.Email != "" || res.State.Balance != 2 {
		t.Errorf("after forgetting the account: %+v, want no email and the balance kept", res.State)
	}
}

func TestForgottenDataReadsEmptyEverywhere(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	var mu sync.Mutex
	var emails []string
	urdr.On(urdr.NewInline(f.app, "seen_emails"), f.accounts, func(_ context.Context, _ *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		mu.Lock()
		defer mu.Unlock()
		if e.Event.WhichEvent() == testv1.AccountEvent_Opened_case {
			emails = append(emails, e.Event.GetOpened().GetEmail())
		}
		return nil
	})
	f.migrate(t)
	client := eventClient(t, f)

	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	if err := f.app.Forget(ctx, "account-1"); err != nil {
		t.Fatal(err)
	}
	stream, err := client.Subscribe(ctx, connect.NewRequest(&urdrv1.SubscribeRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	var event testv1.AccountEvent
	if err := receive(t, stream, 1)[0].GetEvent().UnmarshalTo(&event); err != nil {
		t.Fatal(err)
	}
	if event.GetOpened().GetEmail() != "" {
		t.Errorf("subscribed email = %q after forgetting", event.GetOpened().GetEmail())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(emails) != 1 || emails[0] != "a@example.com" {
		t.Errorf("projected emails = %v, want the email as it was when projected", emails)
	}
}

type badKind struct{}

func (b badKind) Apply(*testv1.BadKindEvent) badKind { return b }

type badSubject struct{}

func (b badSubject) Apply(*testv1.BadSubjectEvent) badSubject { return b }

func TestMarkingPersonalDataWhereItCannotBeIsRefused(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	for name, register := range map[string]func(){
		"not a string or bytes field": func() { urdr.NewStream[badKind, *testv1.BadKindEvent](f.app, "bad-kind") },
		"a missing subject field":     func() { urdr.NewStream[badSubject, *testv1.BadSubjectEvent](f.app, "bad-subject") },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: NewStream did not panic", name)
				}
			}()
			register()
		}()
	}
}
