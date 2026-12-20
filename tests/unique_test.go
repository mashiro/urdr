package urdr_test

import (
	"fmt"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
)

func TestUniqueClaimConflictAndLookup(t *testing.T) { accountApps(t, testUniqueClaimConflictAndLookup) }

func testUniqueClaimConflictAndLookup(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)

	emails := urdr.NewUnique(f.app, "account_email")
	urdr.ClaimUnique(emails, f.accounts, func(e urdr.Envelope[*testv1.AccountEvent], tx *urdr.UniqueTx) {
		if opened := e.Event.GetOpened(); opened != nil {
			tx.Claim(opened.GetEmail())
		}
	})
	f.migrate(t)

	if _, err := f.open.Execute(ctx, openReq("a", "alice@example.com")); err != nil {
		t.Fatal(err)
	}
	id, ok, err := emails.Lookup(ctx, "alice@example.com")
	if err != nil || !ok || id != "a" {
		t.Fatalf("Lookup(alice) = %q, %v, %v; want a, true, nil", id, ok, err)
	}
	ref, ok, err := emails.LookupStream(ctx, "alice@example.com")
	if err != nil || !ok || ref != (store.StreamRef{Type: "account", ID: "a"}) {
		t.Fatalf("LookupStream(alice) = %+v, %v, %v; want account-a, true, nil", ref, ok, err)
	}
	if _, ok, err := emails.Lookup(ctx, "missing@example.com"); err != nil || ok {
		t.Fatalf("Lookup(missing) = %v, %v; want false, nil", ok, err)
	}

	// Duplicate claim by another stream fails with AlreadyExists and appends no event.
	before := countEvents(t, f.db)
	_, err = f.open.Execute(ctx, openReq("b", "alice@example.com"))
	wantCode(t, err, connect.CodeAlreadyExists)
	if after := countEvents(t, f.db); after != before {
		t.Errorf("events = %d after duplicate unique claim, want %d", after, before)
	}
	if owner, ok, err := emails.Lookup(ctx, "alice@example.com"); err != nil || !ok || owner != "a" {
		t.Errorf("Lookup(alice) after conflict = %q, %v, %v; want a", owner, ok, err)
	}

	// A distinct value for stream b succeeds.
	if _, err := f.open.Execute(ctx, openReq("b", "bob@example.com")); err != nil {
		t.Fatal(err)
	}
	if owner, ok, err := emails.Lookup(ctx, "bob@example.com"); err != nil || !ok || owner != "b" {
		t.Errorf("Lookup(bob) = %q, %v, %v; want b", owner, ok, err)
	}
}

func TestUniqueSameStreamReclaimIsIdempotent(t *testing.T) {
	accountApps(t, testUniqueSameStreamReclaimIsIdempotent)
}

func testUniqueSameStreamReclaimIsIdempotent(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)

	handles := urdr.NewUnique(f.app, "account_handle")
	urdr.ClaimUnique(handles, f.accounts, func(e urdr.Envelope[*testv1.AccountEvent], tx *urdr.UniqueTx) {
		switch e.Event.WhichEvent() {
		case testv1.AccountEvent_Withdrawn_case, testv1.AccountEvent_MoneyIn_case:
		case testv1.AccountEvent_Opened_case:
			tx.Claim(e.Event.GetOpened().GetEmail())
		case testv1.AccountEvent_Deposited_case:
			// Re-claim a handle keyed by deposit amount (simulating idempotent re-claim).
			tx.Claim(fmt.Sprintf("tier-%d", e.Event.GetDeposited().GetAmount()))
		}
	})
	f.migrate(t)

	if _, err := f.open.Execute(ctx, openReq("a", "alice@example.com")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("a", 10)); err != nil {
		t.Fatal(err)
	}
	// Re-claiming "tier-10" by the SAME stream "a" succeeds idempotently.
	if _, err := f.deposit.Execute(ctx, depositReq("a", 10)); err != nil {
		t.Fatalf("same-stream re-claim failed: %v", err)
	}
	if owner, ok, err := handles.Lookup(ctx, "tier-10"); err != nil || !ok || owner != "a" {
		t.Errorf("Lookup(tier-10) = %q, %v, %v; want a", owner, ok, err)
	}

	// Claiming "tier-10" by a DIFFERENT stream "b" fails with AlreadyExists.
	_, err := f.deposit.Execute(ctx, depositReq("b", 10))
	wantCode(t, err, connect.CodeAlreadyExists)
}

func TestUniqueReleaseReleaseAllAndStreamDelete(t *testing.T) {
	accountApps(t, testUniqueReleaseReleaseAllAndStreamDelete)
}

func testUniqueReleaseReleaseAllAndStreamDelete(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)

	tags := urdr.NewUnique(f.app, "account_tag")
	urdr.ClaimUnique(tags, f.accounts, func(e urdr.Envelope[*testv1.AccountEvent], tx *urdr.UniqueTx) {
		switch e.Event.WhichEvent() {
		case testv1.AccountEvent_MoneyIn_case:
		case testv1.AccountEvent_Opened_case:
			tx.Claim(e.Event.GetOpened().GetEmail())
		case testv1.AccountEvent_Deposited_case:
			tx.Claim(fmt.Sprintf("tag-%d", e.Event.GetDeposited().GetAmount()))
		case testv1.AccountEvent_Withdrawn_case:
			amt := e.Event.GetWithdrawn().GetAmount()
			if amt == 999 {
				tx.ReleaseAll()
			} else {
				tx.Release(fmt.Sprintf("tag-%d", amt))
			}
		}
	})
	f.migrate(t)

	// Stream a claims its email + tag-10 + tag-20.
	if _, err := f.open.Execute(ctx, openReq("a", "shared@example.com")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("a", 10)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("a", 20)); err != nil {
		t.Fatal(err)
	}
	// Stream b cannot claim tag-10 yet.
	_, err := f.deposit.Execute(ctx, depositReq("b", 10))
	wantCode(t, err, connect.CodeAlreadyExists)

	// Stream a releases tag-10 specifically -> stream b can now claim tag-10, while tag-20 stays on a.
	if _, err := f.withdraw.Execute(ctx, withdrawReq("a", 10)); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := tags.Lookup(ctx, "tag-10"); err != nil || ok {
		t.Fatalf("Lookup(tag-10) after Release = %v, %v; want not found", ok, err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("b", 10)); err != nil {
		t.Fatalf("b claiming released tag-10 failed: %v", err)
	}
	if owner, ok, err := tags.Lookup(ctx, "tag-10"); err != nil || !ok || owner != "b" {
		t.Errorf("Lookup(tag-10) = %q, %v, %v; want b", owner, ok, err)
	}

	// Stream a releases ALL its remaining unique values (shared@example.com and tag-20).
	if _, err := f.deposit.Execute(ctx, depositReq("a", 1000)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.withdraw.Execute(ctx, withdrawReq("a", 999)); err != nil {
		t.Fatal(err)
	}
	for _, val := range []string{"shared@example.com", "tag-20", "tag-1000"} {
		if _, ok, err := tags.Lookup(ctx, val); err != nil || ok {
			t.Errorf("Lookup(%q) after ReleaseAll = %v, %v; want not found", val, ok, err)
		}
	}
	// Stream b can now claim shared@example.com.
	if _, err := f.open.Execute(ctx, openReq("b", "shared@example.com")); err != nil {
		t.Fatalf("b claiming ReleaseAll'd email failed: %v", err)
	}

	// Deleting stream b releases its unique claims so stream c can claim them.
	if err := f.accounts.Delete(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := tags.Lookup(ctx, "shared@example.com"); err != nil || ok {
		t.Errorf("Lookup(shared@example.com) after Delete = %v, %v; want not found", ok, err)
	}
	if _, err := f.open.Execute(ctx, openReq("c", "shared@example.com")); err != nil {
		t.Fatalf("c claiming deleted stream's email failed: %v", err)
	}
}

func TestUniqueInTwoStreamCommand(t *testing.T) { accountApps(t, testUniqueInTwoStreamCommand) }

func testUniqueInTwoStreamCommand(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)

	// Each deposit claims "amt-<N>" so a two-stream TransferRequest claims "amt-<N>"
	// on the recipient stream atomically with the sender's withdrawal.
	claims := urdr.NewUnique(f.app, "transfer_amount")
	urdr.ClaimUnique(claims, f.accounts, func(e urdr.Envelope[*testv1.AccountEvent], tx *urdr.UniqueTx) {
		if dep := e.Event.GetDeposited(); dep != nil {
			tx.Claim(fmt.Sprintf("amt-%d", dep.GetAmount()))
		}
	})
	move := newTransfer(f)
	f.migrate(t)

	// Seed "from" with 100 ("amt-100" claimed by "from") and "other" with 25 ("amt-25" claimed by "other").
	if _, err := f.deposit.Execute(ctx, depositReq("from", 100)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("other", 25)); err != nil {
		t.Fatal(err)
	}

	// Transfer 25 from "from" to "to": recipient "to" tries to claim "amt-25" owned by "other" ->
	// fails with AlreadyExists and rolls back BOTH streams!
	_, err := move.Execute(ctx, transferReq("from", "to", 25))
	wantCode(t, err, connect.CodeAlreadyExists)
	if bal := f.balance(t, "from"); bal != 100 {
		t.Errorf("from balance = %d after failed transfer, want 100", bal)
	}
	if bal := f.balance(t, "to"); bal != 0 {
		t.Errorf("to balance = %d after failed transfer, want 0", bal)
	}

	// Transfer 30 from "from" to "to": "amt-30" is unclaimed -> succeeds atomically!
	if _, err := move.Execute(ctx, transferReq("from", "to", 30)); err != nil {
		t.Fatalf("transfer 30 failed: %v", err)
	}
	if bal := f.balance(t, "from"); bal != 70 {
		t.Errorf("from balance = %d, want 70", bal)
	}
	if bal := f.balance(t, "to"); bal != 30 {
		t.Errorf("to balance = %d, want 30", bal)
	}
	if owner, ok, err := claims.Lookup(ctx, "amt-30"); err != nil || !ok || owner != "to" {
		t.Errorf("Lookup(amt-30) = %q, %v, %v; want to", owner, ok, err)
	}
}
