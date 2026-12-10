package urdr_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
)

// An inline handler runs before the command's events are appended, and the
// time it is given for an event is the time the event is stored with.
func TestAnInlineHandlerIsGivenTheTimeItsEventIsStoredWith(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	var ran atomic.Int64
	urdr.On(urdr.NewInline(f.app, "seen"), f.accounts, func(ctx context.Context, tx store.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		ran.Add(1)
		return tx.Exec(ctx, `INSERT INTO seen (version, recorded_at) VALUES ($1, $2)`, e.Version, e.RecordedAt)
	})
	f.migrate(t, `CREATE TABLE seen (version bigint PRIMARY KEY, event_key text, recorded_at timestamptz NOT NULL)`)
	for range 3 {
		if _, err := f.deposit.Execute(ctx, depositReq("1", 1)); err != nil {
			t.Fatal(err)
		}
	}
	if ran.Load() != 3 {
		t.Errorf("the handler ran %d times for 3 events, want once for each", ran.Load())
	}
	history, err := f.accounts.History(ctx, "1", 0, 0)
	if err != nil || len(history.Events) != 3 {
		t.Fatalf("history = %+v, %v", history, err)
	}
	for _, e := range history.Events {
		var at time.Time
		if err := f.db.QueryRow(ctx, `SELECT recorded_at FROM seen WHERE version = $1`, e.Version).Scan(&at); err != nil || !at.Equal(e.RecordedAt) {
			t.Errorf("the handler saw version %d recorded at %v, %v; it is stored at %v", e.Version, at, err, e.RecordedAt)
		}
	}
}

// A handler that asks for an event's key is given the key the event is
// stored with: it runs in the append's transaction, and from then on is
// not called before the append.
func TestAnInlineHandlerThatAsksForTheKeyIsGivenTheStoredOne(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	var ran atomic.Int64
	urdr.On(urdr.NewInline(f.app, "seen"), f.accounts, func(ctx context.Context, tx store.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		ran.Add(1)
		return tx.Exec(ctx, `INSERT INTO seen (version, event_key, recorded_at) VALUES ($1, $2, $3)
			ON CONFLICT (version) DO UPDATE SET event_key = EXCLUDED.event_key`, e.Version, e.Key().String(), e.RecordedAt)
	})
	f.migrate(t, `CREATE TABLE seen (version bigint PRIMARY KEY, event_key text, recorded_at timestamptz NOT NULL)`)
	for i, want := range []int64{2, 1, 1} {
		before := ran.Load()
		if _, err := f.deposit.Execute(ctx, depositReq("1", 1)); err != nil {
			t.Fatal(err)
		}
		if got := ran.Load() - before; got != want {
			t.Errorf("deposit %d: the handler ran %d times, want %d", i+1, got, want)
		}
	}
	history, err := f.accounts.History(ctx, "1", 0, 0)
	if err != nil || len(history.Events) != 3 {
		t.Fatalf("history = %+v, %v", history, err)
	}
	for _, e := range history.Events {
		var key string
		var at time.Time
		if err := f.db.QueryRow(ctx, `SELECT event_key, recorded_at FROM seen WHERE version = $1`, e.Version).Scan(&key, &at); err != nil ||
			key != e.Key().String() || e.Key().IsZero() || !at.Equal(e.RecordedAt) {
			t.Errorf("the handler saw version %d at %s recorded at %v, %v; it is stored at %s, %v", e.Version, key, at, err, e.Key(), e.RecordedAt)
		}
	}
}

// A handler that reads and then asks for the key is run again in the
// append's transaction, where what its first run executed is rolled back.
func TestAnInlineHandlerThatReadsAndAsksForTheKeyAppliesOnce(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	urdr.On(urdr.NewInline(f.app, "seen"), f.accounts, func(ctx context.Context, tx store.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		var n int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM seen`).Scan(&n); err != nil {
			return err
		}
		return tx.Exec(ctx, `INSERT INTO seen (n, version, event_key) VALUES ($1, $2, $3)`, n+1, e.Version, e.Key().String())
	})
	f.migrate(t, `CREATE TABLE seen (n bigint PRIMARY KEY, version bigint, event_key text)`)
	for range 3 {
		if _, err := f.deposit.Execute(ctx, depositReq("1", 1)); err != nil {
			t.Fatal(err)
		}
	}
	history, err := f.accounts.History(ctx, "1", 0, 0)
	if err != nil || len(history.Events) != 3 {
		t.Fatalf("history = %+v, %v", history, err)
	}
	for i, e := range history.Events {
		var version uint64
		var key string
		if err := f.db.QueryRow(ctx, `SELECT version, event_key FROM seen WHERE n = $1`, i+1).Scan(&version, &key); err != nil ||
			version != e.Version || key != e.Key().String() {
			t.Errorf("row %d is of version %d at %s, %v; want version %d at %s", i+1, version, key, err, e.Version, e.Key())
		}
	}
	var rows int
	if err := f.db.QueryRow(ctx, `SELECT count(*) FROM seen`).Scan(&rows); err != nil || rows != 3 {
		t.Errorf("%d rows, %v; want one for each of the 3 events", rows, err)
	}
}

// Two processes writing one stream at once: each command that succeeded is
// in the stream and in the inline projection once, and no other is.
func TestTwoProcessesOnOneStreamKeepItsInlineProjectionRight(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	other := newFixtureFor(f.db, f.another)
	const each = 60
	var stored atomic.Int64
	done := make(chan error, 2)
	for _, p := range []*fixture{f, other} {
		go func() {
			for range each {
				_, err := p.deposit.Execute(ctx, depositReq("1", 1))
				switch {
				case err == nil:
					stored.Add(1)
				case connect.CodeOf(err) != connect.CodeAborted:
					done <- err
					return
				}
			}
			done <- nil
		}()
	}
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	history, err := f.accounts.History(ctx, "1", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := int64(len(history.Events)); got != stored.Load() || got == 0 {
		t.Errorf("the stream has %d events for %d commands that succeeded", got, stored.Load())
	}
	if got := f.balance(t, "1"); got != stored.Load() {
		t.Errorf("the projection's balance is %d for %d deposits of 1", got, stored.Load())
	}
	t.Logf("%d of %d commands stored; the others lost five races in a row", stored.Load(), 2*each)
}
