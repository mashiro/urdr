package postgres

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/coord/coordtest"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// The adapter's own Signal, NOTIFY and LISTEN on its database, does what
// package coord asks of one: two Stores on a database are two processes.
func TestOwnSignal(t *testing.T) {
	t.Parallel()
	coordtest.TestSignal(t, func(t *testing.T) (a, b coord.Signal) {
		pool := postgrestest.Pool(t)
		return notifier{pool: pool, db: New(pool).db, token: "a"}, notifier{pool: pool, db: New(pool).db, token: "b"}
	})
}

// silent is a Signal that listens and never tells anything.
type silent struct{}

func (silent) Publish(context.Context, ...coord.Notice) error { return nil }

func (silent) Listen(ctx context.Context, notify func(coord.Notice)) error {
	notify(coord.NoticeListening)
	<-ctx.Done()
	return ctx.Err()
}

// A store tells its own Listen calls of what its transactions changed as
// they commit, without waiting for the Signal or for its poll.
func TestAStoreHearsItsOwnChangesAtOnce(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s := New(postgrestest.Pool(t), WithSignal(silent{}))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	notices := make(chan coord.Notice, 16)
	go func() { _ = s.Listen(ctx, func(n coord.Notice) { notices <- n }) }()
	if n := <-notices; n != coord.NoticeListening {
		t.Fatalf("first notice %v, want %v", n, coord.NoticeListening)
	}
	ref := store.StreamRef{Type: "account", ID: "1"}
	if _, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Events: []store.NewEvent{{Case: "deposited", Data: []byte{}}}}}},
		store.Inline{Tx: func(context.Context, *sql.Tx, []store.Record) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	// Well before the poll, a second after Listen began.
	select {
	case n := <-notices:
		if n != coord.NoticeEvents {
			t.Fatalf("notice %v, want %v", n, coord.NoticeEvents)
		}
	case <-time.After(pollInterval / 2):
		t.Fatal("the store's own append was not told of at once")
	}
}

// A store's notifications name it, and the LISTEN of its own Listen
// calls does not pass them on, since they were told already; another
// store's are.
func TestNotifierPassesOnOtherStoresNotificationsOnly(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool := postgrestest.Pool(t)
	own := notifier{pool: pool, db: New(pool).db, token: "own", skipOwn: true}
	other := notifier{pool: pool, db: New(pool).db, token: "other"}
	notices := make(chan coord.Notice, 16)
	go func() { _ = own.Listen(ctx, func(n coord.Notice) { notices <- n }) }()
	if n := <-notices; n != coord.NoticeListening {
		t.Fatalf("first notice %v, want %v", n, coord.NoticeListening)
	}
	if err := own.Publish(ctx, coord.NoticeEvents); err != nil {
		t.Fatal(err)
	}
	if err := other.Publish(ctx, coord.NoticeAdvanced); err != nil {
		t.Fatal(err)
	}
	// NOTIFY delivers one session's notifications in the order they
	// committed: the store's own came first, and was not passed on.
	select {
	case n := <-notices:
		if n != coord.NoticeAdvanced {
			t.Fatalf("notice %v, want only the other store's %v", n, coord.NoticeAdvanced)
		}
	case <-ctx.Done():
		t.Fatal("no notice from the other store")
	}
}

func TestNoticeReadsThePayload(t *testing.T) {
	t.Parallel()
	for payload, want := range map[string]struct {
		n    coord.Notice
		from string
	}{
		"events/abc":   {coord.NoticeEvents, "abc"},
		"advanced/":    {coord.NoticeAdvanced, ""},
		"advanced":     {coord.NoticeAdvanced, ""},
		"":             {coord.NoticeEvents, ""},
		"by hand":      {coord.NoticeEvents, ""},
		"listening/xy": {coord.NoticeEvents, "xy"},
	} {
		if n, from := notice(payload); n != want.n || from != want.from {
			t.Errorf("notice(%q) = %v, %q; want %v, %q", payload, n, from, want.n, want.from)
		}
	}
}
