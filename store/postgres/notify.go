package postgres

import (
	"context"
	"database/sql"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/internal/relay"
	"github.com/mashiro/urdr/internal/tracing"
)

// Changes are announced once the transaction making them has committed,
// through the store's Signal. The store's own is pg_notify in a
// transaction of its own, the announcements made while one is being sent
// going together in the next. A transaction that notifies holds a lock of
// the whole server from its commit until it is durable, so notifying in
// each command's transaction would let one command commit at a time,
// however many processes run them; the announcing transaction writes
// nothing but its commit, which PostgreSQL does not wait for the disk
// for.
//
// A process that stops between a commit and its announcement, or fails to
// send it, leaves the change unannounced, and a Signal may lose notices;
// Listen also checks every pollInterval whether any transaction ended, so
// that it is noticed all the same.

// notices are what the store's transactions are to announce.
type notices struct {
	mu sync.Mutex
	// txs are the store's transactions running, with what to announce
	// once each commits.
	txs map[*sql.Tx][]coord.Notice
}

func newNotices() notices {
	return notices{txs: map[*sql.Tx][]coord.Notice{}}
}

// pollInterval is how often Listen checks whether a transaction ended
// unannounced.
const pollInterval = time.Second

// later announces the notices once the transaction commits: one of the
// store's (inTx, inConnTx), or else another, which notifies in it when
// the store's Signal is NOTIFY, and leaves the change to the listeners'
// checks otherwise.
func (s *Store) later(ctx context.Context, tx *sql.Tx, ns ...coord.Notice) error {
	s.notices.mu.Lock()
	pending, ours := s.notices.txs[tx]
	if ours {
		s.notices.txs[tx] = append(pending, ns...)
	}
	s.notices.mu.Unlock()
	if ours || !s.notifies {
		return nil
	}
	for _, n := range ns {
		if _, err := tx.ExecContext(ctx, `SELECT pg_notify($1, $2)`, channel, n.String()); err != nil {
			return err
		}
	}
	return nil
}

// announce tells the processes listening, this one too, of the notices
// soon.
func (s *Store) announce(ctx context.Context, ns ...coord.Notice) {
	s.sender.Send(ctx, ns...)
}

// begin registers the transaction, so that later keeps its notices.
func (s *Store) begin(tx *sql.Tx) {
	s.notices.mu.Lock()
	s.notices.txs[tx] = nil
	s.notices.mu.Unlock()
}

// end forgets the transaction, announcing its notices if it committed.
func (s *Store) end(ctx context.Context, tx *sql.Tx, committed bool) {
	s.notices.mu.Lock()
	ns := s.notices.txs[tx]
	delete(s.notices.txs, tx)
	s.notices.mu.Unlock()
	if committed {
		s.announce(ctx, ns...)
	}
}

func (s *Store) inTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	return s.run(ctx, tx, fn)
}

// inConnTx runs fn in a transaction on the connection.
func (s *Store) inConnTx(ctx context.Context, conn *sql.Conn, fn func(*sql.Tx) error) error {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	return s.run(ctx, tx, fn)
}

// run runs fn in the transaction and commits it, then announces what fn
// said to; it rolls back when fn fails or panics.
func (s *Store) run(ctx context.Context, tx *sql.Tx, fn func(*sql.Tx) error) error {
	s.begin(tx)
	done, committed := false, false
	defer func() {
		if !done {
			_ = tx.Rollback()
		}
		s.end(ctx, tx, committed)
	}()
	if err := fn(tx); err != nil {
		return err
	}
	done = true
	err := tx.Commit()
	committed = err == nil
	return err
}

// Listen implements store.Store: once the store's Signal is listening
// (or has not come to within a second), changes are announced as the
// Signal brings them, and any transaction having ended unannounced on the
// next poll. A Signal that fails is listened to again later, while the
// polls go on; Listen fails when the database does.
func (s *Store) Listen(ctx context.Context, notify func(coord.Notice)) error {
	snapshot := func(ctx context.Context) (string, error) {
		var snap string
		err := s.db.QueryRowContext(ctx, `SELECT pg_current_snapshot()::text`).Scan(&snap)
		return snap, err
	}
	seen, err := snapshot(ctx)
	if err != nil {
		return ended(ctx, err)
	}
	wctx, stop := context.WithCancel(ctx)
	defer stop()
	// What the Signal brought, and what the polls found.
	inbox, found := relay.NewInbox(), relay.NewInbox()
	// The Signal's notices do not wait on the pool, which the poll does.
	// Listening is announced once the Signal is, so that what changes
	// from then on is told of at once; a Signal that is not listening
	// within a while is not waited for, the poll being there meanwhile.
	listened := relay.Follow(wctx, s.sender.Signal, func(n coord.Notice) {
		if n != coord.NoticeCommitted {
			inbox.Add(n)
		}
	})
	failed := make(chan error, 1)
	polled := make(chan struct{})
	go func() {
		defer close(polled)
		tick := time.NewTicker(pollInterval)
		defer tick.Stop()
		for {
			select {
			case <-wctx.Done():
				return
			case <-tick.C:
			}
			snap, err := snapshot(wctx)
			if err != nil {
				failed <- err
				return
			}
			if snap != seen {
				// A transaction ended: anything may have changed.
				seen = snap
				found.Add(coord.NoticeListening)
			}
		}
	}()
	defer func() {
		stop()
		<-listened
		<-polled
	}()
	if err := ctx.Err(); err != nil {
		return err
	}

	// From the snapshot on, a change is found by the poll at the latest.
	notify(coord.NoticeListening)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-failed:
			return ended(ctx, err)
		case <-inbox.Arrived:
			// Only what the Signal brought has a span ("urdr.notified"):
			// the snapshot changes with any transaction on the server,
			// another database's too.
			tracing.Notified(ctx, s.tracer, inbox.Take(), notify)
		case <-found.Arrived:
			for _, n := range found.Take() {
				notify(n)
			}
		}
	}
}

// ended returns ctx's error once ctx has ended, which is what Listen
// returns then whatever the failure that told it was, and err otherwise.
func ended(ctx context.Context, err error) error {
	if cerr := ctx.Err(); cerr != nil {
		return cerr
	}
	return err
}

// notifier is the store's own Signal: NOTIFY and LISTEN on its database,
// on a connection of the pool kept for listening.
type notifier struct {
	pool *pgxpool.Pool
	db   *sql.DB
}

// Publish implements coord.Signal, in a transaction of its own (see the
// top of this file).
func (n notifier) Publish(ctx context.Context, ns ...coord.Notice) error {
	sent := make([]string, len(ns))
	for i, x := range ns {
		sent[i] = x.String()
	}
	_, err := n.db.ExecContext(ctx, `SELECT pg_notify($1, p) FROM unnest($2::text[]) AS p`, channel, sent)
	return err
}

// Listen implements coord.Signal.
func (n notifier) Listen(ctx context.Context, notify func(coord.Notice)) error {
	pooled, err := n.pool.Acquire(ctx)
	if err != nil {
		return ended(ctx, err)
	}
	// A listening connection must not go back to the pool.
	conn := pooled.Hijack()
	defer func() { _ = conn.Close(context.Background()) }()
	if _, err := conn.Exec(ctx, "LISTEN "+channel); err != nil {
		return ended(ctx, err)
	}
	notify(coord.NoticeListening)
	for {
		got, err := conn.WaitForNotification(ctx)
		if err != nil {
			return ended(ctx, err)
		}
		notify(notice(got.Payload))
	}
}

// notice is the notice a notification's payload stands for; one that
// names none, as from a transaction notifying by hand, is NoticeEvents.
func notice(payload string) coord.Notice {
	if n, ok := coord.ParseNotice(payload); ok && n != coord.NoticeListening {
		return n
	}
	return coord.NoticeEvents
}
