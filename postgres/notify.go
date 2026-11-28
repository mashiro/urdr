package postgres

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/mashiro/urdr/store"
)

// Changes are announced once the transaction making them has committed:
// at once to this process's listeners, and to other processes' with
// pg_notify in a transaction of its own, the announcements made while one
// is being sent going together in the next. A transaction that notifies
// holds a lock of the whole server from its commit until it is durable, so
// notifying in each command's transaction would let one command commit at
// a time, however many processes run them; the announcing transaction
// writes nothing but its commit, which PostgreSQL does not wait for the
// disk for.
//
// A process that stops between a commit and its announcement leaves the
// change unannounced; Listen also checks every pollInterval whether any
// transaction ended, so that the other processes notice it all the same.

// notices are what the store announces, and when.
type notices struct {
	// id tells this store's notifications from other processes'.
	id string

	mu        sync.Mutex
	listeners map[*listener]struct{}
	// txs are the store's transactions running, with what to announce
	// once each commits.
	txs map[*sql.Tx][]store.Notice
	// unsent is what to notify other processes of next; sending, whether
	// a goroutine is notifying them.
	unsent  []store.Notice
	sending bool
}

func newNotices() notices {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return notices{id: hex.EncodeToString(b), listeners: map[*listener]struct{}{}, txs: map[*sql.Tx][]store.Notice{}}
}

// payloads are the notifications' payloads, by notice; one this map does
// not have, as from a transaction notifying by hand, is NoticeEvents.
var payloads = map[store.Notice]string{
	store.NoticeEvents:    payloadEvents,
	store.NoticeAdvanced:  payloadAdvanced,
	store.NoticeScheduled: payloadSchedule,
	store.NoticeResumed:   payloadResumed,
	store.NoticeRequested: payloadRequested,
}

// pollInterval is how often Listen checks whether a transaction ended
// unannounced.
const pollInterval = time.Second

// sendTimeout bounds notifying other processes.
const sendTimeout = 10 * time.Second

// later announces the notices once the transaction commits: one of the
// store's (inTx, inConnTx), or else another, which notifies in it.
func (s *Store) later(ctx context.Context, tx *sql.Tx, ns ...store.Notice) error {
	s.notices.mu.Lock()
	pending, ours := s.notices.txs[tx]
	if ours {
		s.notices.txs[tx] = append(pending, ns...)
	}
	s.notices.mu.Unlock()
	if ours {
		return nil
	}
	// Without the store's id, so that this process's Listen hears it too.
	for _, n := range ns {
		if _, err := tx.ExecContext(ctx, `SELECT pg_notify($1, $2)`, channel, payloads[n]); err != nil {
			return err
		}
	}
	return nil
}

// announce tells this process's listeners of the notices at once, and
// other processes' soon.
func (s *Store) announce(ns ...store.Notice) {
	if len(ns) == 0 {
		return
	}
	n := &s.notices
	n.mu.Lock()
	defer n.mu.Unlock()
	for l := range n.listeners {
		l.add(ns...)
	}
	for _, x := range ns {
		if !slices.Contains(n.unsent, x) {
			n.unsent = append(n.unsent, x)
		}
	}
	if !n.sending {
		n.sending = true
		go s.send()
	}
}

// send notifies other processes of what is unsent until nothing is.
func (s *Store) send() {
	n := &s.notices
	for {
		n.mu.Lock()
		ns := n.unsent
		n.unsent = nil
		if len(ns) == 0 {
			n.sending = false
			n.mu.Unlock()
			return
		}
		n.mu.Unlock()
		sent := make([]string, len(ns))
		for i, x := range ns {
			sent[i] = payloads[x] + " " + n.id
		}
		ctx, cancel := context.WithTimeout(context.Background(), sendTimeout)
		_, err := s.db.ExecContext(ctx, `SELECT pg_notify($1, p) FROM unnest($2::text[]) AS p`, channel, sent)
		cancel()
		// Lost, as when the database is down or the store closed, the
		// notices reach the other processes on their next poll.
		if err != nil {
			slog.Debug("urdr: announcing changes to other processes failed", "err", err)
		}
	}
}

// begin registers the transaction, so that later keeps its notices.
func (s *Store) begin(tx *sql.Tx) {
	s.notices.mu.Lock()
	s.notices.txs[tx] = nil
	s.notices.mu.Unlock()
}

// end forgets the transaction, announcing its notices if it committed.
func (s *Store) end(tx *sql.Tx, committed bool) {
	s.notices.mu.Lock()
	ns := s.notices.txs[tx]
	delete(s.notices.txs, tx)
	s.notices.mu.Unlock()
	if committed {
		s.announce(ns...)
	}
}

func (s *Store) inTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	return s.run(tx, fn)
}

// inConnTx runs fn in a transaction on the connection.
func (s *Store) inConnTx(ctx context.Context, conn *sql.Conn, fn func(*sql.Tx) error) error {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	return s.run(tx, fn)
}

// run runs fn in the transaction and commits it, then announces what fn
// said to; it rolls back when fn fails or panics.
func (s *Store) run(tx *sql.Tx, fn func(*sql.Tx) error) error {
	s.begin(tx)
	done, committed := false, false
	defer func() {
		if !done {
			_ = tx.Rollback()
		}
		s.end(tx, committed)
	}()
	if err := fn(tx); err != nil {
		return err
	}
	done = true
	err := tx.Commit()
	committed = err == nil
	return err
}

// Listen implements store.Store: this process's changes are announced as
// they commit, other processes' as their notifications arrive, and any
// transaction having ended unannounced on the next poll.
func (s *Store) Listen(ctx context.Context, notify func(store.Notice)) error {
	l := &listener{signal: make(chan struct{}, 1)}
	s.notices.mu.Lock()
	s.notices.listeners[l] = struct{}{}
	s.notices.mu.Unlock()
	defer func() {
		s.notices.mu.Lock()
		delete(s.notices.listeners, l)
		s.notices.mu.Unlock()
	}()
	pooled, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	// A listening connection must not go back to the pool.
	conn := pooled.Hijack()
	defer func() { _ = conn.Close(context.Background()) }()
	if _, err := conn.Exec(ctx, "LISTEN "+channel); err != nil {
		return err
	}
	snapshot := func(ctx context.Context) (string, error) {
		var snap string
		err := s.db.QueryRowContext(ctx, `SELECT pg_current_snapshot()::text`).Scan(&snap)
		return snap, err
	}
	seen, err := snapshot(ctx)
	if err != nil {
		return err
	}
	notify(store.NoticeListening)

	wctx, stop := context.WithCancel(ctx)
	arrived := make(chan string)
	// polled is told when a transaction ended since the last poll; the
	// poll waits on the pool, which announcing must not.
	polled := make(chan struct{}, 1)
	failed := make(chan error, 2)
	var waiting sync.WaitGroup
	waiting.Go(func() {
		for {
			n, err := conn.WaitForNotification(wctx)
			if err != nil {
				failed <- err
				return
			}
			select {
			case arrived <- n.Payload:
			case <-wctx.Done():
				failed <- wctx.Err()
				return
			}
		}
	})
	waiting.Go(func() {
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
				seen = snap
				select {
				case polled <- struct{}{}:
				default: // already told
				}
			}
		}
	})
	// The connection is closed once nothing waits on it.
	defer waiting.Wait()
	defer stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-failed:
			return err
		case <-l.signal:
			for _, n := range l.take() {
				notify(n)
			}
		case p := <-arrived:
			kind, from, _ := strings.Cut(p, " ")
			if from == s.notices.id {
				continue // announced here already
			}
			notify(notice(kind))
		case <-polled:
			// A transaction ended: anything may have changed.
			notify(store.NoticeListening)
		}
	}
}

// notice is the notice a notification's payload kind stands for.
func notice(kind string) store.Notice {
	for n, p := range payloads {
		if p == kind {
			return n
		}
	}
	return store.NoticeEvents
}

// listener is a Listen call's pending notices: repeats of a notice not yet
// taken are one notice.
type listener struct {
	signal  chan struct{}
	mu      sync.Mutex
	pending []store.Notice
}

func (l *listener) add(ns ...store.Notice) {
	l.mu.Lock()
	for _, n := range ns {
		if !slices.Contains(l.pending, n) {
			l.pending = append(l.pending, n)
		}
	}
	l.mu.Unlock()
	select {
	case l.signal <- struct{}{}:
	default: // already signalled
	}
}

func (l *listener) take() []store.Notice {
	l.mu.Lock()
	defer l.mu.Unlock()
	pending := l.pending
	l.pending = nil
	return pending
}
