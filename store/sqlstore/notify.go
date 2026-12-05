package sqlstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"slices"
	"sync"
	"time"

	"github.com/mashiro/urdr/internal/relay"
	"github.com/mashiro/urdr/store"
)

// Changes this process makes are announced to its Listen calls once their
// transaction has committed; events, once they are sequenced. Changes
// other processes make are found by polling. With a Signal (WithSignal)
// the changes are published to it instead, for every process's Listen
// calls, this one's included, and the polls find what it lost.

// pollInterval is how often Listen looks for changes other processes
// made.
const pollInterval = 100 * time.Millisecond

// schemaDigest identifies the dialect's schema.
func schemaDigest(d Dialect) string {
	h := sha256.New()
	for _, stmt := range d.Schema() {
		h.Write([]byte(stmt))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// changes are what a poll compares: each value changes when the
// processes should be told the notices beside it.
var changes = []struct {
	value   string
	notices []store.Notice
}{
	{`SELECT seq FROM urdr_log WHERE id = 1`, []store.Notice{store.NoticeEvents}},
	// A projection that was reset reads from the first event again.
	{`SELECT coalesce(sum(seq), 0) FROM urdr_projections`, []store.Notice{store.NoticeAdvanced, store.NoticeEvents}},
	{`SELECT count(*) FROM urdr_projections`, []store.Notice{store.NoticeAdvanced, store.NoticeEvents}},
	{`SELECT coalesce(max(id), 0) FROM urdr_requests`, []store.Notice{store.NoticeRequested}},
	// The scheduler waits for the earliest command, so a later one
	// changes nothing for it.
	{`SELECT coalesce(min(coalesce(retry_at, due_at)), 0) FROM urdr_schedule`, []store.Notice{store.NoticeScheduled}},
	// Counted, because a failure recorded and forgotten between two polls
	// leaves nothing else to see; a projection that was reset is counted
	// too.
	{`SELECT n FROM urdr_resumes WHERE id = 1`, []store.Notice{store.NoticeResumed, store.NoticeAdvanced, store.NoticeEvents}},
}

// pollSQL reads the values of changes in one statement.
var pollSQL = func() string {
	q := "SELECT "
	for i, c := range changes {
		if i > 0 {
			q += ", "
		}
		q += "(" + c.value + ")"
	}
	return q
}()

// poll reads the values of changes.
func (s *Store) poll(ctx context.Context) ([]sql.NullString, error) {
	values := make([]sql.NullString, len(changes))
	dest := make([]any, len(values))
	for i := range values {
		dest[i] = &values[i]
	}
	err := s.row(ctx, s.db, pollSQL).Scan(dest...)
	return values, err
}

// Listen implements store.Store: this process's changes are announced as
// they commit, and other processes' as the store's Signal brings them,
// or on the next poll. While it runs, the process sequences events when
// it holds the sequencer's lease.
func (s *Store) Listen(ctx context.Context, notify func(store.Notice)) error {
	seen, err := s.poll(ctx)
	if err != nil {
		return err
	}
	l := relay.NewInbox()
	s.mu.Lock()
	s.listeners[l] = struct{}{}
	s.mu.Unlock()
	s.listening.Add(1)
	sctx, stop := context.WithCancel(ctx)
	var sequencer sync.WaitGroup
	sequencer.Go(func() { s.runSequencer(sctx) })
	var listened <-chan struct{}
	if s.sender != nil {
		// Listening is announced once the Signal is, so that what
		// changes from then on is told of at once; a Signal that is not
		// listening within a while is not waited for, the polls being
		// there meanwhile.
		listened = relay.Follow(sctx, s.sender.Signal, func(n store.Notice) {
			if n == store.NoticeCommitted {
				// Another process's events wait to be sequenced.
				s.wakeSequencer()
				return
			}
			l.Add(n)
		})
	}
	defer func() {
		stop()
		sequencer.Wait()
		if listened != nil {
			<-listened
		}
		s.listening.Add(-1)
		// The connection kept for sequencing while it listened.
		s.releaseSequencing()
		s.mu.Lock()
		delete(s.listeners, l)
		s.mu.Unlock()
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	notify(store.NoticeListening)
	tick := time.NewTicker(pollInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-l.Arrived:
			for _, n := range l.Take() {
				notify(n)
			}
		case <-tick.C:
			now, err := s.poll(ctx)
			if err != nil {
				return err
			}
			var ns []store.Notice
			for i, c := range changes {
				if now[i] == seen[i] {
					continue
				}
				for _, n := range c.notices {
					if !slices.Contains(ns, n) {
						ns = append(ns, n)
					}
				}
			}
			seen = now
			for _, n := range ns {
				notify(n)
			}
		}
	}
}

// announce tells the listeners what changed: every process's through the
// store's Signal, or this process's without one.
func (s *Store) announce(ns ...store.Notice) {
	if s.sender != nil {
		s.sender.Send(ns...)
		return
	}
	s.broadcast(ns...)
}

// broadcast tells this process's listeners what changed.
func (s *Store) broadcast(ns ...store.Notice) {
	if len(ns) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for l := range s.listeners {
		for _, n := range ns {
			l.Add(n)
		}
	}
}
