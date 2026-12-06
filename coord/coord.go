// Package coord is the contract of what coordinates urdr's processes
// beside the database that holds the events: a Signal, which tells them
// of each other's changes, and Leases, which give a piece of work to one
// of them at a time. An adapter that takes them (store/postgres,
// store/sql, store/mysql) has its own on its database, and takes
// another service's in their place; github.com/mashiro/urdr/coord/redis
// is both on Redis.
//
// A Signal or Leases may lose, repeat or delay a notice, fail altogether,
// or grant one lease to two processes. That costs latency or work done
// twice, never correctness: what is stored is decided only by the
// transactions of the database that holds the events (package store),
// which an adapter polls when its Signal says nothing and which records
// work compare-and-set, once, whoever holds the lease.
package coord

import (
	"context"
	"strconv"
)

// Signal carries notices from the process that made a change to the
// processes listening, for an adapter that takes one in place of its own
// (postgres.WithSignal, mysql.WithSignal, store/sql's WithSignal). It only
// makes them learn of the change sooner: it may lose a notice, repeat one
// or bring it late, and may fail altogether, and the adapter then finds
// the change the next time it looks at the database. Nothing a Signal
// does, or fails to do, changes what is stored.
//
// The adapter publishes what a transaction changed once the transaction
// has committed, never from inside it, and off the goroutine that
// committed: Publish may take a while, and is given up after a second.
// The notices published while one Publish runs go together in the next,
// each kind once.
type Signal interface {
	// Publish sends the notices to the Listen calls of every process
	// using the Signal, this process's included.
	Publish(ctx context.Context, notices ...Notice) error

	// Listen calls notify with NoticeListening once the notices published
	// from then on reach it, then with each of them, until ctx ends or it
	// fails. Once ctx ends it returns ctx's error. It may call notify
	// from any one goroutine at a time, and calls it no more once it has
	// returned. The adapter calls Listen again a while after it failed. A
	// Listen that can listen again by itself may go on instead of failing,
	// with NoticeListening each time it listens again: notices may have
	// been lost meanwhile.
	Listen(ctx context.Context, notify func(Notice)) error
}

// Leases gives the work a name stands for (a reactor's partition, the
// sequencing of the events) to one process at a time as well as it can,
// for an adapter that takes one in place of the locks of its database
// sessions (postgres.WithLeases, mysql.WithLeases, store/sql's
// WithLeases).
// A lease only saves work: two processes may each believe a lease is
// theirs, as when one stalls for longer than its lease lasts, and an
// adapter that takes Leases stays correct then, because what the work
// records is recorded compare-and-set in the database's transactions; the
// work is done twice and recorded once. When TryAcquire fails, or does
// not answer within a second, the adapter uses its database's locks until
// the Leases answer again.
type Leases interface {
	// TryAcquire takes the named lease only if no one holds it, and
	// reports whether it did. ctx is the call's: the lease outlasts it.
	// An adapter that waits for a lease calls it again and again, a few
	// milliseconds apart at first and then every 100, so a lease that is
	// released or runs out need tell no one.
	TryAcquire(ctx context.Context, name string) (Lease, bool, error)
}

// Lease is a lease held.
type Lease interface {
	// Lost returns a channel that is closed once the lease may no longer
	// be the holder's: it could not be kept, or was released. A lease
	// that runs out by itself is lost before it does, so that its holder
	// stops before another process takes it: a reactor then starts on no
	// more events under it.
	Lost() <-chan struct{}

	// Release gives the lease up, if it is still the holder's; it never
	// takes away a lease another process has acquired since. A lease that
	// is not released runs out by itself.
	Release(ctx context.Context) error
}

// Notice is what a Signal carries, and what an adapter's Listen
// (store.Notices) announces. Its values are what a Signal carries between
// processes of different versions, so they do not change.
type Notice int

const (
	// NoticeListening: Listen is listening; anything may have changed.
	NoticeListening Notice = iota
	// NoticeEvents: events were appended.
	NoticeEvents
	// NoticeAdvanced: a projection or reactor advanced.
	NoticeAdvanced
	// NoticeScheduled: a command was scheduled.
	NoticeScheduled
	// NoticeResumed: a stopped projection's failure was forgotten (Resume,
	// SkipFailed, Reset, or passing the event), or a projection or reactor
	// partition that was retrying an event was made to skip it
	// (SkipFailed, SkipReaction), or a reactor was paused or resumed
	// (Pause, Unpause).
	NoticeResumed
	// NoticeRequested: work was requested (Request).
	NoticeRequested
	// NoticeCommitted: a transaction that appended events committed. It
	// is for adapters that put events in order after they commit
	// (store/sql's sequencer), which announce NoticeEvents once they have;
	// an adapter's Listen does not pass it on.
	NoticeCommitted
)

// String names the notice, as a Signal may send it.
func (n Notice) String() string {
	switch n {
	case NoticeListening:
		return "listening"
	case NoticeEvents:
		return "events"
	case NoticeAdvanced:
		return "advanced"
	case NoticeScheduled:
		return "scheduled"
	case NoticeResumed:
		return "resumed"
	case NoticeRequested:
		return "requested"
	case NoticeCommitted:
		return "committed"
	}
	return "notice(" + strconv.Itoa(int(n)) + ")"
}

// ParseNotice returns the notice String names, and whether it names one.
func ParseNotice(name string) (Notice, bool) {
	for n := NoticeListening; n <= NoticeCommitted; n++ {
		if n.String() == name {
			return n, true
		}
	}
	return 0, false
}
