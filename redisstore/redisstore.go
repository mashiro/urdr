// Package redisstore gives urdr's adapters a store.Signal and store.Leases
// on Redis, on github.com/redis/go-redis/v9: notices over Redis pub/sub,
// so that a process learns of another's changes at once, and leases as
// keys that expire, so that what one process at a time should do keeps no
// database connection.
//
//	c := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
//	s := mysql.New(db,
//		sqlstore.WithSignal(redisstore.Signal(c)),
//		sqlstore.WithLeases(redisstore.Leases(c)))
//
// Redis holds nothing an application's data depends on. A notice it
// loses is found by the adapter's next look at the database; a lease two
// processes both hold makes them do the same work, which the database
// records once; and while Redis is down the adapter polls, and takes its
// database's locks. Redis needs no persistence for this, and anything
// that speaks its protocol with SET NX PX, EVAL and pub/sub will do.
//
// Applications that share a Redis each take a prefix of their own
// (WithPrefix); with the same one they would wake each other for nothing
// and wait for each other's leases.
package redisstore

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/mashiro/urdr/store"
)

// SignalOption configures Signal, and LeasesOption Leases; an Option
// configures either.
type (
	SignalOption interface{ signal(*signal) }
	LeasesOption interface{ leases(*leases) }
	Option       interface {
		SignalOption
		LeasesOption
	}
)

type prefix string

func (p prefix) signal(s *signal) { s.channel = string(p) + ":notices" }
func (p prefix) leases(l *leases) { l.prefix = string(p) + ":lease:" }

// WithPrefix sets what the channel and the keys begin with ("urdr" by
// default): one for each application sharing the Redis.
func WithPrefix(p string) Option { return prefix(p) }

type ttl time.Duration

func (d ttl) leases(l *leases) { l.ttl = time.Duration(d) }

// WithTTL sets how long a lease lasts once its holder no longer extends
// it, as when its process stopped without releasing it (15 seconds by
// default, at least 100 milliseconds). The holder extends it every third
// of that.
func WithTTL(d time.Duration) LeasesOption { return ttl(max(d, 100*time.Millisecond)) }

// token returns a random token.
func token() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// signal is a store.Signal over Redis pub/sub.
type signal struct {
	c       redis.UniversalClient
	channel string
	// id tells this value's own messages, which its listeners get
	// without Redis, from the others'.
	id string

	mu        sync.Mutex
	listeners map[*listener]struct{}
}

// listener is a Listen call: its notify is called by one goroutine at a
// time.
type listener struct {
	mu     sync.Mutex
	notify func(store.Notice)
}

func (l *listener) tell(ns []store.Notice) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, n := range ns {
		l.notify(n)
	}
}

// Signal returns a store.Signal that publishes notices on a Redis pub/sub
// channel. The Listen calls on the value itself get what it publishes
// directly, whether or not Redis is reachable, so a process uses one
// value for its store.
//
// Pub/sub delivers a message to the subscribers connected at the time and
// keeps none: a notice published while a process's connection is down is
// lost to it, which the adapter's polls make up for. When the connection
// fails, Listen returns, and announces that anything may have changed
// once the adapter has it listening again.
func Signal(c redis.UniversalClient, opts ...SignalOption) store.Signal {
	s := &signal{c: c, id: token(), listeners: map[*listener]struct{}{}}
	prefix("urdr").signal(s)
	for _, opt := range opts {
		opt.signal(s)
	}
	return s
}

// Publish implements store.Signal. The message is the value's id, a
// space, and the notices' names separated by commas.
func (s *signal) Publish(ctx context.Context, ns ...store.Notice) error {
	if len(ns) == 0 {
		return nil
	}
	s.mu.Lock()
	local := make([]*listener, 0, len(s.listeners))
	for l := range s.listeners {
		local = append(local, l)
	}
	s.mu.Unlock()
	for _, l := range local {
		l.tell(ns)
	}
	names := make([]string, len(ns))
	for i, n := range ns {
		names[i] = n.String()
	}
	return s.c.Publish(ctx, s.channel, s.id+" "+strings.Join(names, ",")).Err()
}

// pingEvery is how long Listen waits for a message before it pings the
// server, and then for the answer before it takes the connection for
// lost: a connection that went away without being closed delivers
// nothing and reports nothing.
const pingEvery = 5 * time.Second

// Listen implements store.Signal.
func (s *signal) Listen(ctx context.Context, notify func(store.Notice)) error {
	sub := s.c.Subscribe(ctx, s.channel)
	defer func() { _ = sub.Close() }()
	// A read that waits for a message does not end with ctx; closing the
	// subscription ends it.
	defer context.AfterFunc(ctx, func() { _ = sub.Close() })()
	// The subscription's confirmation: messages published from now on
	// arrive.
	if _, err := sub.Receive(ctx); err != nil {
		return err
	}
	l := &listener{notify: notify}
	s.mu.Lock()
	s.listeners[l] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.listeners, l)
		s.mu.Unlock()
	}()
	l.tell([]store.Notice{store.NoticeListening})
	pinged := false
	for {
		msg, err := sub.ReceiveTimeout(ctx, pingEvery)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			var timeout net.Error
			if !errors.As(err, &timeout) || !timeout.Timeout() || pinged {
				return err
			}
			if err := sub.Ping(ctx); err != nil {
				return err
			}
			pinged = true
			continue
		}
		pinged = false
		m, ok := msg.(*redis.Message)
		if !ok {
			continue // a pong, or a subscription's confirmation
		}
		id, names, _ := strings.Cut(m.Payload, " ")
		if id == s.id {
			continue // its own, which the listeners have
		}
		var ns []store.Notice
		for name := range strings.SplitSeq(names, ",") {
			// A name this version does not know is another version's.
			if n, ok := store.ParseNotice(name); ok && n != store.NoticeListening {
				ns = append(ns, n)
			}
		}
		l.tell(ns)
	}
}

// leases is a store.Leases of Redis keys that expire.
type leases struct {
	c      redis.UniversalClient
	prefix string
	ttl    time.Duration
}

// Leases returns a store.Leases whose leases are Redis keys: a lease is
// taken by setting its key, to a token of the holder's own, only if it is
// not set (SET NX PX), is extended by its holder while it is held, and is
// released by deleting the key only if it still holds the holder's token,
// so that a holder whose lease ran out never releases the next one's.
//
// A lease is one process's only as far as Redis and the clocks allow: a
// holder that stalls for longer than the lease lasts, or a Redis that
// fails over to a replica that had not got the key, leaves two processes
// holding it. urdr's adapters count on no more (store.Leases).
func Leases(c redis.UniversalClient, opts ...LeasesOption) store.Leases {
	l := &leases{c: c, ttl: 15 * time.Second}
	prefix("urdr").leases(l)
	for _, opt := range opts {
		opt.leases(l)
	}
	return l
}

// extend extends the key only while it holds the token, and release
// deletes it only then.
var (
	extend  = redis.NewScript(`if redis.call("get", KEYS[1]) == ARGV[1] then return redis.call("pexpire", KEYS[1], ARGV[2]) else return 0 end`)
	release = redis.NewScript(`if redis.call("get", KEYS[1]) == ARGV[1] then return redis.call("del", KEYS[1]) else return 0 end`)
)

// TryAcquire implements store.Leases.
func (l *leases) TryAcquire(ctx context.Context, name string) (store.Lease, bool, error) {
	h := &lease{l: l, key: l.prefix + name, token: token(), lost: make(chan struct{}), stop: make(chan struct{})}
	taken := time.Now()
	err := l.c.SetArgs(ctx, h.key, h.token, redis.SetArgs{Mode: "NX", TTL: l.ttl}).Err()
	if errors.Is(err, redis.Nil) {
		return nil, false, nil // held
	}
	if err != nil {
		return nil, false, err
	}
	go h.keep(taken)
	return h, true, nil
}

// The waits between the tries of Acquire: short at first, for a lease
// held for one batch of reactions, then longer.
const (
	acquireWait    = 2 * time.Millisecond
	acquireWaitMax = 100 * time.Millisecond
)

// Acquire implements store.Leases: it tries again and again, since a
// lease that runs out tells no one.
func (l *leases) Acquire(ctx context.Context, name string) (store.Lease, error) {
	wait := acquireWait
	for {
		h, ok, err := l.TryAcquire(ctx, name)
		if err != nil {
			return nil, err
		}
		if ok {
			return h, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(wait):
		}
		wait = min(wait*2, acquireWaitMax)
	}
}

// lease is a lease held.
type lease struct {
	l          *leases
	key, token string
	lost, stop chan struct{}
	once       sync.Once
}

// keep extends the lease, taken at the time given, every third of its
// time until it is released, and closes lost once the key holds another
// token or none, or could not be extended for the whole of its time.
func (h *lease) keep(extended time.Time) {
	defer close(h.lost)
	every := h.l.ttl / 3
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-h.stop:
			return
		case <-t.C:
		}
		ctx, cancel := context.WithTimeout(context.Background(), every)
		at := time.Now()
		n, err := extend.Run(ctx, h.l.c, []string{h.key}, h.token, h.l.ttl.Milliseconds()).Int()
		cancel()
		switch {
		case err == nil && n == 1:
			extended = at
		case err == nil, time.Since(extended) >= h.l.ttl:
			return
		}
	}
}

// Lost implements store.Lease.
func (h *lease) Lost() <-chan struct{} { return h.lost }

// Release implements store.Lease.
func (h *lease) Release(ctx context.Context) error {
	h.once.Do(func() { close(h.stop) })
	return release.Run(ctx, h.l.c, []string{h.key}, h.token).Err()
}
