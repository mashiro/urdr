// Package redis gives urdr's adapters a coord.Signal and coord.Leases
// on Redis, on github.com/redis/go-redis/v9: notices over Redis pub/sub,
// so that a process learns of another's changes at once, and leases as
// keys that expire, so that what one process at a time should do keeps no
// database connection.
//
// An application imports it under another name, as it imports go-redis
// too:
//
//	import (
//		"github.com/redis/go-redis/v9"
//		urdrredis "github.com/mashiro/urdr/coord/redis"
//		"github.com/mashiro/urdr/store/postgres"
//	)
//
//	c := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
//	s := postgres.New(pool,
//		postgres.WithSignal(urdrredis.Signal(c)),
//		postgres.WithLeases(urdrredis.Leases(c)))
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
package redis

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/mashiro/urdr/coord"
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
// of that, and takes it for lost (Lease.Lost) once it could not for two
// thirds of it, before the key expires.
func WithTTL(d time.Duration) LeasesOption { return ttl(max(d, 100*time.Millisecond)) }

// token returns a random token.
func token() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// answer returns what call returns, or ctx's error as soon as ctx ends:
// go-redis ends a call's reads and writes with its context only when the
// client is configured to (ContextTimeoutEnabled), and otherwise leaves a
// call to a server that does not answer waiting for the client's own
// timeouts, several times over with its retries. A call given up goes on
// by itself until then, and late, when it is not nil, is passed what it
// returns.
func answer[T any](ctx context.Context, call func() (T, error), late func(T, error)) (T, error) {
	type result struct {
		v   T
		err error
	}
	done := make(chan result, 1)
	go func() {
		v, err := call()
		done <- result{v, err}
	}()
	select {
	case r := <-done:
		return r.v, r.err
	case <-ctx.Done():
		if late != nil {
			go func() {
				r := <-done
				late(r.v, r.err)
			}()
		}
		var none T
		return none, ctx.Err()
	}
}

// signal is a coord.Signal over Redis pub/sub.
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
// time, and no more once the call has returned (closed).
type listener struct {
	mu     sync.Mutex
	notify func(coord.Notice)
	closed bool
}

func (l *listener) tell(ns ...coord.Notice) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return
	}
	for _, n := range ns {
		l.notify(n)
	}
}

// Signal returns a coord.Signal that publishes notices on a Redis pub/sub
// channel. The Listen calls on the value itself get what it publishes
// directly, whether or not Redis is reachable, so a process uses one
// value for its store.
//
// Pub/sub delivers a message to the subscribers connected at the time and
// keeps none: a notice published while a process's connection is down is
// lost to it, which the adapter's polls make up for. Listen does not
// return when the connection fails: it goes on passing what the value
// itself publishes, subscribes again every second until it has, and then
// announces that anything may have changed (NoticeListening).
func Signal(c redis.UniversalClient, opts ...SignalOption) coord.Signal {
	s := &signal{c: c, id: token(), listeners: map[*listener]struct{}{}}
	prefix("urdr").signal(s)
	for _, opt := range opts {
		opt.signal(s)
	}
	return s
}

// Publish implements coord.Signal. The message is the value's id, a
// space, and the notices' names separated by commas.
func (s *signal) Publish(ctx context.Context, ns ...coord.Notice) error {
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
		l.tell(ns...)
	}
	names := make([]string, len(ns))
	for i, n := range ns {
		names[i] = n.String()
	}
	_, err := answer(ctx, func() (int64, error) {
		return s.c.Publish(ctx, s.channel, s.id+" "+strings.Join(names, ",")).Result()
	}, nil)
	return err
}

const (
	// pingEvery is how long Listen waits for a message before it pings
	// the server, and then for the answer before it takes the connection
	// for lost: a connection that went away without being closed
	// delivers nothing and reports nothing. It is also how long Listen
	// waits for a subscription to be confirmed.
	pingEvery = 5 * time.Second
	// resubscribe is how long after its subscription failed Listen
	// subscribes again.
	resubscribe = time.Second
)

// Listen implements coord.Signal. It returns only when ctx ends: what the
// value itself publishes reaches notify for as long as it runs, and the
// other processes' notices while it is subscribed.
func (s *signal) Listen(ctx context.Context, notify func(coord.Notice)) error {
	l := &listener{notify: notify}
	s.mu.Lock()
	s.listeners[l] = struct{}{}
	s.mu.Unlock()
	// The subscription is kept by a goroutine of its own, which a server
	// that does not answer may hold for a while after ctx has ended;
	// Listen does not wait for it.
	go s.keepSubscribed(ctx, l)
	<-ctx.Done()
	s.mu.Lock()
	delete(s.listeners, l)
	s.mu.Unlock()
	// A Publish that found the listener before it was removed, and the
	// subscription, tell it nothing from here on.
	l.mu.Lock()
	l.closed = true
	l.mu.Unlock()
	return ctx.Err()
}

// keepSubscribed subscribes the listener, again a while after each time
// the subscription fails, until ctx ends.
func (s *signal) keepSubscribed(ctx context.Context, l *listener) {
	failing := false
	for {
		err := s.subscribe(ctx, l, func() {
			if failing {
				failing = false
				slog.InfoContext(ctx, "urdr: the Redis signal is subscribed again")
			}
		})
		if ctx.Err() != nil {
			return
		}
		// Once for an outage, not once for each attempt.
		if !failing {
			failing = true
			slog.WarnContext(ctx, "urdr: the Redis signal lost its subscription; other processes' changes are found by polling until it has one again", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(resubscribe):
		}
	}
}

// subscribe passes the other processes' notices to the listener, after
// NoticeListening (and a call of subscribed) once the subscription is
// confirmed, until ctx ends or the subscription fails.
func (s *signal) subscribe(ctx context.Context, l *listener, subscribed func()) error {
	sub := s.c.Subscribe(ctx, s.channel)
	defer func() { _ = sub.Close() }()
	// A read that waits for a message does not end with ctx; closing the
	// subscription ends it.
	defer context.AfterFunc(ctx, func() { _ = sub.Close() })()
	// The subscription's confirmation: messages published from now on
	// arrive.
	if _, err := sub.ReceiveTimeout(ctx, pingEvery); err != nil {
		return err
	}
	subscribed()
	l.tell(coord.NoticeListening)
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
		var ns []coord.Notice
		for name := range strings.SplitSeq(names, ",") {
			// A name this version does not know is another version's.
			if n, ok := coord.ParseNotice(name); ok && n != coord.NoticeListening {
				ns = append(ns, n)
			}
		}
		l.tell(ns...)
	}
}

// leases is a coord.Leases of Redis keys that expire.
type leases struct {
	c      redis.UniversalClient
	prefix string
	ttl    time.Duration
}

// Leases returns a coord.Leases whose leases are Redis keys: a lease is
// taken by setting its key, to a token of the holder's own, only if it is
// not set (SET NX PX), is extended by its holder while it is held (and
// lost to it, before the key expires, once it cannot be), and is
// released by deleting the key only if it still holds the holder's token,
// so that a holder whose lease ran out never releases the next one's.
//
// A lease is one process's only as far as Redis and the clocks allow: a
// holder that stalls for longer than the lease lasts, or a Redis that
// fails over to a replica that had not got the key, leaves two processes
// holding it. urdr's adapters count on no more (coord.Leases).
func Leases(c redis.UniversalClient, opts ...LeasesOption) coord.Leases {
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

// TryAcquire implements coord.Leases.
func (l *leases) TryAcquire(ctx context.Context, name string) (coord.Lease, bool, error) {
	h := &lease{l: l, key: l.prefix + name, token: token(), lost: make(chan struct{}), stop: make(chan struct{})}
	taken := time.Now()
	_, err := answer(ctx, func() (string, error) {
		return l.c.SetArgs(ctx, h.key, h.token, redis.SetArgs{Mode: "NX", TTL: l.ttl}).Result()
	}, func(_ string, err error) {
		if err == nil {
			// Taken after the caller stopped waiting for it.
			rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = release.Run(rctx, l.c, []string{h.key}, h.token).Err()
		}
	})
	if errors.Is(err, redis.Nil) {
		return nil, false, nil // held
	}
	if err != nil {
		return nil, false, err
	}
	go h.keep(taken)
	return h, true, nil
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
// token or none, or an extension has failed and two thirds of its time
// have passed since it was last extended: the key is then still the
// holder's for the last third, which is for the holder to stop in before
// another process takes the lease, and for what the two's clocks and
// stalls differ by. An extension that fails is tried again sooner, until
// then. One that succeeds, however late its holder came to it, shows the
// key to be the holder's still, and the lease is kept.
func (h *lease) keep(extended time.Time) {
	defer close(h.lost)
	every := h.l.ttl / 3
	wait := time.NewTimer(every)
	defer wait.Stop()
	for {
		select {
		case <-h.stop:
			return
		case <-wait.C:
		}
		at := time.Now()
		// The extension is given until two thirds of the lease's time
		// have passed; a holder that comes to it late gives it a moment
		// all the same.
		limit := extended.Add(2 * every)
		ctx, cancel := context.WithDeadline(context.Background(), latest(limit, at.Add(every/4)))
		n, err := answer(ctx, func() (int, error) {
			return extend.Run(ctx, h.l.c, []string{h.key}, h.token, h.l.ttl.Milliseconds()).Int()
		}, nil)
		cancel()
		switch {
		case err == nil && n == 1:
			extended = at
			wait.Reset(every)
		case err == nil, !time.Now().Before(limit):
			return
		default:
			wait.Reset(min(every/4, time.Until(limit)))
		}
	}
}

// latest returns the later of two times.
func latest(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// Lost implements coord.Lease.
func (h *lease) Lost() <-chan struct{} { return h.lost }

// Release implements coord.Lease.
func (h *lease) Release(ctx context.Context) error {
	h.once.Do(func() { close(h.stop) })
	_, err := answer(ctx, func() (int, error) {
		return release.Run(ctx, h.l.c, []string{h.key}, h.token).Int()
	}, nil)
	return err
}
