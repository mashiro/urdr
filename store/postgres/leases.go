package postgres

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/coord"
)

// AcquireLease acquires a distributed lease for name using external
// coord.Leases when configured (falling back to PostgreSQL urdr_leases on
// error or >1s delay).
func (s *Store) AcquireLease(ctx context.Context, name string) (coord.Lease, bool, error) {
	if s.leases != nil {
		lctx, cancel := context.WithTimeout(ctx, time.Second)
		lease, ok, err := s.leases.TryAcquire(lctx, name)
		cancel()
		if err == nil {
			return lease, ok, nil
		}
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
	}
	return s.tryAcquireDBLease(ctx, name)
}

func (s *Store) waitLease(ctx context.Context, name string) (coord.Lease, error) {
	return waitForLease(ctx, name, s.tryAcquireDBLease)
}

func waitForLease(ctx context.Context, name string, acquire func(context.Context, string) (coord.Lease, bool, error)) (coord.Lease, error) {
	delay := 10 * time.Millisecond
	for {
		lease, ok, err := acquire(ctx, name)
		if err != nil {
			return nil, err
		}
		if ok {
			return lease, nil
		}
		if !sleepJitter(ctx, delay) {
			return nil, ctx.Err()
		}
		delay = min(delay*2, 100*time.Millisecond)
	}
}

// leaseAnswer is how long the statement that takes a lease has, whatever
// becomes of its caller.
const leaseAnswer = 2 * time.Second

func (s *Store) tryAcquireDBLease(ctx context.Context, name string) (coord.Lease, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	ttl := s.leaseTTL
	expiresAt := time.Now().Add(ttl)
	token := uuid.NewString()
	// A lease of an earlier attempt whose answer never arrived is nobody's.
	if stray := s.strays(name); len(stray) > 0 {
		if _, err := s.pool.Exec(ctx, `DELETE FROM urdr_leases WHERE name = $1 AND owner = ANY($2)`, name, stray); err != nil {
			return nil, false, err
		}
	}
	// The statement is not the caller's to cut short: one that PostgreSQL
	// runs while its caller stops would store a lease nobody knows of. It
	// is sent to its end, and a caller that stopped meanwhile gives the
	// lease back.
	actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaseAnswer)
	defer cancel()
	var owner string
	err := s.pool.QueryRow(actx, `
		INSERT INTO urdr_leases (name, owner, expires_at)
		VALUES ($1, $2, $3)
		ON CONFLICT (name) DO UPDATE
			SET owner = excluded.owner, expires_at = excluded.expires_at
			WHERE urdr_leases.expires_at < now()
		RETURNING owner`,
		name, token, expiresAt,
	).Scan(&owner)
	if err != nil {
		// No row returned means another live owner holds the lease.
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, false, nil
		}
		// PostgreSQL may have stored the lease all the same, or may yet: the
		// statement was sent. No one would release it before it expires.
		s.stray(name, token, expiresAt)
		if ctx.Err() != nil {
			// The caller stops, and may attempt no more: the process that
			// takes its place would wait for the lease to expire. A statement
			// PostgreSQL has yet to run stays a stray all the same.
			dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			_, _ = s.pool.Exec(dctx, `DELETE FROM urdr_leases WHERE name = $1 AND owner = $2`, name, token)
			cancel()
		}
		return nil, false, err
	}
	if owner != token {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		_, derr := s.pool.Exec(actx, `DELETE FROM urdr_leases WHERE name = $1 AND owner = $2`, name, token)
		if derr != nil {
			s.stray(name, token, expiresAt)
		}
		return nil, false, err
	}
	l := &dbLease{
		store:  s,
		name:   name,
		owner:  token,
		ttl:    ttl,
		expiry: expiresAt,
		lost:   make(chan struct{}),
		stop:   make(chan struct{}),
	}
	go l.renewLoop()
	return l, true, nil
}

// stray remembers a lease that may be stored under owner although the
// process does not hold it.
func (s *Store) stray(name, owner string, expiresAt time.Time) {
	s.strayMu.Lock()
	defer s.strayMu.Unlock()
	if s.strayLeases == nil {
		s.strayLeases = map[string]map[string]time.Time{}
	}
	if s.strayLeases[name] == nil {
		s.strayLeases[name] = map[string]time.Time{}
	}
	s.strayLeases[name][owner] = expiresAt
}

// strays returns the owners of the leases of name that may be stored
// although the process does not hold them, forgetting those that have
// expired. They are kept until then: the statement of one may still be
// on its way when the next attempt deletes.
func (s *Store) strays(name string) []string {
	s.strayMu.Lock()
	defer s.strayMu.Unlock()
	var owners []string
	for owner, expiresAt := range s.strayLeases[name] {
		if time.Now().After(expiresAt) {
			delete(s.strayLeases[name], owner)
			continue
		}
		owners = append(owners, owner)
	}
	if len(s.strayLeases[name]) == 0 {
		delete(s.strayLeases, name)
	}
	return owners
}

type dbLease struct {
	store  *Store
	name   string
	owner  string
	ttl    time.Duration
	expiry time.Time

	lost     chan struct{}
	stop     chan struct{}
	lostOnce sync.Once
	stopOnce sync.Once
}

func (l *dbLease) Lost() <-chan struct{} { return l.lost }

func (l *dbLease) markLost() {
	l.lostOnce.Do(func() { close(l.lost) })
}

func (l *dbLease) Release(ctx context.Context) error {
	l.stopOnce.Do(func() { close(l.stop) })
	l.markLost()
	rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	_, err := l.store.pool.Exec(rctx,
		`DELETE FROM urdr_leases WHERE name = $1 AND owner = $2`,
		l.name, l.owner,
	)
	return err
}

func (l *dbLease) renewLoop() {
	interval := max(l.ttl/3, 500*time.Millisecond)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-l.stop:
			return
		case <-ticker.C:
			// Close Lost before actual expiry if we fail to renew in time.
			margin := max(l.ttl/5, 250*time.Millisecond)
			if time.Until(l.expiry) <= margin {
				l.markLost()
				return
			}
			newExpiry := time.Now().Add(l.ttl)
			rctx, cancel := context.WithTimeout(context.Background(), max(interval/2, time.Second))
			tag, err := l.store.pool.Exec(rctx,
				`UPDATE urdr_leases SET expires_at = $1 WHERE name = $2 AND owner = $3`,
				newExpiry, l.name, l.owner,
			)
			cancel()
			if err != nil || tag.RowsAffected() == 0 {
				if time.Until(l.expiry) <= margin || (err == nil && tag.RowsAffected() == 0) {
					l.markLost()
					return
				}
				continue
			}
			l.expiry = newExpiry
		}
	}
}
