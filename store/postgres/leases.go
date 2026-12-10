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

func (s *Store) tryAcquireDBLease(ctx context.Context, name string) (coord.Lease, bool, error) {
	ttl := s.leaseTTL
	expiresAt := time.Now().Add(ttl)
	token := uuid.NewString()
	var owner string
	err := s.pool.QueryRow(ctx, `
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
		return nil, false, err
	}
	if owner != token {
		return nil, false, nil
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
