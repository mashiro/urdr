package postgres

import (
	"context"
	"log/slog"
	"time"
)

// Close stops this router's worker and waits for it to release its lease.
// Pending moves remain resumable. The caller owns the database pools.
func (p *Partitions) Close() {
	if p.cancel != nil {
		p.cancel()
		<-p.done
	}
}

// WaitRebalanced waits for the automatic work started by this OpenPartitions.
// It returns immediately if disabled or no work was scheduled. A deadline on
// this wait does not stop the worker.
func (p *Partitions) WaitRebalanced(ctx context.Context) error {
	if p.done == nil {
		return nil
	}
	select {
	case <-p.done:
		return p.workerErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Partitions) startRebalance(parent context.Context, targets []string) {
	ctx, cancel := context.WithCancel(parent)
	p.cancel, p.done = cancel, make(chan struct{})
	go func() {
		defer close(p.done)
		defer cancel()
		delay := defaultPollInterval
		for ctx.Err() == nil {
			done, err := p.rebalanceRound(ctx, targets)
			if done {
				return
			}
			if err == nil {
				delay = defaultPollInterval
				continue
			}
			if ctx.Err() != nil {
				break
			}
			slog.WarnContext(ctx, "urdr: retrying partition redistribution", "domain", p.domain, "error", err)
			if !sleepJitter(ctx, delay) {
				break
			}
			delay = min(10*time.Second, delay*2)
		}
		p.workerErr = ctx.Err()
	}()
}

// The directory lease limits duplicate planning across routers. Per-key
// ownership and the durable move phases still protect writes after lease loss.
func (p *Partitions) rebalanceRound(ctx context.Context, targets []string) (bool, error) {
	lease, err := p.dir.waitLease(ctx, "urdr/rebalance/"+p.domain)
	if err != nil {
		return false, err
	}
	defer func() { _ = lease.Release(context.Background()) }()
	var first error
	done := true
	for _, to := range targets {
		var pending bool
		if err := p.dir.pool.QueryRow(ctx, `SELECT rebalance FROM urdr_cells WHERE domain=$1 AND cell=$2`, p.domain, to).Scan(&pending); err != nil {
			return false, err
		}
		if !pending {
			continue
		}
		plan, err := p.Plan(ctx, to, 100)
		if err != nil {
			return false, err
		}
		if len(plan) == 0 {
			if _, err := p.dir.pool.Exec(ctx, `UPDATE urdr_cells SET rebalance=false WHERE domain=$1 AND cell=$2`, p.domain, to); err != nil {
				return false, err
			}
			continue
		}
		done = false
		for _, m := range plan {
			select {
			case <-lease.Lost():
				return false, nil
			default:
			}
			if err := p.Move(ctx, m); err != nil {
				if ctx.Err() != nil {
					return false, ctx.Err()
				}
				if first == nil {
					first = err
				}
			}
		}
	}
	return done, first
}
