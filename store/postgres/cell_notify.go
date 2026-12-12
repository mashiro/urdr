package postgres

import (
	"context"
	"time"
)

// Notifications only shorten the delay before a worker checks its queue.
// Keep polling across reconnects and deployments without session pooling.
func (c *Cell) listen(ctx context.Context) {
	for ctx.Err() == nil {
		c.listenOnce(ctx)
		if !sleepJitter(ctx, time.Second) {
			return
		}
	}
}

func (c *Cell) listenOnce(ctx context.Context) {
	// A listener needs its own session. Use the pool's connection hooks and
	// remove it from the pool so even a single-slot pool can still run queries.
	pooled, err := c.dir.pool.Acquire(ctx)
	if err != nil {
		return
	}
	conn := pooled.Hijack()
	defer func() { _ = conn.Close(context.Background()) }()
	var channel string
	if err := conn.QueryRow(ctx, `SELECT 'urdr_grants_'||md5($1::text)`, c.cfg.Name).Scan(&channel); err != nil {
		return
	}
	if _, err := conn.Exec(ctx, "LISTEN "+channel+"; LISTEN urdr_cell_changes; LISTEN urdr_routes_changed"); err != nil {
		return
	}
	// Inspect committed state after subscribing, including work missed offline.
	wake(c.grantWake)
	wake(c.moveWake)
	wake(c.replicaWake)
	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			return
		}
		switch n.Channel {
		case "urdr_routes_changed":
			wake(c.replicaWake)
		case channel:
			wake(c.grantWake)
		default:
			wake(c.moveWake)
		}
	}
}

func wake(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
