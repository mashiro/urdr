package postgres

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/store"
)

func (c *Cell) run(ctx context.Context) {
	defer close(c.stopped)
	var workers sync.WaitGroup
	workers.Go(func() { c.listen(ctx) })
	workers.Go(func() { c.loop(ctx, c.replicaWake, c.syncRoutes) })
	workers.Go(func() { c.loop(ctx, c.moveWake, c.handoffs) })
	workers.Wait()
}

func (c *Cell) loop(ctx context.Context, notified <-chan struct{}, step func(context.Context) (bool, error)) {
	const idle = 250 * time.Millisecond
	delay := idle
	for ctx.Err() == nil {
		more, err := step(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			slog.WarnContext(ctx, "urdr: retrying cell work", "domain", c.cfg.Domain, "cell", c.cfg.Name, "error", err)
			delay = min(5*time.Second, delay*2)
			if !sleepJitter(ctx, delay) {
				return
			}
			continue
		}
		delay = idle
		if more {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(idle):
		case <-notified:
		}
	}
}

func (c *Cell) handoffs(ctx context.Context) (bool, error) {
	rows, err := c.dir.pool.Query(ctx, `SELECT partition_key FROM urdr_routes WHERE domain=$1 AND phase<>'' AND
 ((cell=$2 AND phase IN ('export','activate')) OR (target=$2 AND phase='import')) ORDER BY partition_key LIMIT 100`, c.cfg.Domain, c.cfg.Name)
	if err != nil {
		return false, err
	}
	keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return false, err
	}
	var first error
	more := false
	for _, key := range keys {
		if err := c.advance(ctx, key); errors.Is(err, pgx.ErrNoRows) {
			// Another replica holds this key. Avoid spinning on its lock.
			continue
		} else if err != nil {
			if first == nil {
				first = err
			}
		} else {
			more = true
		}
	}
	if first != nil {
		return false, first
	}
	if more {
		return true, nil
	}
	return c.schedule(ctx)
}

// schedule plans one bounded batch per domain from settled owners. During
// simultaneous joins an inbound bucket cannot yet be donated to the next
// cell. Counting those buckets too early would leave the last cell short.
func (c *Cell) schedule(ctx context.Context) (bool, error) {
	d, n := c.cfg.Domain, c.cfg.Name
	var pending bool
	if err := c.dir.pool.QueryRow(ctx, `SELECT rebalance FROM urdr_cells WHERE domain=$1 AND cell=$2`, d, n).Scan(&pending); err != nil || !pending {
		return false, err
	}
	err := pgx.BeginFunc(ctx, c.dir.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT FROM urdr_domains WHERE domain=$1 FOR UPDATE`, d); err != nil {
			return err
		}
		var ready bool
		if err := tx.QueryRow(ctx, `SELECT rebalance AND NOT EXISTS(SELECT FROM urdr_routes WHERE domain=$1 AND phase<>'' AND target<>'')
 FROM urdr_cells WHERE domain=$1 AND cell=$2`, d, n).Scan(&ready); err != nil || !ready {
			return err
		}
		moves, err := planMoves(ctx, tx, d, n, 100)
		if err != nil {
			return err
		}
		if len(moves) == 0 {
			_, err = tx.Exec(ctx, `UPDATE urdr_cells SET rebalance=false WHERE domain=$1 AND cell=$2`, d, n)
			return err
		}
		for _, m := range moves {
			if _, err := tx.Exec(ctx, `UPDATE urdr_routes SET phase='export',previous_cell=cell,target=$4
 WHERE domain=$1 AND partition_key=$2 AND cell=$3 AND phase=''`, d, m.Key, m.From, n); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, "NOTIFY urdr_cell_changes")
		return err
	})
	return false, err
}

// advance holds the directory row lock through one phase. Each local
// commit precedes its directory update and must tolerate a lost reply.
func (c *Cell) advance(ctx context.Context, key string) error {
	d, n := c.cfg.Domain, c.cfg.Name
	ref := store.StreamRef{Type: c.cfg.StreamType, ID: key}

	return pgx.BeginFunc(ctx, c.dir.pool, func(tx pgx.Tx) error {
		var hops int
		var owner, target, previous, phase string
		err := tx.QueryRow(ctx, `SELECT cell,target,previous_cell,phase,cardinality(visited) FROM urdr_routes WHERE domain=$1 AND partition_key=$2 FOR UPDATE SKIP LOCKED`, d, key).Scan(&owner, &target, &previous, &phase, &hops)
		if err != nil {
			return err
		}
		switch {
		case phase == "export" && owner == n:
			if err := c.exportBucket(ctx, tx, ref, target, hops); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `UPDATE urdr_routes SET phase='import' WHERE domain=$1 AND partition_key=$2 RETURNING pg_notify('urdr_cell_changes','')`, d, key)
		case phase == "import" && target == n:
			if err := c.importBucket(ctx, tx, ref, previous, hops+1); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `UPDATE urdr_routes SET phase='activate',visited=array_append(visited,cell),cell=target WHERE domain=$1 AND partition_key=$2`, d, key)
		case phase == "activate" && owner == n:
			if err := c.activateBucket(ctx, tx, ref, previous, hops); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `UPDATE urdr_routes SET phase='',target='' WHERE domain=$1 AND partition_key=$2`, d, key)
		}
		return err
	})
}
