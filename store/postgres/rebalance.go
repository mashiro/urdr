package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Plan previews up to limit moves into a newly added cell. It balances
// partition counts, not event rates. Pending moves to this cell come first.
// Use Move for known hot keys. No owner changes until a move is executed.
func (p *Partitions) Plan(ctx context.Context, to string, limit int) ([]Move, error) {
	if p.cells[to] == nil || limit <= 0 {
		return nil, errors.New("postgres: configured target and positive move limit required")
	}
	moves, err := planMoves(ctx, p.dir.pool, p.domain, to, limit)
	for _, m := range moves {
		if p.cells[m.From] == nil {
			return nil, fmt.Errorf("postgres: missing donor %s", m.From)
		}
	}
	return moves, err
}

type planReader interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func planMoves(ctx context.Context, q planReader, domain, to string, limit int) ([]Move, error) {
	// Count pending handoffs at their intended destinations. Rank each donor's
	// keys by its remaining size, then simulate the growing destination.
	rows, err := q.Query(ctx, `
 WITH routes AS (
   SELECT partition_key,cell,target,previous_cell,visited,phase,
          COALESCE(NULLIF(target,''),cell) AS intended
   FROM urdr_routes WHERE domain=$1
 ), sizes AS (
   SELECT intended,count(*) AS size FROM routes GROUP BY intended
 ), candidates AS (
   SELECT partition_key,cell,size+1-row_number() OVER(PARTITION BY cell ORDER BY partition_key) AS remaining
   FROM routes JOIN sizes ON sizes.intended=routes.cell
   WHERE cell<>$2 AND target='' AND phase='' AND NOT ($2=ANY(visited))
 ), ranked AS (
   SELECT *,row_number() OVER(ORDER BY remaining DESC,cell,partition_key) AS rank FROM candidates
 ), plan AS (
   SELECT partition_key,previous_cell AS donor,0 AS rank FROM routes WHERE target=$2
   UNION ALL
   SELECT partition_key,cell,rank FROM ranked
   WHERE remaining>COALESCE((SELECT size FROM sizes WHERE intended=$2),0)+rank
 )
 SELECT partition_key,donor FROM plan ORDER BY rank,partition_key LIMIT $3`, domain, to, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Move, error) {
		m := Move{To: to}
		if err := row.Scan(&m.Key, &m.From); err != nil {
			return m, err
		}
		return m, nil
	})
}

// Rebalance executes a bounded plan serially. On error the result contains
// completed moves. Repeating the call prioritizes unfinished handoffs.
func (p *Partitions) Rebalance(ctx context.Context, to string, limit int) ([]Move, error) {
	plan, err := p.Plan(ctx, to, limit)
	if err != nil {
		return nil, err
	}
	for i, m := range plan {
		if err := p.Move(ctx, m); err != nil {
			return plan[:i], err
		}
	}
	return plan, nil
}
