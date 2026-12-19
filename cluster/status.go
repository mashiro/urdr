package cluster

import (
	"context"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/mashiro/urdr/store"
)

// Status reports placement and sampled delivery progress. A failed member
// probe must not hide other members or expose a driver error.
func (o *Operator) Status(ctx context.Context, w io.Writer) error {
	ms, err := o.members(ctx)
	if err != nil {
		return err
	}
	for _, m := range ms {
		var source string
		var pending bool
		var exported, imported, activating, archived int64
		err = o.pool.QueryRow(ctx, `SELECT coalesce(c.source_id,''),coalesce(c.rebalance,false),
 (SELECT count(*) FROM urdr_routes r WHERE r.domain=c.domain AND r.previous_cell=m.name AND r.phase='export'),
 (SELECT count(*) FROM urdr_routes r WHERE r.domain=c.domain AND r.target=m.name AND r.phase='import'),
 (SELECT count(*) FROM urdr_routes r WHERE r.domain=c.domain AND r.cell=m.name AND r.phase='activate'),
 (SELECT coalesce(sum(last_seq),0) FROM generate_series(0,coalesce(d.shards,$2::int)-1) i CROSS JOIN LATERAL
 (SELECT max(seq) last_seq FROM urdr_archive WHERE source=c.source_id AND shard=i) a)
 FROM urdr_members m
 LEFT JOIN urdr_cells c ON m.name=c.cell
 LEFT JOIN urdr_domains d ON d.domain=c.domain
 WHERE m.name=$1`, m.Name, store.DefaultShards).Scan(&source, &pending, &exported, &imported, &activating, &archived)
		if err != nil {
			return err
		}
		health, head := probeMember(ctx, m, source, archived)
		if _, err = fmt.Fprintf(w, "%s %s generation=%d buckets=%d moving=%d health=%s rebalance=%t export=%d import=%d activate=%d archived=%d head=%s\n", m.Name, m.State, m.Generation, m.Owned, m.Moving, health, pending, exported, imported, activating, archived, progress(head)); err != nil {
			return err
		}
		if source == "" {
			continue
		}
		rows, err := o.pool.Query(ctx, `SELECT subscriber,coalesce(sum(ack) FILTER(WHERE source=$1),0),
 count(*) FILTER(WHERE source=$1 AND expires>clock_timestamp()),
 count(*) FILTER(WHERE source=$1 AND expires<=clock_timestamp())
 FROM urdr_grants GROUP BY subscriber ORDER BY subscriber`, source)
		if err != nil {
			return err
		}
		var name string
		var ack, active, expired int64
		_, err = pgx.ForEachRow(rows, []any{&name, &ack, &active, &expired}, func() error {
			lag := head
			if head >= 0 {
				lag = max(0, head-ack)
			}
			_, err := fmt.Fprintf(w, "  subscriber=%q lag=%s ack=%d in_flight=%d expired=%d\n", name, progress(lag), ack, active, expired)
			return err
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func progress(n int64) string {
	if n < 0 {
		return "unknown"
	}
	return fmt.Sprint(n)
}

func probeMember(parent context.Context, m member, source string, archived int64) (string, int64) {
	if m.State == "detached" {
		return "archived", archived
	}
	if os.Getenv(m.Env) == "" {
		return "missing-env", -1
	}
	ctx, cancel := context.WithTimeout(parent, 2*time.Second)
	defer cancel()
	db, err := openDB(ctx, m.Env)
	if err != nil {
		return "invalid-config", -1
	}
	defer db.Close()
	if err := db.Pool().Ping(ctx); err != nil {
		return "unavailable", -1
	}
	if source == "" {
		return "pending", -1
	}
	id, err := db.Source(ctx)
	if err != nil {
		return "unavailable", -1
	}
	if id != source {
		return "identity-mismatch", -1
	}
	var head int64
	if err := db.Pool().QueryRow(ctx, "SELECT sum(seq) FROM urdr_shards").Scan(&head); err != nil {
		return "unavailable", -1
	}
	return "ok", head
}
