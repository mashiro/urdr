package cluster

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"slices"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
)

// Handler serves the data plane only.
func Handler(c store.Cluster, r *Registry) http.Handler {
	srv := connect.NewServer()
	urdrv1connect.RegisterClusterServiceHandler(srv, NewService(c, r))
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv)
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !c.Ready() {
			w.WriteHeader(503)
		}
	})
	return mux
}

type sourceLog struct {
	ID       string
	Archived bool
	Shards   int
}

// Pull leases one contiguous range. A lost race for a grant is harmless.
func (s *Service) Pull(ctx context.Context, req *v1.PullRequest) (*v1.PullResponse, error) {
	name := req.GetSubscriber()
	if name == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "subscriber required")
	}
	rows, err := s.registry.pool.Query(ctx, `SELECT c.source_id, m.state='detached', d.shards
 FROM urdr_members m
 JOIN urdr_cells c ON m.name=c.cell
 JOIN urdr_domains d ON d.domain=c.domain
 WHERE d.stream_type=$2
   AND (m.state<>'detached' OR EXISTS(
     SELECT 1 FROM generate_series(0, d.shards-1) i
     LEFT JOIN urdr_grants g ON g.subscriber=$1 AND g.source=c.source_id AND g.shard=i::smallint
     WHERE EXISTS(SELECT 1 FROM urdr_archive a WHERE a.source=c.source_id AND a.shard=i::smallint AND a.seq > coalesce(g.ack,0))
   ))`, name, s.cluster.StreamType())
	if err != nil {
		return nil, storageError(err)
	}
	logs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[sourceLog])
	if err != nil {
		return nil, storageError(err)
	}
	rand.Shuffle(len(logs), func(i, j int) { logs[i], logs[j] = logs[j], logs[i] })
	sources, _ := s.cluster.Sources()
	for _, log := range logs {
		pool := s.registry.pool
		if !log.Archived {
			if sources[log.ID] == nil {
				continue
			}
			pool = postgres.Pool(sources[log.ID])
			if n := sources[log.ID].Shards(); n > 0 {
				log.Shards = n
			}
		}
		probe, cancel := context.WithTimeout(ctx, time.Second)
		out, err := s.grant(probe, name, log, pool)
		cancel()
		if err == nil {
			s.clearProbeWarn(log.ID)
			if out != nil {
				return out, nil
			}
		} else if !errors.Is(err, pgx.ErrNoRows) && ctx.Err() == nil && s.shouldWarnProbe(log.ID) {
			slog.WarnContext(ctx, "cluster pull probe failed", "subscriber", name, "source", log.ID, "err", err)
		}
	}
	return v1.PullResponse_builder{}.Build(), nil
}

func (s *Service) grant(ctx context.Context, name string, log sourceLog, pool *pgxpool.Pool) (*v1.PullResponse, error) {
	dir := s.registry.pool
	shardsCount := log.Shards
	if shardsCount <= 0 {
		shardsCount = store.DefaultShards
	}
	rows, err := dir.Query(ctx, `SELECT i::smallint,coalesce(ack,0) FROM generate_series(0,$3::int-1) i LEFT JOIN urdr_grants ON subscriber=$1 AND source=$2 AND shard=i WHERE expires IS NULL OR expires<=clock_timestamp()`, name, log.ID, shardsCount)
	if err != nil {
		return nil, err
	}
	var shards []int16
	var offsets []int64
	var sh int16
	var off int64
	_, err = pgx.ForEachRow(rows, []any{&sh, &off}, func() error { shards = append(shards, sh); offsets = append(offsets, off); return nil })
	if err != nil || len(shards) == 0 {
		return nil, err
	}
	query := `WITH behind AS MATERIALIZED (
 SELECT u.sh, u.pos, s.seq AS head
 FROM unnest($1::smallint[], $2::bigint[]) u(sh, pos)
 JOIN urdr_shards s ON s.shard = u.sh
 WHERE s.seq > u.pos
), live AS MATERIALIZED (
 SELECT sh, pos FROM behind
 WHERE EXISTS(SELECT 1 FROM urdr_events WHERE shard = sh AND seq > pos)
 ORDER BY random() LIMIT 1
)
(SELECT 1::smallint AS kind, ` + fields + `
 FROM urdr_events, live
 WHERE shard = live.sh AND seq > live.pos
 ORDER BY seq LIMIT 128)
UNION ALL
SELECT 0::smallint AS kind, b.sh, b.head, ''::text, 0::bigint, ''::text, NULL::bytea, 'epoch'::timestamptz, ''::text, ''::text, ''::text, ''::text, ''::text, ''::text
FROM behind b
WHERE NOT EXISTS(SELECT 1 FROM live)`
	args := []any{shards, offsets}
	if log.Archived {
		query = `WITH candidate AS (SELECT sh, pos FROM unnest($1::smallint[], $2::bigint[]) u(sh, pos)
 WHERE EXISTS(SELECT FROM urdr_archive WHERE source=$3 AND shard=sh AND seq>pos) ORDER BY random() LIMIT 1)
 SELECT 1::smallint AS kind, ` + fields + ` FROM urdr_archive, candidate WHERE source=$3 AND shard=sh AND seq>pos ORDER BY seq LIMIT 128`
		args = append(args, log.ID)
	}
	rows, err = pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var first, last store.EventKey
	var prevAck int64
	var records []*v1.ClusterRecord
	var advShards []int16
	var advPrevs, advHeads []int64
	for rows.Next() {
		var kind int16
		var rec store.Record
		var causedBy string
		if err := rows.Scan(
			&kind,
			&rec.Shard, &rec.Seq, &rec.Stream.ID, &rec.Version, &rec.Case, &rec.Data, &rec.RecordedAt,
			&rec.Metadata.Command, &rec.Metadata.RunID, &causedBy, &rec.Metadata.CorrelationID, &rec.Metadata.Actor, &rec.TraceContext,
		); err != nil {
			return nil, err
		}
		if kind == 0 {
			i := slices.Index(shards, rec.Shard)
			if i >= 0 && int64(rec.Seq) > offsets[i] {
				advShards = append(advShards, rec.Shard)
				advPrevs = append(advPrevs, offsets[i])
				advHeads = append(advHeads, int64(rec.Seq))
			}
			continue
		}
		if first.IsZero() {
			i := slices.Index(shards, rec.Shard)
			if i < 0 || rec.Seq <= uint64(offsets[i]) {
				return nil, errors.New("invalid first record")
			}
			first = rec.Key()
			prevAck = offsets[i]
		} else if rec.Shard != first.Shard || rec.Seq <= last.Seq {
			return nil, errors.New("non-monotonic log sequence")
		}
		last = rec.Key()
		records = append(records, v1.ClusterRecord_builder{
			StreamType:     s.cluster.StreamType(),
			StreamId:       rec.Stream.ID,
			Version:        rec.Version,
			Position:       store.ScopePosition(log.ID, last.String()),
			RecordedMicros: rec.RecordedAt.UnixMicro(),
			Command:        rec.Metadata.Command,
			RunId:          rec.Metadata.RunID,
			CausedBy:       causedBy,
			CorrelationId:  rec.Metadata.CorrelationID,
			Actor:          rec.Metadata.Actor,
			TraceParent:    rec.TraceContext,
			Event:          v1.DecidedEvent_builder{EventCase: rec.Case, Data: rec.Data}.Build(),
		}.Build())
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(records) == 0 {
		if len(advShards) > 0 {
			_ = s.advanceDeletedTails(ctx, name, log.ID, advShards, advPrevs, advHeads)
		}
		return nil, nil
	}
	var id string
	err = dir.QueryRow(ctx, `INSERT INTO urdr_grants AS g(subscriber,source,shard,ack,last_seq,grant_id,expires)
 VALUES($1,$2,$3,$4,$5,gen_random_uuid(),clock_timestamp()+interval '10 seconds')
 ON CONFLICT(subscriber,source,shard) DO UPDATE SET last_seq=excluded.last_seq,grant_id=excluded.grant_id,expires=excluded.expires
 WHERE g.ack=excluded.ack AND (g.expires IS NULL OR g.expires<=clock_timestamp()) RETURNING grant_id::text`, name, log.ID, first.Shard, prevAck, last.Seq).Scan(&id)
	if err != nil {
		return nil, err
	}
	return v1.PullResponse_builder{GrantId: id, Records: records}.Build(), nil
}

// advanceDeletedTails advances subscriber ack past shard tails whose events
// were deleted so lag returns to zero and Passed does not hang on deleted ranges.
func (s *Service) advanceDeletedTails(ctx context.Context, subscriber, source string, advShards []int16, advPrevs, advHeads []int64) error {
	_, err := s.registry.pool.Exec(ctx, `WITH rows(sh, prev, head) AS (
 SELECT * FROM unnest($3::smallint[], $4::bigint[], $5::bigint[])
), ins AS (
 INSERT INTO urdr_grants AS g(subscriber, source, shard, ack, last_seq)
 SELECT $1, $2, sh, head, head FROM rows WHERE prev = 0
 ON CONFLICT (subscriber, source, shard) DO UPDATE
 SET ack = EXCLUDED.ack, last_seq = EXCLUDED.last_seq, expires = NULL, grant_id = NULL
 WHERE g.ack = 0 AND (g.expires IS NULL OR g.expires <= clock_timestamp())
)
UPDATE urdr_grants g
SET ack = r.head, last_seq = r.head, expires = NULL, grant_id = NULL
FROM rows r
WHERE r.prev > 0 AND g.subscriber = $1 AND g.source = $2 AND g.shard = r.sh
  AND g.ack = r.prev AND (g.expires IS NULL OR g.expires <= clock_timestamp())`,
		subscriber, source, advShards, advPrevs, advHeads)
	return err
}

// Ack fences a late handler even if no replacement has yet claimed its range.
func (s *Service) Ack(ctx context.Context, req *v1.AckRequest) (*v1.AckResponse, error) {
	tag, err := s.registry.pool.Exec(ctx, `UPDATE urdr_grants SET ack=last_seq,expires=NULL,grant_id=NULL WHERE subscriber=$1 AND grant_id::text=$2 AND expires>clock_timestamp()`, req.GetSubscriber(), req.GetGrantId())
	if err != nil {
		return nil, storageError(err)
	}
	if tag.RowsAffected() != 1 {
		return nil, connect.NewError(connect.CodeAborted, "grant expired")
	}
	return v1.AckResponse_builder{}.Build(), nil
}

// Passed reports durable acknowledgement of an original log position.
func (s *Service) Passed(ctx context.Context, req *v1.PassedRequest) (*v1.PassedResponse, error) {
	if req.GetToken() == "" || req.GetSubscriber() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid wait")
	}
	source, pos, err := store.PositionSource(req.GetToken())
	key, e := store.ParseEventKey(pos)
	if err != nil || e != nil || source == "" || key.IsZero() {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid wait")
	}
	var archived, ok bool
	var shardsCount int
	var archivedHead int64
	err = s.registry.pool.QueryRow(ctx, `SELECT m.state='detached', d.shards,
 EXISTS(SELECT 1 FROM urdr_grants WHERE subscriber=$1 AND source=c.source_id AND shard=$3 AND ack>=$4),
 CASE WHEN m.state='detached' THEN coalesce((SELECT max(seq) FROM urdr_archive WHERE source=c.source_id AND shard=$3),0) ELSE -1 END
 FROM urdr_members m
 JOIN urdr_cells c ON m.name=c.cell
 JOIN urdr_domains d ON d.domain=c.domain
 WHERE c.source_id=$2 AND d.stream_type=$5`, req.GetSubscriber(), source, key.Shard, key.Seq, s.cluster.StreamType()).Scan(&archived, &shardsCount, &ok, &archivedHead)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "unknown position source")
	}
	if err != nil {
		return nil, storageError(err)
	}
	if int(key.Shard) < 0 || int(key.Shard) >= shardsCount {
		return nil, connect.NewError(connect.CodeInvalidArgument, "position shard out of range")
	}
	if ok {
		return v1.PassedResponse_builder{Passed: true}.Build(), nil
	}
	if archived {
		if key.Seq > uint64(archivedHead) {
			return nil, connect.NewError(connect.CodeInvalidArgument, "position ahead of log")
		}
		return v1.PassedResponse_builder{Passed: false}.Build(), nil
	}
	if key.Seq <= s.knownHead(source, key.Shard) {
		return v1.PassedResponse_builder{Passed: false}.Build(), nil
	}
	sources, _ := s.cluster.Sources()
	db := sources[source]
	if db == nil {
		return nil, connect.NewError(connect.CodeUnavailable, "position source unavailable")
	}
	var seq int64
	if err := postgres.Pool(db).QueryRow(ctx, `SELECT coalesce((SELECT seq FROM urdr_shards WHERE shard=$1),0)`, key.Shard).Scan(&seq); err != nil {
		return nil, storageError(err)
	}
	s.recordHead(source, key.Shard, uint64(seq))
	if key.Seq > uint64(seq) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "position ahead of log")
	}
	return v1.PassedResponse_builder{Passed: false}.Build(), nil
}
