package cluster

import (
	"context"
	"errors"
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
}

// Pull leases one contiguous range. A lost race for a grant is harmless.
func (s *Service) Pull(ctx context.Context, req *v1.PullRequest) (*v1.PullResponse, error) {
	name := req.GetSubscriber()
	if name == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "subscriber required")
	}
	rows, err := s.registry.pool.Query(ctx, `SELECT source_id,state='detached' FROM urdr_members JOIN urdr_cells ON name=cell`)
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
		}
		probe, cancel := context.WithTimeout(ctx, time.Second)
		out, err := s.grant(probe, name, log, pool)
		cancel()
		if err == nil && out != nil {
			return out, nil
		}
	}
	return v1.PullResponse_builder{}.Build(), nil
}

func (s *Service) grant(ctx context.Context, name string, log sourceLog, pool *pgxpool.Pool) (*v1.PullResponse, error) {
	dir := s.registry.pool
	rows, err := dir.Query(ctx, `SELECT i::smallint,coalesce(ack,0) FROM generate_series(0,$3::int-1) i LEFT JOIN urdr_grants ON subscriber=$1 AND source=$2 AND shard=i WHERE expires IS NULL OR expires<=clock_timestamp()`, name, log.ID, store.DefaultShards)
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
	query := `WITH candidate AS (SELECT sh,pos FROM unnest($1::smallint[],$2::bigint[]) u(sh,pos)
 JOIN urdr_shards ON shard=sh WHERE seq>pos ORDER BY random() LIMIT 1)
 SELECT ` + fields + ` FROM urdr_events,candidate WHERE shard=sh AND seq>pos ORDER BY seq LIMIT 128`
	args := []any{shards, offsets}
	if log.Archived {
		query = `WITH candidate AS (SELECT sh,pos FROM unnest($1::smallint[],$2::bigint[]) u(sh,pos)
 WHERE EXISTS(SELECT FROM urdr_archive WHERE source=$3 AND shard=sh AND seq>pos) ORDER BY random() LIMIT 1)
 SELECT ` + fields + ` FROM urdr_archive,candidate WHERE source=$3 AND shard=sh AND seq>pos ORDER BY seq LIMIT 128`
		args = append(args, log.ID)
	}
	rows, err = pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	var first, last store.EventKey
	records, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*v1.ClusterRecord, error) {
		var rec store.Record
		if err := row.Scan(&rec.Shard, &rec.Seq, &rec.Stream.ID, &rec.Version, &rec.Case, &rec.Data, &rec.RecordedAt, &rec.Metadata.Command); err != nil {
			return nil, err
		}
		if first.IsZero() {
			i := slices.Index(shards, rec.Shard)
			if i < 0 || rec.Seq != uint64(offsets[i])+1 {
				return nil, errors.New("missing first record")
			}
			first = rec.Key()
		} else if rec.Seq != last.Seq+1 {
			return nil, errors.New("log gap")
		}
		last = rec.Key()
		return v1.ClusterRecord_builder{StreamType: s.cluster.StreamType(), StreamId: rec.Stream.ID, Version: rec.Version, Position: store.ScopePosition(log.ID, last.String()), RecordedMicros: rec.RecordedAt.UnixMicro(), Command: rec.Metadata.Command, Event: v1.DecidedEvent_builder{EventCase: rec.Case, Data: rec.Data}.Build()}.Build(), nil
	})
	if err != nil || len(records) == 0 {
		return nil, err
	}
	var id string
	err = dir.QueryRow(ctx, `INSERT INTO urdr_grants AS g(subscriber,source,shard,ack,last_seq,grant_id,expires)
 VALUES($1,$2,$3,$4,$5,gen_random_uuid(),clock_timestamp()+interval '10 seconds')
 ON CONFLICT(subscriber,source,shard) DO UPDATE SET last_seq=excluded.last_seq,grant_id=excluded.grant_id,expires=excluded.expires
 WHERE g.ack=excluded.ack AND (g.expires IS NULL OR g.expires<=clock_timestamp()) RETURNING grant_id::text`, name, log.ID, first.Shard, first.Seq-1, last.Seq).Scan(&id)
	if err != nil {
		return nil, err
	}
	return v1.PullResponse_builder{GrantId: id, Records: records}.Build(), nil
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
	source, pos, err := store.PositionSource(req.GetToken())
	key, e := store.ParseEventKey(pos)
	if err != nil || e != nil || req.GetSubscriber() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid wait")
	}
	var ok bool
	err = s.registry.pool.QueryRow(ctx, `SELECT EXISTS(SELECT FROM urdr_grants WHERE subscriber=$1 AND source=$2 AND shard=$3 AND ack>=$4)`, req.GetSubscriber(), source, key.Shard, key.Seq).Scan(&ok)
	if err != nil {
		return nil, storageError(err)
	}
	return v1.PassedResponse_builder{Passed: ok}.Build(), nil
}
