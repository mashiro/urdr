package cluster

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mashiro/urdr/store/postgres"
	"go.yaml.in/yaml/v3"
)

type database struct{ Name, DSN string }
type config struct {
	Listen, Domain   string
	StreamType       string `yaml:"stream_type"`
	Buckets          int
	OutcomeRetention string `yaml:"outcome_retention"`
	Directory        database
	Databases        []database
	Token            string
	Cert, Key        string
	Insecure         bool
}

const (
	ephemeralOutcomeRetention = time.Hour
	outcomePurgeInterval      = time.Hour
	outcomePurgeBatchSize     = 5000
)

func reference(s string) string {
	if strings.HasPrefix(s, "${") && strings.HasSuffix(s, "}") {
		s = s[2 : len(s)-1]
	}
	if !envName.MatchString(s) {
		return ""
	}
	return s
}

func openDB(ctx context.Context, ref string, opts ...postgres.Option) (*postgres.Store, error) {
	name := reference(ref)
	if name == "" {
		return nil, errors.New("expected an environment variable name")
	}
	dsn := os.Getenv(name)
	if dsn == "" {
		return nil, fmt.Errorf("missing database environment variable %s", name)
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, errors.New("invalid database configuration")
	}
	return postgres.New(pool, opts...), nil
}

// Operator owns server-side credentials and a dedicated directory pool.
type Operator struct {
	*Registry
	cfg config
	dir *postgres.Store
}

func (cfg *config) validate(server bool) (map[string]string, error) {
	if cfg.Buckets == 0 {
		cfg.Buckets = 1024
	}
	if cfg.Domain == "" || cfg.StreamType == "" || cfg.Buckets < 1 || cfg.Buckets > 65536 {
		return nil, errors.New("domain and stream_type required, buckets must be 1..65536")
	}
	if cfg.OutcomeRetention != "" {
		d, err := time.ParseDuration(cfg.OutcomeRetention)
		if err != nil || d < 0 {
			return nil, errors.New("outcome_retention must be a non-negative duration")
		}
	}
	if reference(cfg.Directory.DSN) == "" {
		return nil, errors.New("directory.dsn must reference an environment variable")
	}
	seed := map[string]string{}
	for i, db := range cfg.Databases {
		if !memberName.MatchString(db.Name) {
			return nil, fmt.Errorf("invalid databases[%d].name", i)
		}
		if reference(db.DSN) == "" {
			return nil, fmt.Errorf("databases[%d].dsn must reference an environment variable", i)
		}
		if _, ok := seed[db.Name]; ok {
			return nil, errors.New("duplicate database name")
		}
		seed[db.Name] = reference(db.DSN)
	}
	if server {
		switch {
		case cfg.Listen == "":
			return nil, errors.New("listen is required")
		case cfg.Token != "" && (reference(cfg.Token) == "" || os.Getenv(reference(cfg.Token)) == ""):
			return nil, errors.New("token must reference a nonempty environment variable")
		case !cfg.Insecure && (cfg.Token == "" || cfg.Cert == "" || cfg.Key == ""):
			return nil, errors.New("token, cert and key required for TLS")
		}
	}
	return seed, nil
}

// outcomeRetention returns the validated outcome_retention (0 when unset).
func (cfg *config) outcomeRetention() time.Duration {
	d, _ := time.ParseDuration(cfg.OutcomeRetention)
	return d
}

// Open reads YAML and connects to the directory. Only the server seeds it.
func Open(ctx context.Context, path string, server bool) (*Operator, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.New("cannot open configuration")
	}
	defer func() { _ = f.Close() }()
	var cfg config
	dec := yaml.NewDecoder(f)
	dec.KnownFields(true)
	if dec.Decode(&cfg) != nil || dec.Decode(new(any)) != io.EOF {
		return nil, errors.New("invalid cluster YAML: expected one document with known fields")
	}
	seed, err := cfg.validate(server)
	if err != nil {
		return nil, err
	}
	dir, err := openDB(ctx, cfg.Directory.DSN)
	if err != nil {
		return nil, err
	}
	op := &Operator{&Registry{dir.Pool()}, cfg, dir}
	if !server {
		var matches bool
		if err := dir.Pool().QueryRow(ctx, `SELECT value=json_build_array($1::text,$2::text,$3::int)::text FROM urdr_meta WHERE key='server_layout'`, cfg.Domain, cfg.StreamType, cfg.Buckets).Scan(&matches); err != nil {
			dir.Close()
			return nil, errors.New("cannot read directory layout: check directory access and start the server first")
		}
		if !matches {
			dir.Close()
			return nil, errors.New("directory layout mismatch: check domain, stream_type and buckets")
		}
		return op, nil
	}
	if err = dir.Migrate(ctx, nil); err == nil {
		// Pin the layout before any replica can attach the first member.
		var tag pgconn.CommandTag
		tag, err = dir.Pool().Exec(ctx, `INSERT INTO urdr_meta(key,value) VALUES('server_layout',json_build_array($1::text,$2::text,$3::int)::text)
 ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value WHERE urdr_meta.value=EXCLUDED.value`, cfg.Domain, cfg.StreamType, cfg.Buckets)
		if err == nil && tag.RowsAffected() != 1 {
			dir.Close()
			return nil, errors.New("directory layout mismatch: check domain, stream_type and buckets")
		}
		if err == nil {
			op.Registry, err = Bootstrap(ctx, dir, seed)
		}
	}
	if err != nil {
		dir.Close()
		return nil, errors.New("cannot initialize directory: check directory access and initial databases")
	}
	return op, nil
}

// Close releases the directory pool.
func (o *Operator) Close() { o.dir.Close() }

type member struct {
	Name, Env, State          string
	Generation, Owned, Moving int64
}

func (r *Registry) members(ctx context.Context) ([]member, error) {
	rows, err := r.pool.Query(ctx, `SELECT m.name,m.env,m.state,m.generation,
 (SELECT count(*) FROM urdr_routes rt WHERE rt.domain=c.domain AND rt.cell=m.name),
 (SELECT count(*) FROM urdr_routes rt WHERE rt.domain=c.domain AND (rt.cell=m.name OR rt.target=m.name) AND rt.phase<>'')
 FROM urdr_members m LEFT JOIN urdr_cells c ON c.cell=m.name ORDER BY m.name`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[member])
}

type runtime struct {
	*Operator
	c   *postgres.Cluster
	dbs map[string]*postgres.Store
}

func (rt *runtime) sync(ctx context.Context) error {
	ms, err := rt.members(ctx)
	if err != nil {
		return err
	}
	for _, m := range ms {
		db := rt.dbs[m.Name]
		if m.State == "detached" {
			if db != nil {
				rt.c.Detach(m.Name)
				db.Close()
				delete(rt.dbs, m.Name)
			}
			continue
		}
		if db == nil {
			db, err = openDB(ctx, m.Env, postgres.WithOutcomeRetention(rt.cfg.outcomeRetention()))
			if err != nil {
				continue
			}
			if rt.c == nil {
				rt.c, err = postgres.OpenCluster(ctx, rt.dir, postgres.ClusterConfig{Domain: rt.cfg.Domain, StreamType: rt.cfg.StreamType, Buckets: rt.cfg.Buckets}, map[string]*postgres.Store{m.Name: db})
			} else {
				probe, cancel := context.WithTimeout(ctx, 5*time.Second)
				err = rt.c.Add(probe, m.Name, db)
				cancel()
			}
			if err != nil {
				db.Close()
				continue
			}
			rt.dbs[m.Name] = db
		}
		if m.State == "draining" && m.Owned == 0 && m.Moving == 0 {
			if _, err = rt.Archive(ctx, m.Name, db); err != nil {
				return err
			}
		}
	}
	if rt.c == nil {
		return errors.New("no enrolled database available")
	}
	return nil
}

// Serve runs a generic endpoint until cancellation.
func (o *Operator) Serve(parent context.Context) error {
	cfg := o.cfg
	token := os.Getenv(reference(cfg.Token))
	if cfg.Listen == "" || (cfg.Token != "" && token == "") || (!cfg.Insecure && (token == "" || cfg.Cert == "" || cfg.Key == "")) {
		return errors.New("listen, token and TLS configuration required")
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	rt := runtime{Operator: o, dbs: map[string]*postgres.Store{}}
	defer func() {
		if rt.c != nil {
			rt.c.Close()
		}
		for _, db := range rt.dbs {
			db.Close()
		}
	}()
	if err := rt.sync(ctx); err != nil {
		return errors.New("cluster enrollment failed: check directory access and run cluster status with member credentials")
	}
	retention := cfg.outcomeRetention()
	data := Handler(rt.c, o.Registry)
	srv := http.Server{Addr: cfg.Listen, ReadHeaderTimeout: 5 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if token != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			w.WriteHeader(401)
			return
		}
		data.ServeHTTP(w, r)
	})}
	stopped := make(chan error, 1)
	go func() {
		if cfg.Insecure {
			stopped <- srv.ListenAndServe()
		} else {
			stopped <- srv.ListenAndServeTLS(cfg.Cert, cfg.Key)
		}
	}()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	purgeDone := make(chan struct{})
	go func() {
		defer close(purgeDone)
		runOutcomePurge(ctx, rt.c, retention, ephemeralOutcomeRetention, outcomePurgeInterval)
	}()
	defer func() {
		cancel()
		<-purgeDone
	}()
	for {
		select {
		case <-ctx.Done():
			shut, done := context.WithTimeout(context.Background(), 5*time.Second)
			err := srv.Shutdown(shut)
			done()
			if err != nil {
				_ = srv.Close()
			}
			return err
		case err := <-stopped:
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return errors.New("cluster listener stopped: check listen address and TLS files")
		case <-ticker.C:
			if err := rt.sync(ctx); err != nil {
				slog.WarnContext(ctx, "cluster reconciliation pending")
			}
		}
	}
}

func runOutcomePurge(ctx context.Context, c *postgres.Cluster, retention, ephemeral, interval time.Duration) {
	purge := func() {
		sources, _ := c.Sources()
		for src, st := range sources {
			if ctx.Err() != nil {
				return
			}
			pool := postgres.Pool(st)
			if pool == nil {
				continue
			}
			if err := PurgePoolOutcomes(ctx, pool, retention, ephemeral); err != nil && ctx.Err() == nil {
				slog.WarnContext(ctx, "cluster outcome purge failed", "source", src, "err", err)
			}
		}
	}
	purge()
	if interval <= 0 {
		return
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			purge()
		}
	}
}

// PurgePoolOutcomes deletes expired outcomes in bounded batches so large tables
// do not time out or stall cluster reconciliation.
func PurgePoolOutcomes(ctx context.Context, pool *pgxpool.Pool, retention, ephemeral time.Duration) error {
	const batchTimeout = 10 * time.Second
	if retention > 0 {
		cutoff := time.Now().Add(-retention)
		for {
			bctx, cancel := context.WithTimeout(ctx, batchTimeout)
			tag, err := pool.Exec(bctx, `DELETE FROM urdr_commands WHERE key IN (
 SELECT key FROM urdr_commands WHERE recorded_at < $1 ORDER BY recorded_at LIMIT $2
)`, cutoff, outcomePurgeBatchSize)
			cancel()
			if err != nil {
				return err
			}
			if tag.RowsAffected() < outcomePurgeBatchSize {
				break
			}
		}
	}
	if ephemeral > 0 {
		cutoff := time.Now().Add(-ephemeral)
		for {
			bctx, cancel := context.WithTimeout(ctx, batchTimeout)
			tag, err := pool.Exec(bctx, `DELETE FROM urdr_commands WHERE key IN (
 SELECT key FROM urdr_commands WHERE recorded_at < $1 AND key LIKE 'g.%' ORDER BY recorded_at LIMIT $2
)`, cutoff, outcomePurgeBatchSize)
			cancel()
			if err != nil {
				return err
			}
			if tag.RowsAffected() < outcomePurgeBatchSize {
				break
			}
		}
	}
	return nil
}
