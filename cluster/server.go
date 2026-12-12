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
	Listen, Domain string
	StreamType     string `yaml:"stream_type"`
	Buckets        int
	Directory      database
	Databases      []database
	Token          string
	Cert, Key      string
	Insecure       bool
}

func reference(s string) string {
	if strings.HasPrefix(s, "${") && strings.HasSuffix(s, "}") {
		s = s[2 : len(s)-1]
	}
	if !envName.MatchString(s) {
		return ""
	}
	return s
}

func openDB(ctx context.Context, ref string) (*postgres.Store, error) {
	dsn := os.Getenv(reference(ref))
	if dsn == "" {
		return nil, errors.New("missing database environment variable")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, errors.New("invalid database configuration")
	}
	return postgres.New(pool), nil
}

// Operator owns server-side credentials and a dedicated directory pool.
type Operator struct {
	*Registry
	cfg config
	dir *postgres.Store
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
	if dec.Decode(&cfg) != nil {
		return nil, errors.New("invalid cluster YAML")
	}
	if cfg.Buckets == 0 {
		cfg.Buckets = 1024
	}
	if cfg.Domain == "" || cfg.StreamType == "" || cfg.Buckets < 1 || cfg.Buckets > 65536 {
		return nil, errors.New("invalid storage domain")
	}
	dir, err := openDB(ctx, cfg.Directory.DSN)
	if err != nil {
		return nil, err
	}
	op := &Operator{&Registry{dir.Pool()}, cfg, dir}
	if !server {
		return op, nil
	}
	seed := map[string]string{}
	for _, db := range cfg.Databases {
		if _, ok := seed[db.Name]; ok {
			dir.Close()
			return nil, errors.New("duplicate database name")
		}
		seed[db.Name] = reference(db.DSN)
	}
	if err = dir.Migrate(ctx, nil); err == nil {
		// Pin the layout before any replica can attach the first member.
		var tag pgconn.CommandTag
		tag, err = dir.Pool().Exec(ctx, `INSERT INTO urdr_meta(key,value) VALUES('server_layout',json_build_array($1::text,$2::text,$3::int)::text)
 ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value WHERE urdr_meta.value=EXCLUDED.value`, cfg.Domain, cfg.StreamType, cfg.Buckets)
		if err == nil && tag.RowsAffected() != 1 {
			err = errors.New("layout mismatch")
		}
		if err == nil {
			op.Registry, err = Bootstrap(ctx, dir, seed)
		}
	}
	if err != nil {
		dir.Close()
		return nil, errors.New("cannot initialize directory")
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
	rows, err := r.pool.Query(ctx, `SELECT name,env,state,generation,
 (SELECT count(*) FROM urdr_routes WHERE cell=name),
 (SELECT count(*) FROM urdr_routes WHERE (cell=name OR target=name) AND phase<>'')
 FROM urdr_members ORDER BY name`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[member])
}

// Status prints placement without disclosing connection information.
func (o *Operator) Status(ctx context.Context, w io.Writer) error {
	ms, err := o.members(ctx)
	if err != nil {
		return err
	}
	for _, m := range ms {
		_, _ = fmt.Fprintf(w, "%s %s generation=%d buckets=%d moving=%d\n", m.Name, m.State, m.Generation, m.Owned, m.Moving)
	}
	return nil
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
			db, err = openDB(ctx, m.Env)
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
		return errors.New("cluster enrollment failed")
	}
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
	for {
		select {
		case <-ctx.Done():
			return srv.Close()
		case err := <-stopped:
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return errors.New("cluster listener stopped")
		case <-ticker.C:
			if err := rt.sync(ctx); err != nil {
				slog.WarnContext(ctx, "cluster reconciliation pending")
			}
		}
	}
}
