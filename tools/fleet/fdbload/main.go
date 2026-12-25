// Command fdbload is the Fleet's FoundationDB workload: an App that
// serves the generated AddItem command with the public client, a
// subscriber that stores one SQL receipt per event, and the driver that
// sends commands at a set rate and audits what was delivered.
// Its k6 role runs the shared cart target for local comparisons.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/exaring/otelpgx"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	rpc "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1/loadv1connect"
	"github.com/mashiro/urdr/internal/testutil/loadcart"
	sdk "github.com/mashiro/urdr/otel"
	"github.com/mashiro/urdr/store/foundationdb"
	"github.com/mashiro/urdr/tests/load/target"
	"github.com/mashiro/urdr/tools/fleet/internal/drive"
)

const (
	domain     = "shop"
	shards     = 64
	projection = "receipts"
	scope      = "urdr.fleet.fdb"
)

func open(cluster string, claimants int) (urdr.Cell, error) {
	// All roles and stages of a trial share the cluster identity, even
	// when the set of coordinators changes.
	raw, err := os.ReadFile(cluster)
	if err != nil {
		return nil, err
	}
	for line := range bytes.Lines(raw) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 || line[0] == '#' {
			continue
		}
		if id, _, ok := bytes.Cut(line, []byte("@")); ok && len(id) > 0 {
			name := domain
			if claimants > 0 {
				name += "-claims"
			}
			return foundationdb.OpenDomain(cluster, name, fmt.Sprintf("%s-%x", name, sha256.Sum256(id)), shards)
		}
		break
	}
	return nil, errors.New("missing trial cluster identity")
}

// traced gives each storage call a span, which the client fills with
// where the call spent its time. Embed the full Cell so App.Run starts
// the same workers and metric callbacks as a direct connection.
type traced struct{ urdr.Cell }

func (t traced) LookupDecision(ctx context.Context, r *v.LookupDecisionRequest) (*v.LookupDecisionResponse, error) {
	ctx, span := otel.Tracer(scope).Start(ctx, "LookupDecision")
	defer span.End()
	out, err := t.Cell.LookupDecision(ctx, r)
	span.SetAttributes(attribute.Bool("history", out.GetHistory() != nil))
	return out, err
}

func (t traced) ReadHistory(ctx context.Context, r *v.ReadHistoryRequest) (*v.ReadHistoryResponse, error) {
	ctx, span := otel.Tracer(scope).Start(ctx, "ReadHistory")
	defer span.End()
	return t.Cell.ReadHistory(ctx, r)
}

func (t traced) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	ctx, span := otel.Tracer(scope).Start(ctx, "CommitDecision")
	defer span.End()
	return t.Cell.CommitDecision(ctx, r)
}

func (t traced) CommitAtomic(ctx context.Context, r *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	ctx, span := otel.Tracer(scope).Start(ctx, "CommitAtomic")
	defer span.End()
	return t.Cell.CommitAtomic(ctx, r)
}

const claimNamespace = "load-claims"

func claimValue(id string, claimants int) string {
	cart, ok := strings.CutPrefix(id, "bid-")
	if !ok || claimants <= 0 {
		return ""
	}
	return drive.ID(drive.Index(cart) / claimants)
}

type service struct {
	load.LoadServiceCommands
	rpc.UnimplementedLoadServiceHandler
}

func (s service) CreateCart(ctx context.Context, r *load.CreateCartRequest) (*load.CreateCartResponse, error) {
	return s.LoadServiceCommands.CreateCart(ctx, r)
}

func (s service) AddItem(ctx context.Context, r *load.AddItemRequest) (*load.AddItemResponse, error) {
	return s.LoadServiceCommands.AddItem(ctx, r)
}

func cartStream(a *urdr.App, claimants int) *urdr.Stream[loadcart.State, *load.CartEvent] {
	stream := load.NewCartStream[loadcart.State](a)
	if claimants > 0 {
		claims := urdr.NewUnique(a, claimNamespace)
		urdr.ClaimUnique(claims, stream, func(e urdr.Envelope[*load.CartEvent], tx *urdr.UniqueTx) {
			if v := claimValue(e.ID, claimants); v != "" {
				tx.Claim(v)
			}
		})
	}
	return stream
}

// app serves the cart commands as any App would: the generated command
// loads the stream's state through the client and commits its decision.
func app(cluster string, claimants int) (*urdr.App, http.Handler, error) {
	client, err := open(cluster, claimants)
	if err != nil {
		return nil, nil, err
	}
	a := urdr.New(traced{client})
	stream := cartStream(a, claimants)
	commands := load.BindLoadServiceCommands(load.NewLoadServiceCreateCartCommand(stream, loadcart.State.Create), load.NewLoadServiceAddItemCommand(stream, loadcart.State.Add))
	// The binding returns the handle the client opened for this file.
	db, err := fdb.OpenDatabase(cluster)
	if err != nil {
		return nil, nil, err
	}
	// One network thread serves every transaction of the process. Near
	// one, the App and not the database limits its throughput.
	_, err = otel.Meter(scope).Float64ObservableGauge("urdr.fdb.client.busyness", metric.WithFloat64Callback(func(_ context.Context, o metric.Float64Observer) error {
		o.Observe(db.GetMainThreadBusyness())
		return nil
	}))
	return a, a.Handler(rpc.ServeLoadService(service{LoadServiceCommands: commands})), err
}

func database(ctx context.Context) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig("")
	if err != nil {
		return nil, err
	}
	cfg.ConnConfig.Tracer = otelpgx.NewTracer()
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	var durable bool
	if err = db.QueryRow(ctx, "SELECT current_setting('fsync')='on' AND current_setting('synchronous_commit')='on'").Scan(&durable); err != nil || !durable {
		db.Close()
		return nil, fmt.Errorf("expected durable PostgreSQL: %v", err)
	}
	return db, nil
}

const schema = `
CREATE TABLE receipts(position text PRIMARY KEY, cart text NOT NULL, version bigint NOT NULL,
  units int NOT NULL, calls bigint NOT NULL DEFAULT 1, UNIQUE(cart,version));
CREATE TABLE totals(cart text PRIMARY KEY, items bigint NOT NULL, units bigint NOT NULL, version bigint NOT NULL);
CREATE TABLE attempts(attempt bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, stage text NOT NULL, source text NOT NULL, epoch text NOT NULL,
 cart text NOT NULL, command text NOT NULL, due bigint NOT NULL, sent bigint NOT NULL,
 done bigint NOT NULL, skipped boolean NOT NULL, failure text NOT NULL,
 position text NOT NULL, version bigint NOT NULL, response text NOT NULL)`

type deliveries = []urdr.Delivery[*load.CartEvent]

func validCartID(id string) bool {
	if drive.Index(strings.TrimPrefix(id, "bid-")) >= 0 {
		return true
	}
	u, err := uuid.Parse(id)
	return err == nil && u.Version() == 7 && u.Variant() == uuid.RFC4122 && u.String() == id
}

// project stores the receipts of a batch. A redelivered batch finds its
// rows and increments only their call counts.
func project(ctx context.Context, db *pgxpool.Pool, b deliveries) error {
	ids := make([]string, len(b))
	positions := make([]string, len(b))
	versions := make([]uint64, len(b))
	for i, d := range b {
		item := d.Event.GetItemAdded()
		if d.Version == 0 || item.GetSku() != "sku" || item.GetQuantity() != 2 || !validCartID(d.ID) || d.Position == "" {
			return errors.New("invalid cart event")
		}
		ids[i], positions[i], versions[i] = d.ID, d.Position, d.Version
	}
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		var accepted int
		err := tx.QueryRow(ctx, `WITH accepted AS (
 INSERT INTO receipts AS r(cart,position,version,units)
 SELECT id,pos,version,2 FROM unnest($1::text[],$2::text[],$3::bigint[]) AS b(id,pos,version)
 ON CONFLICT(position) DO UPDATE SET calls=r.calls+1
 WHERE (r.cart,r.version,r.units)=(excluded.cart,excluded.version,excluded.units)
 RETURNING cart,units,version,calls
 ), updated AS (
 INSERT INTO totals AS t(cart,items,units,version)
 SELECT cart,count(*),sum(units),max(version) FROM accepted WHERE calls=1 GROUP BY cart ORDER BY cart
 ON CONFLICT(cart) DO UPDATE SET items=t.items+excluded.items,units=t.units+excluded.units,
 version=greatest(t.version,excluded.version)
 )
 SELECT count(*) FROM accepted`, ids, positions, versions).Scan(&accepted)
		if err != nil {
			return err
		}
		if accepted != len(b) {
			return errors.New("conflicting receipt")
		}
		return nil
	})
}

// subscriber follows the cart events and acknowledges each batch after
// its receipts are committed in the application's own database.
func subscriber(cluster string, db *pgxpool.Pool, claimants int) (*urdr.App, error) {
	client, err := open(cluster, claimants)
	if err != nil {
		return nil, err
	}
	a := urdr.New(client)
	stream := cartStream(a, claimants)
	reactor := urdr.NewReactor(a, projection, urdr.WithWorkers(4))
	urdr.ObserveBatch(reactor, stream, func(ctx context.Context, b deliveries) error {
		err := project(ctx, db, b)
		if err != nil {
			fmt.Println("projection error", err)
		}
		return err
	})
	return a, nil
}

func ready(next http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	if next != nil {
		mux.Handle("/", next)
	}
	return mux
}

// serve runs the App's workers and its HTTP server until a signal, then
// stops both so the telemetry of the last requests is exported.
func serve(ctx context.Context, addr string, a *urdr.App, h http.Handler) error {
	done := make(chan struct{})
	go func() { defer close(done); a.Run(ctx) }()
	server := &http.Server{Addr: addr, Handler: ready(h)}
	closed := make(chan error, 1)
	go func() { closed <- server.ListenAndServe() }()
	select {
	case err := <-closed:
		return err
	case <-ctx.Done():
	}
	flush, finish := context.WithTimeout(context.Background(), 4*time.Second)
	defer finish()
	err := server.Shutdown(flush)
	select {
	case <-done:
		return err
	case <-flush.Done():
		return errors.Join(err, flush.Err())
	}
}

func run(ctx context.Context, args []string) (err error) {
	if len(args) == 0 {
		return errors.New("expected app, subscribe, schema, drive or k6")
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	cluster := flags.String("cluster", "/tmp/fdb.cluster", "cluster file")
	if args[0] == "k6" {
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		return target.Run(ctx, func(context.Context) (urdr.Cell, error) {
			return open(*cluster, 0)
		})
	}
	listen := flags.String("listen", "", "HTTP address")
	var d driver
	flags.IntVar(&d.claimants, "claimants", 0, "carts per unique value in a separate trial")
	if args[0] == "drive" {
		d.flags(flags)
	}
	if err = flags.Parse(args[1:]); err != nil {
		return err
	}
	if os.Getenv("OTEL_SDK_DISABLED") == "false" {
		stop, e := sdk.Start(context.Background())
		if e != nil {
			return e
		}
		defer func() {
			flush, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			err = errors.Join(err, stop(flush))
		}()
	}
	switch args[0] {
	case "app":
		a, h, e := app(*cluster, d.claimants)
		if e != nil {
			return e
		}
		return serve(ctx, *listen, a, h)
	case "schema", "subscribe", "drive":
		db, e := database(ctx)
		if e != nil {
			return e
		}
		defer db.Close()
		switch args[0] {
		case "schema":
			_, err = db.Exec(ctx, schema)
			return err
		case "subscribe":
			a, e := subscriber(*cluster, db, d.claimants)
			if e != nil {
				return e
			}
			return serve(ctx, *listen, a, nil)
		}
		return d.run(ctx, *cluster, db)
	}
	return fmt.Errorf("unknown role %q", args[0])
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
