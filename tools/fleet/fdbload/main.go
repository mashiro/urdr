//go:build fdb

// Command fdbload is the Fleet's FoundationDB workload: an App that
// serves the generated AddItem command with the public client, a
// subscriber that stores one SQL receipt per event, and the driver that
// sends commands at a set rate and audits what was delivered.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/exaring/otelpgx"
	"github.com/google/uuid"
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
	"github.com/mashiro/urdr/tools/fleet/internal/drive"
)

const (
	domain, source = "shop", "shop-1"
	shards         = 64
	projection     = "receipts"
	scope          = "urdr.fleet.fdb"
)

func open(cluster string) (urdr.Cell, error) {
	return foundationdb.Open(cluster, domain, source, shards, "cart")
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

// app serves the cart commands as any App would: the generated command
// loads the stream's state through the client and commits its decision.
func app(cluster string) (*urdr.App, http.Handler, error) {
	client, err := open(cluster)
	if err != nil {
		return nil, nil, err
	}
	a := urdr.New(traced{client})
	stream := urdr.NewStream[loadcart.State, *load.CartEvent](a, "cart")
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

const schema = "CREATE TABLE receipts(position text PRIMARY KEY,cart text UNIQUE NOT NULL,units int NOT NULL)"

type deliveries = []urdr.Delivery[*load.CartEvent]

func validCartID(id string) bool {
	if drive.Index(id) >= 0 {
		return true
	}
	u, err := uuid.Parse(id)
	return err == nil && u.Version() == 7 && u.Variant() == uuid.RFC4122 && u.String() == id
}

// project stores the receipts of a batch. A redelivered batch finds its
// rows and changes nothing.
func project(ctx context.Context, db *pgxpool.Pool, b deliveries) error {
	ids := make([]string, len(b))
	tokens := make([]string, len(b))
	for i, d := range b {
		item := d.Event.GetItemAdded()
		if d.Version != 1 || item.GetSku() != "sku" || item.GetQuantity() != 2 || !validCartID(d.ID) || d.Position == "" {
			return errors.New("invalid cart event")
		}
		ids[i], tokens[i] = d.ID, d.Position
	}
	tag, err := db.Exec(ctx, `INSERT INTO receipts AS r(cart,position,units)
 SELECT id,token,2 FROM unnest($1::text[],$2::text[]) AS b(id,token)
 ON CONFLICT(position) DO UPDATE SET units=excluded.units
 WHERE r.cart=excluded.cart AND r.units=excluded.units`, ids, tokens)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != int64(len(b)) {
		return errors.New("conflicting receipt")
	}
	return nil
}

// subscriber follows the cart events and acknowledges each batch after
// its receipts are committed in the application's own database.
func subscriber(cluster string, db *pgxpool.Pool) (*urdr.App, error) {
	client, err := open(cluster)
	if err != nil {
		return nil, err
	}
	a := urdr.New(client)
	stream := urdr.NewStream[loadcart.State, *load.CartEvent](a, "cart")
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
		return errors.New("expected app, subscribe, schema or drive")
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	cluster := flags.String("cluster", "/tmp/fdb.cluster", "cluster file")
	listen := flags.String("listen", "", "HTTP address")
	var d driver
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
		a, h, e := app(*cluster)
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
			a, e := subscriber(*cluster, db)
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
