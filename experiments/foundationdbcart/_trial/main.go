package main

import (
	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"context"
	"encoding/json"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	v "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/otel"
	"github.com/mashiro/urdr/store"
	api "go.opentelemetry.io/otel"
	"log"
	"net/http"
	"os"
)

func replicaMode(mode string) (serve, consume bool) {
	switch mode {
	case "app":
		return true, true
	case "api":
		return true, false
	case "subscriber":
		return false, true
	default:
		panic("invalid replica mode")
	}
}

func gatewayMux(s urdrv1connect.ClusterServiceHandler) *http.ServeMux {
	srv := connect.NewServer()
	urdrv1connect.RegisterClusterServiceHandler(srv, s)
	mux := http.NewServeMux()
	// Match the App threshold. Small unary responses can grow under gzip.
	connecthttp.Mount(mux, srv, connecthttp.WithCompressMinBytes(1024))
	return mux
}

func main() {
	addr := os.Getenv("LISTEN")
	if addr == "" {
		addr = ":8080"
	}
	if os.Args[1] == "storage" {
		s := openService()
		mux := gatewayMux(s)
		if os.Getenv("LOCAL_PHASES") == "1" {
			s.windows.Store(new(window))
			mux.HandleFunc("POST /window", func(w http.ResponseWriter, r *http.Request) {
				old := s.windows.Swap(new(window))
				_ = json.NewEncoder(w).Encode(map[string]map[string]stats{"commit": old.commit.summary(), "ack": old.ack.summary()})
			})
		}
		mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]int64{"events": s.events.Load(), "retries": s.retries.Load(), "conflicts": s.conflicts.Load(), "acks": s.acks.Load()})
		})
		var handler http.Handler = mux
		if os.Getenv("OTEL_SDK_DISABLED") == "false" {
			if _, err := otel.Start(context.Background(), otel.WithServiceName("fdbcart-storage")); err != nil {
				log.Fatal(err)
			}
			tracer := api.Tracer("fdbcart")
			handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ctx, span := tracer.Start(r.Context(), r.URL.Path)
				defer span.End()
				mux.ServeHTTP(w, r.WithContext(ctx))
			})
		}
		log.Fatal(http.ListenAndServe(addr, handler))
	}
	ctx := context.Background()
	serve, consume := replicaMode(os.Args[1])
	var db *pgxpool.Pool
	var err error
	if consume {
		db, err = pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
		if err != nil {
			log.Fatal(err)
		}
		_, err = db.Exec(ctx, `CREATE TABLE IF NOT EXISTS receipts(position text primary key,cart text,version bigint,sku text,quantity int,lag_ms float8,unique(cart,version));
 CREATE TABLE IF NOT EXISTS totals(sku text primary key,items bigint not null);
 CREATE TABLE IF NOT EXISTS progress(id int primary key,stamp text collate "C",received bigint)`)
		if err != nil {
			log.Fatal(err)
		}
	}
	gateway := os.Getenv("GATEWAY")
	if gateway == "" {
		gateway = "http://storage:8080"
	}
	// Keep idle connections for the entire VU population and the delivery worker.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = 160
	transport.MaxIdleConns = 160
	if os.Getenv("LOCAL_IDLE") == "320" {
		transport.MaxIdleConnsPerHost = 320
		transport.MaxIdleConns = 320
	}
	app, h, err := bindServer(ctx, urdr.Connect(gateway, &http.Client{Transport: transport}), db)
	if err != nil {
		log.Fatal(err)
	}
	if !serve {
		app.Run(ctx)
		return
	}
	if !consume {
		log.Fatal(http.ListenAndServe(addr, app.Handler(h)))
	}
	log.Fatal(app.Serve(ctx, addr, h))
}

func (s *server) apply(ctx context.Context, batch []urdr.Delivery[*v.CartEvent]) error {
	var positions, carts, skus []string
	var versions, started []int64
	var quantities []int32
	for _, d := range batch {
		item := d.Event.GetItemAdded()
		positions = append(positions, d.Position)
		carts = append(carts, d.ID)
		versions = append(versions, int64(d.Version))
		started = append(started, d.RecordedAt.UnixMicro())
		skus = append(skus, item.GetSku())
		quantities = append(quantities, item.GetQuantity())
	}
	stamp, _, err := store.PositionSource(batch[len(batch)-1].Position)
	if err != nil {
		return err
	}
	_, err = s.reports.Exec(ctx, `WITH fresh AS (
 INSERT INTO receipts
 SELECT p,c,v,s,q,(extract(epoch from clock_timestamp())*1000000-t)/1000
 FROM unnest($1::text[],$2::text[],$3::bigint[],$4::text[],$5::int[],$6::bigint[]) i(p,c,v,s,q,t)
 ON CONFLICT(position) DO NOTHING RETURNING sku,quantity
 ), updated AS (
 INSERT INTO totals SELECT sku,sum(quantity) FROM fresh WHERE sku<>'' GROUP BY sku ORDER BY sku
 ON CONFLICT(sku) DO UPDATE SET items=totals.items+excluded.items
 )
 INSERT INTO progress SELECT 1,$7,count(*) FROM fresh
 ON CONFLICT(id) DO UPDATE SET stamp=greatest(progress.stamp,excluded.stamp), received=progress.received+excluded.received`, positions, carts, versions, skus, quantities, started, stamp)
	return err
}
