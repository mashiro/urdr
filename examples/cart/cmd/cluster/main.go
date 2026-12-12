// Command cluster is a standalone cart application for the private Docker demo.
package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/examples/cart"
	v1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
)

func main() {
	ctx := context.Background()
	db, err := pgxpool.New(ctx, os.Getenv("PROJECTION_URL"))
	if err != nil {
		log.Fatal("invalid projection configuration")
	}
	defer db.Close()
	app := urdr.Connect(os.Getenv("URDR_URL"), nil, urdr.WithMaxAttempts(80))
	carts := urdr.NewStream[cart.Cart, *v1.CartEvent](app, "cart")
	add := v1.NewCartServiceAddItemCommand(carts, cart.Cart.AddItem)
	r := urdr.NewReactor(app, "lines")
	urdr.ObserveBatch(r, carts, func(ctx context.Context, batch []urdr.Delivery[*v1.CartEvent]) error {
		for _, d := range batch {
			// Each receipt is the projection row. Duplicate deliveries have no effect.
			_, err := db.Exec(ctx, `INSERT INTO lines(pos,cart,version,quantity,lag_ms) VALUES($1,$2,$3,$4,extract(epoch FROM clock_timestamp()-$5::timestamptz)*1000) ON CONFLICT(pos) DO NOTHING`, d.Position, d.ID, d.Version, d.Event.GetItemAdded().GetQuantity(), d.RecordedAt)
			if err != nil {
				return err
			}
		}
		return nil
	})
	go app.Run(ctx)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /add", func(w http.ResponseWriter, req *http.Request) {
		q := req.URL.Query()
		n, _ := strconv.Atoi(q.Get("n"))
		res, err := add.Execute(req.Context(), v1.AddItemRequest_builder{CartId: q.Get("cart"), CommandId: q.Get("id"), Sku: "sample", Quantity: int32(n)}.Build())
		if err != nil {
			http.Error(w, connect.CodeOf(err).String(), http.StatusConflict)
			return
		}
		_, _ = fmt.Fprintf(w, "%d %s", res.Version, res.Token)
	})
	mux.HandleFunc("GET /wait", func(w http.ResponseWriter, req *http.Request) {
		if err := r.Await(req.Context(), req.URL.Query().Get("token")); err != nil {
			http.Error(w, "wait failed", http.StatusServiceUnavailable)
		}
	})
	mux.HandleFunc("GET /state", func(w http.ResponseWriter, req *http.Request) {
		state, v, err := carts.StateAt(req.Context(), req.URL.Query().Get("cart"), 0)
		if err != nil {
			http.Error(w, "read failed", http.StatusServiceUnavailable)
			return
		}
		_, _ = fmt.Fprintf(w, "%d %d", v, state.Lines["sample"])
	})
	srv := http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(srv.ListenAndServe())
}
