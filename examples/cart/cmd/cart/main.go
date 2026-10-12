// Command cart serves the example application, and its events for other
// services to follow, on DATABASE_URL, at ADDR (":8080" by default).
package main

import (
	"cmp"
	"context"
	"database/sql"
	"log"
	"net/http"
	"os"
	"os/signal"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/examples/cart"
	"github.com/mashiro/urdr/examples/cart/gen/cart/v1/cartv1connect"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	app, server, err := cart.New(ctx, db)
	if err != nil {
		log.Fatal(err)
	}
	go func() {
		if err := app.Run(ctx); err != nil {
			log.Print(err)
		}
	}()

	mux := http.NewServeMux()
	mux.Handle(cartv1connect.NewCartServiceHandler(server))
	mux.Handle(urdrv1connect.NewEventServiceHandler(urdr.NewEventService(app, server.Carts())))
	srv := &http.Server{Addr: cmp.Or(os.Getenv("ADDR"), ":8080"), Handler: mux, Protocols: new(http.Protocols)}
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetUnencryptedHTTP2(true)
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
