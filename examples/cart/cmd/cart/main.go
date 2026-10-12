// Command cart serves the example application, and its events for other
// services to follow, on DATABASE_URL, at ADDR (":8080" by default).
package main

import (
	"cmp"
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr/examples/cart"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	app, handler, err := cart.New(ctx, pool)
	if err != nil {
		log.Fatal(err)
	}
	go app.Run(ctx)

	srv := &http.Server{Addr: cmp.Or(os.Getenv("ADDR"), ":8080"), Handler: handler, Protocols: new(http.Protocols)}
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
