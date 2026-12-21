// Command cart serves CartService and the cart event stream on PostgreSQL.
package main

import (
	"github.com/exaring/otelpgx"

	"github.com/mashiro/urdr/examples/cart"
	"github.com/mashiro/urdr/otel"
	"github.com/mashiro/urdr/run"
	"github.com/mashiro/urdr/run/postgres"
)

func main() {
	run.Main(run.Config{
		Drivers:     []run.Driver{postgres.Driver{Tracer: otelpgx.NewTracer()}},
		StreamTypes: []string{"cart"},
		App:         cart.New,
		Telemetry:   otel.Startup("urdr-example-cart"),
	})
}
