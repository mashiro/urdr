// Command cart serves CartService and the cart event stream on PostgreSQL.
// Set DATABASE_URL, a postgres:// URL, to run it (urdr.Run), and
// OTEL_EXPORTER_OTLP_ENDPOINT to send its telemetry to a collector.
package main

import (
	"github.com/exaring/otelpgx"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/examples/cart"
	"github.com/mashiro/urdr/otel"
	"github.com/mashiro/urdr/store/postgres"
)

func main() {
	urdr.Run(urdr.Config{
		Open:      postgres.Driver{Tracer: otelpgx.NewTracer()}.Open,
		App:       cart.New,
		Telemetry: otel.Startup("urdr-example-cart"),
	})
}
