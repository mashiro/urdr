// Command server serves TaskService on PostgreSQL. Its settings are environment
// variables (urdr.Run); .env has the ones for running locally.
package main

import (
	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/otel"
	"github.com/mashiro/urdr/store/postgres"

	"github.com/mashiro/urdr/examples/starter/tasks"
)

func main() {
	urdr.Run(urdr.Config{
		Open:      postgres.Open,
		App:       tasks.New,
		Telemetry: otel.Startup("starter"),
	})
}
