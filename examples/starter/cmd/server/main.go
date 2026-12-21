// Command server serves TaskService on PostgreSQL.
package main

import (
	"github.com/mashiro/urdr/otel"
	"github.com/mashiro/urdr/run"
	"github.com/mashiro/urdr/run/postgres"

	"github.com/mashiro/urdr/examples/starter/tasks"
)

func main() {
	run.Main(run.Config{
		Open:        postgres.Driver{MaxConns: 20}.Open,
		DefaultAddr: "127.0.0.1:8080",
		DefaultURL:  "postgres://postgres:urdr@127.0.0.1:55432/postgres?sslmode=disable",
		App:         tasks.New,
		CORS:        true,
		Telemetry:   run.IfOTLP(otel.Startup("starter")),
	})
}
