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
		Drivers:      []run.Driver{postgres.Driver{MaxConns: 20}},
		DefaultURL:   "postgres://postgres:urdr@127.0.0.1:55432/postgres?sslmode=disable",
		StreamTypes:  []string{"task"},
		App:          tasks.New,
		Authenticate: tasks.Authenticate,
		CORS:         true,
		Telemetry:    run.IfOTLP(otel.Startup("starter")),
	})
}
