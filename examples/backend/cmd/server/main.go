// Command server runs the starter on PostgreSQL or FoundationDB.
package main

import (
	"time"

	"github.com/mashiro/urdr/examples/starter/tasks"
	"github.com/mashiro/urdr/run"
	"github.com/mashiro/urdr/run/foundationdb"
	"github.com/mashiro/urdr/run/postgres"
	fdb "github.com/mashiro/urdr/store/foundationdb"
	pg "github.com/mashiro/urdr/store/postgres"
)

func main() { run.Main(config()) }

func config() run.Config {
	const retention = 7 * 24 * time.Hour
	return run.Config{
		Drivers: []run.Driver{
			postgres.Driver{Options: []pg.Option{pg.WithOutcomeRetention(retention)}},
			foundationdb.Driver{Options: []fdb.Option{fdb.WithOutcomeRetention(retention)}},
		},
		StreamTypes:  []string{"task"},
		App:          tasks.New,
		Authenticate: tasks.Authenticate,
		CORS:         true,
	}
}
