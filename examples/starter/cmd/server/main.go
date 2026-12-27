// Command server serves TaskService on PostgreSQL. Its settings are environment
// variables (urdr.Run); .env has the ones for running locally.
package main

import (
	"errors"
	"io/fs"
	"log"

	"github.com/joho/godotenv"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/store/postgres"

	"github.com/mashiro/urdr/examples/starter/tasks"
)

func main() {
	// The first to set a variable wins: the environment, .env.local, .env.
	for _, file := range []string{".env.local", ".env"} {
		if err := godotenv.Load(file); err != nil && !errors.Is(err, fs.ErrNotExist) {
			// The error quotes the text of the file, which may be a secret.
			log.Fatalf("cannot read %s; expected lines of KEY=value", file)
		}
	}
	urdr.Run(urdr.Config{
		Open:      postgres.Open,
		App:       tasks.New,
		Telemetry: telemetry,
	})
}
