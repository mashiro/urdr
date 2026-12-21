package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	ucli "github.com/urfave/cli/v3"

	"github.com/mashiro/urdr/backend"
	"github.com/mashiro/urdr/cluster"
	"github.com/mashiro/urdr/store/postgres"
)

func (c *cli) serverCommand() *ucli.Command {
	return &ucli.Command{
		Name: "server", Usage: "serve one cell for trusted clients over HTTP",
		Flags: []ucli.Flag{
			&ucli.StringFlag{Name: "listen", Value: "127.0.0.1:8080", Usage: "HTTP listen address"},
			&ucli.StringFlag{Name: "backend", Required: true, Usage: "postgres or foundationdb"},
			&ucli.StringSliceFlag{Name: "stream", Required: true, Usage: "stream type to serve (repeat for each type)"},
			&ucli.IntFlag{Name: "shards", Value: 64, Usage: "log shard count"},
			&ucli.StringFlag{Name: "postgres", Sources: ucli.EnvVars("DATABASE_URL"), Usage: "PostgreSQL connection string (defaults to PG* settings)"},
			&ucli.StringFlag{Name: "cluster-file", Usage: "FoundationDB cluster file"},
			&ucli.StringFlag{Name: "domain", Usage: "FoundationDB domain"},
			&ucli.StringFlag{Name: "source", Usage: "durable FoundationDB source identity"},
		},
		Action: func(ctx context.Context, cmd *ucli.Command) error {
			types, n := cmd.StringSlice("stream"), cmd.Int("shards")
			var opener backend.Opener
			switch cmd.String("backend") {
			case "postgres":
				if n < 1 || n > 1024 {
					return errors.New("postgres requires 1 to 1024 shards")
				}
				opener = backend.Postgres{ConnString: cmd.String("postgres"), Options: []postgres.Option{postgres.WithShards(n)}, StreamTypes: types}
			case "foundationdb":
				if cmd.String("source") == "" || cmd.String("domain") == "" {
					return errors.New("foundationdb requires --domain and --source")
				}
				opener = backend.FoundationDB{ClusterFile: cmd.String("cluster-file"), Domain: cmd.String("domain"), Source: cmd.String("source"), Shards: n, StreamTypes: types}
			default:
				return fmt.Errorf("unknown storage backend %q", cmd.String("backend"))
			}
			ln, err := net.Listen("tcp", cmd.String("listen"))
			if err != nil {
				return err
			}
			defer func() { _ = ln.Close() }()
			// The global timeout limits startup, not the lifetime of the server.
			return c.serveCell(ctx, ln, opener)
		},
	}
}

func (c *cli) serveCell(start context.Context, ln net.Listener, opener backend.Opener) (err error) {
	cell, err := opener.OpenCell(start)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, cell.Close()) }()
	if err := cell.Migrate(start); err != nil {
		return err
	}
	srv := &http.Server{Handler: cluster.Handler(cell), ReadHeaderTimeout: 10 * time.Second}
	stopped := make(chan error, 1)
	stop := context.AfterFunc(c.ctx, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		stopped <- srv.Shutdown(ctx)
	})
	err = srv.Serve(ln)
	if !stop() {
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		err = errors.Join(err, <-stopped)
	}
	return err
}
