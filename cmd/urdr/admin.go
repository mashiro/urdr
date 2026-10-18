package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/user"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	ucli "github.com/urfave/cli/v3"

	"github.com/mashiro/urdr/admin"
	"github.com/mashiro/urdr/postgres"
	"github.com/mashiro/urdr/sqlite"
	"github.com/mashiro/urdr/store"
)

// adminCommand is urdr admin: AdminService for the application whose
// database --db names, served from the database alone.
func (c *cli) adminCommand() *ucli.Command {
	return &ucli.Command{
		Name:  "admin",
		Usage: "serves AdminService from the application's database, without the application",
		Description: "It reads what the application's processes recorded in the database, and records rebuilds and retries for them to carry out.\n" +
			"Other commands reach it with --addr. It serves until interrupted; --timeout does not apply.",
		Action: c.serveAdmin,
		Flags: []ucli.Flag{
			&ucli.StringFlag{Name: "db", Required: true, Sources: ucli.EnvVars("URDR_DATABASE_URL"),
				Usage: "the application's database: a `url` postgres://... or sqlite:<path>"},
			&ucli.StringFlag{Name: "listen", Value: "127.0.0.1:8090", Usage: "serve at this `address`"},
			&ucli.StringSliceFlag{Name: "allow-host",
				Usage: "answer requests for this host `name` too; repeatable; required when --listen is not a loopback address"},
			&ucli.StringFlag{Name: "actor", Value: osUser(), Usage: "who the rebuilds and retries requested are recorded as requested by"},
			&ucli.BoolFlag{Name: "read-only", Usage: "refuse rebuilding, resuming, skipping, retrying and canceling"},
		},
	}
}

func (c *cli) serveAdmin(_ context.Context, cmd *ucli.Command) error {
	// The command's context ends at --timeout; serving ends when
	// interrupted.
	ctx := c.ctx
	opts := []admin.Option{admin.WithActor(cmd.String("actor"))}
	if cmd.Bool("read-only") {
		opts = append(opts, admin.WithReadOnly())
	}
	listen := cmd.String("listen")
	hosts := cmd.StringSlice("allow-host")
	switch {
	case !loopback(listen) && len(hosts) == 0:
		return fmt.Errorf("--listen %s is not a loopback address: name the hosts it answers for with --allow-host", listen)
	case !loopback(listen):
		opts = append(opts, admin.WithHosts(hosts...))
	case len(hosts) > 0:
		// A loopback address answers for localhost and itself too.
		opts = append(opts, admin.WithHosts(append([]string{"localhost", "127.0.0.1", "::1"}, hosts...)...))
	}

	s, closeStore, err := openStore(ctx, cmd.String("db"))
	if err != nil {
		return err
	}
	defer closeStore()

	l, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: admin.Standalone(s, opts...), Protocols: new(http.Protocols), ReadHeaderTimeout: 10 * time.Second}
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetUnencryptedHTTP2(true)
	_, _ = fmt.Fprintf(c.stderr, "urdr: serving AdminService at http://%s\n", l.Addr())
	served := make(chan error, 1)
	go func() { served <- srv.Serve(l) }()
	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil {
		return err
	}
	if err := <-served; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// openStore opens the adapter for the database the URL names, without
// creating or migrating it.
func openStore(ctx context.Context, url string) (store.Store, func(), error) {
	switch {
	case strings.HasPrefix(url, "postgres://"), strings.HasPrefix(url, "postgresql://"):
		pool, err := pgxpool.New(ctx, url)
		if err != nil {
			return nil, nil, fmt.Errorf("--db: %w", err)
		}
		return postgres.New(pool), pool.Close, nil
	case strings.HasPrefix(url, "sqlite:"):
		path := strings.TrimPrefix(url, "sqlite:")
		if _, err := os.Stat(path); err != nil {
			return nil, nil, fmt.Errorf("--db: %w", err)
		}
		s, err := sqlite.Open(path)
		if err != nil {
			return nil, nil, fmt.Errorf("--db: %w", err)
		}
		return s, func() { _ = s.Close() }, nil
	}
	return nil, nil, fmt.Errorf("--db %q: want postgres://... or sqlite:<path>", url)
}

// loopback reports whether the listen address is on a loopback interface
// alone.
func loopback(listen string) bool {
	host, _, err := net.SplitHostPort(listen)
	if err != nil {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.IsLoopback()
}

// osUser is the name of the user running the command, or nothing.
func osUser() string {
	if u, err := user.Current(); err == nil {
		return u.Username
	}
	return ""
}
