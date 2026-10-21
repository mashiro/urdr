package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"os/user"
	"runtime"
	"slices"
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
		Usage: "serves AdminService and the web console from the application's database, without the application",
		Description: "It reads what the application's processes recorded in the database, and records rebuilds and retries for them to carry out.\n" +
			"Other commands reach it with --addr. It serves until interrupted; --timeout does not apply.",
		Action: c.serveAdmin,
		Flags: []ucli.Flag{
			&ucli.StringFlag{Name: "db", Required: true, Sources: ucli.EnvVars("URDR_DATABASE_URL"),
				Usage: "the application's database: a `url` postgres://... or sqlite:<path>"},
			&ucli.StringFlag{Name: "listen", Value: "127.0.0.1:8090", Usage: "serve at this `address`"},
			&ucli.StringSliceFlag{Name: "allow-host",
				Usage: "answer requests for this host `name` too, besides IP addresses and localhost (instead of them, when --listen is not a loopback address); repeatable"},
			&ucli.StringFlag{Name: "actor", Value: osUser(), Usage: "who the rebuilds, retries, resumes and skips are recorded as requested by, without --auth"},
			&ucli.BoolFlag{Name: "read-only", Usage: "refuse rebuilding, resuming, skipping, retrying and canceling"},
			&ucli.StringFlag{Name: "auth", Usage: "authenticate who uses it by this `method`, and record them as who requested what: basic (HTTP Basic authentication, with --operators and --viewers) or oidc (OpenID Connect, with the --oidc- flags)"},
			&ucli.StringFlag{Name: "operators", Usage: "with --auth basic, the htpasswd `file` (bcrypt, htpasswd -B) of the users who may operate"},
			&ucli.StringFlag{Name: "viewers", Usage: "with --auth basic, the htpasswd `file` (bcrypt, htpasswd -B) of the users who may only read"},
			&ucli.StringFlag{Name: "oidc-issuer", Usage: "with --auth oidc, the identity provider's issuer `url`"},
			&ucli.StringFlag{Name: "oidc-client-id", Usage: "with --auth oidc, the `id` of the client registered for it"},
			&ucli.StringFlag{Name: "oidc-client-secret", Sources: ucli.EnvVars("URDR_OIDC_CLIENT_SECRET"), Usage: "with --auth oidc, the client's `secret`"},
			&ucli.StringFlag{Name: "oidc-redirect-url", Usage: "with --auth oidc, the client's redirect `url`, a path of its own on this server (e.g. https://urdr-admin.example.com/oidc/callback)"},
			&ucli.StringSliceFlag{Name: "oidc-scope", Usage: "with --auth oidc, a `scope` to ask for besides openid, email and profile; repeatable"},
			&ucli.StringSliceFlag{Name: "oidc-operators", Usage: "with --auth oidc, the ID tokens of the users who may operate: a `claim=value` rule, matched when the claim is the value or holds it; repeatable"},
			&ucli.StringSliceFlag{Name: "oidc-viewers", Usage: "with --auth oidc, the ID tokens of the users who may only read: a `claim=value` rule, as --oidc-operators; repeatable"},
			&ucli.BoolFlag{Name: "open", Usage: "open the console in a browser, at a loopback --listen"},
		},
	}
}

func (c *cli) serveAdmin(_ context.Context, cmd *ucli.Command) error {
	// The command's context ends at --timeout; serving ends when
	// interrupted, and its errors are not --timeout's.
	ctx := c.ctx
	c.timeoutCtx = nil
	var opts []admin.Option
	method := cmd.String("auth")
	basic := cmd.IsSet("operators") || cmd.IsSet("viewers")
	// The client secret may be in the environment whatever --auth is, but
	// not given as a flag.
	env, inEnv := os.LookupEnv("URDR_OIDC_CLIENT_SECRET")
	oidc := slices.ContainsFunc(oidcFlags, cmd.IsSet) || cmd.IsSet("oidc-client-secret") && (!inEnv || cmd.String("oidc-client-secret") != env)
	switch {
	case basic && method != "basic":
		return errors.New("--operators and --viewers are the users of --auth basic: give --auth basic")
	case oidc && method != "oidc":
		return errors.New("the --oidc- flags are for --auth oidc: give --auth oidc")
	case method == "":
		opts = append(opts, admin.WithActor(cmd.String("actor")))
	case method != "basic" && method != "oidc":
		return fmt.Errorf("--auth %s: want basic or oidc", method)
	case cmd.IsSet("actor"):
		return fmt.Errorf("--actor is not used with --auth %s, which records the users it authenticates", method)
	case method == "basic":
		auth, err := admin.BasicAuth(cmd.String("operators"), cmd.String("viewers"))
		if err != nil {
			return err
		}
		opts = append(opts, admin.WithAuth(auth))
	default:
		auth, err := admin.OIDCAuth(ctx, admin.OIDC{
			Issuer:       cmd.String("oidc-issuer"),
			ClientID:     cmd.String("oidc-client-id"),
			ClientSecret: cmd.String("oidc-client-secret"),
			RedirectURL:  cmd.String("oidc-redirect-url"),
			Scopes:       cmd.StringSlice("oidc-scope"),
			Operators:    cmd.StringSlice("oidc-operators"),
			Viewers:      cmd.StringSlice("oidc-viewers"),
		})
		if err != nil {
			return err
		}
		opts = append(opts, admin.WithAuth(auth))
	}
	if cmd.Bool("read-only") {
		opts = append(opts, admin.WithReadOnly())
	}
	// An address that is not loopback is shared, behind a proxy: it
	// answers only the names the proxy sends, so that a browser does not
	// reach it by its address, around the proxy.
	hosts := cmd.StringSlice("allow-host")
	loopback := loopbackAddress(cmd.String("listen"))
	switch {
	case !loopback && len(hosts) == 0:
		return fmt.Errorf("--listen %s is not a loopback address, so only the host names --allow-host gives are answered: give the name the proxy in front of it sends", cmd.String("listen"))
	case !loopback && cmd.Bool("open"):
		return fmt.Errorf("--open opens the console at a loopback --listen; at %s it is reached through the proxy in front of it", cmd.String("listen"))
	case !loopback:
		opts = append(opts, admin.WithOnlyHosts(hosts...))
	case len(hosts) > 0:
		opts = append(opts, admin.WithHosts(hosts...))
	}

	s, closeStore, err := openStore(ctx, cmd.String("db"))
	if err != nil {
		return err
	}
	defer closeStore()

	l, err := net.Listen("tcp", cmd.String("listen"))
	if err != nil {
		return err
	}
	// The requests end with ctx, so that the console's watches do not hold
	// the shutdown up.
	srv := &http.Server{
		Handler: admin.Standalone(s, opts...), Protocols: new(http.Protocols), ReadHeaderTimeout: 10 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetUnencryptedHTTP2(true)
	if loopback {
		_, _ = fmt.Fprintf(c.stderr, "urdr: serving the console and AdminService at http://%s\n", l.Addr())
	} else {
		_, _ = fmt.Fprintf(c.stderr, "urdr: serving the console and AdminService at %s, for the hosts %s\n", l.Addr(), strings.Join(hosts, ", "))
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(l) }()
	if cmd.Bool("open") {
		url := "http://" + l.Addr().String() + "/"
		if err := openBrowser(url); err != nil {
			_, _ = fmt.Fprintf(c.stderr, "urdr: opening %s in a browser failed: %v\n", url, err)
		}
	}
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

// oidcFlags are the flags of --auth oidc but the client secret.
var oidcFlags = []string{"oidc-issuer", "oidc-client-id", "oidc-redirect-url", "oidc-scope", "oidc-operators", "oidc-viewers"}

// openStore opens the adapter for the database the URL names, without
// creating or migrating it, and checks that it is an application's.
func openStore(ctx context.Context, url string) (store.Store, func(), error) {
	var s store.Store
	var closeStore func()
	switch {
	case strings.HasPrefix(url, "postgres://"), strings.HasPrefix(url, "postgresql://"):
		pool, err := pgxpool.New(ctx, url)
		if err != nil {
			return nil, nil, fmt.Errorf("--db: %w", err)
		}
		p := postgres.New(pool)
		s, closeStore = p, func() { _ = p.DB().Close(); pool.Close() }
	case strings.HasPrefix(url, "sqlite:"):
		l, err := sqlite.Open(strings.TrimPrefix(url, "sqlite:"), sqlite.WithExisting())
		if err != nil {
			return nil, nil, fmt.Errorf("--db: %w", err)
		}
		s, closeStore = l, func() { _ = l.Close() }
	default:
		return nil, nil, fmt.Errorf("--db %q: want postgres://... or sqlite:<path>", url)
	}
	if _, err := s.Registry(ctx); err != nil {
		closeStore()
		return nil, nil, fmt.Errorf("--db: not a migrated urdr database, or not reachable: %w", err)
	}
	return s, closeStore, nil
}

// loopbackAddress reports whether the address to listen at is on a
// loopback interface alone: localhost or a loopback IP address.
func loopbackAddress(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.IsLoopback()
}

// openBrowser opens the URL in the user's browser, without waiting for it.
func openBrowser(url string) error {
	var open *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		open = exec.Command("open", url)
	case "windows":
		open = exec.Command("rundll32", "url.dll,FileProtocolHandler", url)
	default:
		open = exec.Command("xdg-open", url)
	}
	if err := open.Start(); err != nil {
		return err
	}
	go func() { _ = open.Wait() }()
	return nil
}

// osUser is the name of the user running the command, or nothing.
func osUser() string {
	if u, err := user.Current(); err == nil {
		return u.Username
	}
	return ""
}
