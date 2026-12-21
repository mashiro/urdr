package run

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"slices"
	"strings"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/cellatomic"
)

type environment struct {
	addr, adminAddr string
	open            OpenCell
	options         []urdr.ServeOption
}

func readEnv(cfg Config) (environment, error) {
	env := environment{
		addr:      cmp.Or(os.Getenv("ADDR"), ":8080"),
		adminAddr: cmp.Or(os.Getenv("ADMIN_ADDR"), "127.0.0.1:9090"),
	}
	raw := cmp.Or(os.Getenv("DATABASE_URL"), cfg.DefaultURL)
	users := os.Getenv("USERS")
	origins := os.Getenv("CORS_ORIGINS")
	var errs []error
	if _, _, err := net.SplitHostPort(env.addr); err != nil {
		errs = append(errs, fmt.Errorf("ADDR: %w", err))
	}
	if cfg.App == nil {
		errs = append(errs, errors.New("run: missing App"))
	}
	types := slices.Sorted(slices.Values(cfg.StreamTypes))
	if len(types) == 0 || len(slices.Compact(types)) != len(types) || slices.ContainsFunc(types, func(t string) bool { return !cellatomic.ValidName(t) }) {
		errs = append(errs, errors.New("run: StreamTypes must list valid, distinct stream types"))
	}
	open, err := selectDriver(raw, cfg.Drivers)
	if err != nil {
		errs = append(errs, fmt.Errorf("DATABASE_URL: %w", err))
	}
	env.open = open
	if cfg.Authenticate != nil {
		tokens, err := parseUsers(users)
		if err != nil {
			errs = append(errs, err)
		} else {
			env.options = append(env.options, urdr.Middleware(cfg.Authenticate(tokens)))
		}
	}
	if cfg.CORS && origins != "" {
		cors, err := corsOrigins(origins)
		if err != nil {
			errs = append(errs, err)
		} else {
			env.options = append(env.options, cors)
		}
	}
	return env, errors.Join(errs...)
}

// IfOTLP enables start only when OTEL_EXPORTER_OTLP_ENDPOINT is set.
func IfOTLP(start Telemetry) Telemetry {
	return func(ctx context.Context) (urdr.Option, func(context.Context) error, error) {
		if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" {
			return nil, nil, nil
		}
		return start(ctx)
	}
}

func selectDriver(raw string, drivers []Driver) (OpenCell, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || !strings.HasPrefix(raw, u.Scheme+"://") {
		return nil, errors.New("expected a database URL such as postgres://host/db")
	}
	var selected Driver
	for _, driver := range drivers {
		if slices.Contains(driver.Schemes(), u.Scheme) {
			if selected != nil {
				return nil, fmt.Errorf("multiple drivers for %q", u.Scheme)
			}
			selected = driver
		}
	}
	if selected != nil {
		return selected.ParseURL(u)
	}
	switch u.Scheme {
	case "postgres", "postgresql":
		return nil, errors.New("add postgres.Driver{} from github.com/mashiro/urdr/run/postgres to Drivers")
	case "fdb":
		return nil, errors.New("add foundationdb.Driver{} from github.com/mashiro/urdr/run/foundationdb to Drivers")
	}
	return nil, fmt.Errorf("add a run.Driver for scheme %q to Drivers", u.Scheme)
}

func parseUsers(s string) (map[string]string, error) {
	users := map[string]string{}
	tokens := map[string]bool{}
	for pair := range strings.SplitSeq(s, ",") {
		user, token, ok := strings.Cut(strings.TrimSpace(pair), ":")
		if !ok || user == "" || token == "" {
			return nil, errors.New("set USERS to comma-separated user:token pairs")
		}
		if users[user] != "" || tokens[token] {
			return nil, errors.New("USERS: a user or token appears twice")
		}
		users[user] = token
		tokens[token] = true
	}
	return users, nil
}

func corsOrigins(s string) (opt urdr.ServeOption, err error) {
	origins := strings.Split(s, ",")
	for i, o := range origins {
		origins[i] = strings.TrimSpace(o)
	}
	if len(origins) > 1 && slices.Contains(origins, "*") {
		return nil, errors.New("CORS_ORIGINS: use * alone")
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("CORS_ORIGINS: %v", r)
		}
	}()
	return urdr.CORS(origins...), nil
}
