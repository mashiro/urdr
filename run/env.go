package run

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"strings"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/cellatomic"
)

type environment struct {
	addr, adminAddr string
	databaseURL     string
	options         []urdr.ServeOption
}

func readEnv(cfg Config) (environment, error) {
	env := environment{
		addr:        cmp.Or(os.Getenv("ADDR"), ":8080"),
		adminAddr:   cmp.Or(os.Getenv("ADMIN_ADDR"), "127.0.0.1:9090"),
		databaseURL: cmp.Or(os.Getenv("DATABASE_URL"), cfg.DefaultURL),
	}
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
	if cfg.Open == nil {
		errs = append(errs, errors.New("run: missing Open"))
	}
	if env.databaseURL == "" {
		errs = append(errs, errors.New("DATABASE_URL is required"))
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
