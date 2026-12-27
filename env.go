package urdr

import (
	"cmp"
	"errors"
	"fmt"
	"net"
	"os"
)

// environment is what Run reads from the environment variables.
type environment struct {
	addr, adminAddr, databaseURL string
}

func readEnv(cfg Config) (environment, error) {
	env := environment{
		addr:        cmp.Or(os.Getenv("ADDR"), "127.0.0.1:8080"),
		adminAddr:   cmp.Or(os.Getenv("ADMIN_ADDR"), "127.0.0.1:9090"),
		databaseURL: os.Getenv("DATABASE_URL"),
	}
	var errs []error
	if err := checkAddr(env.addr); err != nil {
		errs = append(errs, fmt.Errorf("ADDR: %w", err))
	}
	if err := checkAddr(env.adminAddr); err != nil {
		errs = append(errs, fmt.Errorf("ADMIN_ADDR: %w", err))
	}
	if cfg.App == nil {
		errs = append(errs, errors.New("urdr: Config without App"))
	}
	if cfg.Open == nil {
		errs = append(errs, errors.New("urdr: Config without Open"))
	}
	if env.databaseURL == "" {
		errs = append(errs, errors.New("DATABASE_URL is required"))
	}
	return env, errors.Join(errs...)
}

// checkAddr returns why addr is not one to listen on, as far as can be told
// without listening.
func checkAddr(addr string) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	if port == "" { // Listen would pick any
		return fmt.Errorf("address %s: missing port", addr)
	}
	_, err = net.LookupPort("tcp", port)
	return err
}
