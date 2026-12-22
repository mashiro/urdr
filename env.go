package urdr

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net"
	"os"
	"slices"
	"strings"
	"unicode"

	"github.com/joho/godotenv"
)

// environment is what Run reads from the environment variables.
type environment struct {
	addr, adminAddr, databaseURL string
	options                      []ServeOption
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
		errs = append(errs, errors.New("DATABASE_URL is required; set it in the environment or in .env in the working directory; one set to nothing there or in .env.local hides the one in .env"))
	}
	if origins := os.Getenv("CORS_ORIGINS"); origins != "" {
		cors, err := corsOrigins(origins)
		if err != nil {
			errs = append(errs, err)
		} else {
			env.options = append(env.options, cors)
		}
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

func corsOrigins(s string) (opt ServeOption, err error) {
	origins := strings.Split(s, ",")
	for i, o := range origins {
		origins[i] = strings.TrimSpace(o)
	}
	if mixesEvery(origins) {
		return nil, errors.New("CORS_ORIGINS: use * alone")
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("CORS_ORIGINS: %v", r)
		}
	}()
	return CORS(origins...), nil
}

// envFiles returns the .env files to read, the first to set a variable
// winning: the order godotenv's documentation gives. Tests leave .env.local
// out, so that they run the same for everyone.
func envFiles(env string) []string {
	env = cmp.Or(env, "development")
	if env == "test" {
		return []string{".env.test.local", ".env.test", ".env"}
	}
	return []string{".env." + env + ".local", ".env.local", ".env." + env, ".env"}
}

// loadDotEnv sets the variables of the .env files in the working directory
// that the environment does not have. One set to nothing counts as set. It
// sets none if a file is malformed.
func loadDotEnv() error {
	vars := map[string]string{}
	for _, name := range envFiles(os.Getenv("APP_ENV")) {
		file, err := readEnvFile(name)
		if err != nil {
			return err
		}
		for key, value := range file {
			if _, ok := vars[key]; !ok {
				vars[key] = value
			}
		}
	}
	for key, value := range vars {
		if _, ok := os.LookupEnv(key); ok {
			continue
		}
		if err := os.Setenv(key, value); err != nil {
			return fmt.Errorf("%s in the .env files: %w", key, err)
		}
	}
	return nil
}

// readEnvFile returns the variables of a .env file, none if it is missing.
func readEnvFile(name string) (map[string]string, error) {
	text, err := os.ReadFile(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	text = bytes.TrimPrefix(text, []byte("\ufeff")) // some editors write a byte order mark
	vars, err := godotenv.UnmarshalBytes(text)
	// godotenv quotes the text in its errors, which may be a secret.
	if err != nil || slices.ContainsFunc(slices.Collect(maps.Keys(vars)), badName) {
		return nil, fmt.Errorf("%s: malformed; expected lines of KEY=value", name)
	}
	return vars, nil
}

// badName reports whether godotenv took name from a malformed line: it is
// empty for a line without =, and may have a space in it.
func badName(name string) bool {
	return name == "" || strings.ContainsFunc(name, unicode.IsSpace)
}
