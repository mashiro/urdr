package urdr

import (
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"regexp"
	"slices"
	"strings"
)

// environment is what Run reads from the environment variables.
type environment struct {
	addr, adminAddr, databaseURL string
	options                      []ServeOption
}

func readEnv(cfg Config) (environment, error) {
	env := environment{
		addr:        cmp.Or(os.Getenv("ADDR"), ":8080"),
		adminAddr:   cmp.Or(os.Getenv("ADMIN_ADDR"), "127.0.0.1:9090"),
		databaseURL: os.Getenv("DATABASE_URL"),
	}
	var errs []error
	if _, _, err := net.SplitHostPort(env.addr); err != nil {
		errs = append(errs, fmt.Errorf("ADDR: %w", err))
	}
	if _, _, err := net.SplitHostPort(env.adminAddr); err != nil {
		errs = append(errs, fmt.Errorf("ADMIN_ADDR: %w", err))
	}
	if cfg.App == nil {
		errs = append(errs, errors.New("urdr: Config without App"))
	}
	if cfg.Open == nil {
		errs = append(errs, errors.New("urdr: Config without Open"))
	}
	if env.databaseURL == "" {
		errs = append(errs, errors.New("DATABASE_URL is required; set it in the environment or in .env in the working directory"))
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

func corsOrigins(s string) (opt ServeOption, err error) {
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
	return CORS(origins...), nil
}

// loadDotEnv sets the variables of .env in the working directory that the
// environment does not have. One set to nothing counts as set. A missing
// file is fine.
func loadDotEnv() error {
	text, err := os.ReadFile(".env")
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	vars, err := parseEnv(string(text))
	if err != nil {
		return fmt.Errorf(".env: %w", err)
	}
	for key, value := range vars {
		if _, ok := os.LookupEnv(key); ok {
			continue
		}
		if err := os.Setenv(key, value); err != nil {
			return fmt.Errorf(".env: %w", err)
		}
	}
	return nil
}

var envKey = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// parseEnv parses lines of KEY=value. A # begins a comment at the start of
// a line or after a space. Quotes, single or double, keep spaces and #.
// Nothing is expanded or unescaped, so a URL or password is written as it
// is. Errors name the line but never its text, which may be a secret.
func parseEnv(text string) (map[string]string, error) {
	vars := map[string]string{}
	n := 0
	for line := range strings.Lines(strings.TrimPrefix(text, "\ufeff")) {
		n++
		line = strings.TrimSpace(line)
		if line == "" || line[0] == '#' {
			continue
		}
		key, value, ok := strings.Cut(strings.TrimPrefix(line, "export "), "=")
		key = strings.TrimSpace(key)
		if !ok || !envKey.MatchString(key) || strings.Contains(value, "\x00") {
			return nil, fmt.Errorf("line %d: expected KEY=value", n)
		}
		value, ok = envValue(value)
		if !ok {
			return nil, fmt.Errorf("line %d: %s has an unclosed quote or text after it", n, key)
		}
		vars[key] = value
	}
	return vars, nil
}

// envValue removes a value's quotes and trailing comment.
func envValue(s string) (string, bool) {
	trimmed := strings.TrimSpace(s)
	if trimmed != "" && (trimmed[0] == '"' || trimmed[0] == '\'') {
		value, rest, ok := strings.Cut(trimmed[1:], trimmed[:1])
		rest = strings.TrimSpace(rest)
		return value, ok && (rest == "" || rest[0] == '#')
	}
	for i := 1; i < len(s); i++ {
		if s[i] == '#' && (s[i-1] == ' ' || s[i-1] == '\t') {
			s = s[:i]
			break
		}
	}
	return strings.TrimSpace(s), true
}
