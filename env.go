package urdr

import (
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"slices"
	"strings"

	"github.com/joho/godotenv"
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
// that the environment does not have. One set to nothing counts as set.
func loadDotEnv() error {
	for _, name := range envFiles(os.Getenv("APP_ENV")) {
		if err := loadEnvFile(name); err != nil {
			return err
		}
	}
	return nil
}

// loadEnvFile does what loadDotEnv does for one file. A missing one is fine.
func loadEnvFile(name string) error {
	text, err := os.ReadFile(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	vars, err := godotenv.UnmarshalBytes(text)
	// godotenv gives a line without = an empty name, and quotes the text in
	// its errors, which may be a secret.
	if _, unnamed := vars[""]; err != nil || unnamed {
		return fmt.Errorf("%s: malformed; expected lines of KEY=value", name)
	}
	for key, value := range vars {
		if _, ok := os.LookupEnv(key); ok {
			continue
		}
		if err := os.Setenv(key, value); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}
