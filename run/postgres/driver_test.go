package postgres

import (
	"net/url"
	"testing"
)

func TestPoolSize(t *testing.T) {
	d := Driver{MaxConns: 20}
	for raw, want := range map[string]int32{
		"postgres://localhost/pool_max_conns":        20,
		"postgresql://localhost/db?pool_max_conns=7": 7,
	} {
		u, _ := url.Parse(raw)
		cfg, err := d.poolConfig(u)
		if err != nil || cfg.MaxConns != want {
			t.Fatal(raw, cfg, err)
		}
	}
}

func TestInvalidPoolSettings(t *testing.T) {
	for _, raw := range []string{"postgres://localhost/db?pool_max_conns=bad", "postgres://localhost/db?pool_max_conns=%xx", "postgres://localhost/db#other"} {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := (Driver{}).ParseURL(u); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}
