package postgres

import (
	"strings"
	"testing"
)

func TestPoolSize(t *testing.T) {
	d := Driver{MaxConns: 20}
	for raw, want := range map[string]int32{
		"postgres://localhost/pool_max_conns":        20,
		"postgresql://localhost/db?pool_max_conns=7": 7,
	} {
		cfg, err := d.poolConfig(raw)
		if err != nil || cfg.MaxConns != want {
			t.Fatal(raw, cfg, err)
		}
	}
}

func TestInvalidPoolSettings(t *testing.T) {
	for _, raw := range []string{"postgres://localhost/db?pool_max_conns=bad", "postgres://localhost/db?pool_max_conns=%xx", "postgres://localhost/db#other"} {
		if _, err := Open(t.Context(), raw, []string{"task"}); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}

func TestWrongScheme(t *testing.T) {
	for _, raw := range []string{"fdb://tasks?source=secret&shards=2", "mysql://secret@host/db", "postgres:localhost", "fdb:tasks", ""} {
		cell, err := Open(t.Context(), raw, []string{"task"})
		if cell != nil || err == nil || !strings.Contains(err.Error(), "postgres://") || strings.Contains(err.Error(), "secret") {
			t.Errorf("unexpected result: %v, %v", cell, err)
		}
	}
}
