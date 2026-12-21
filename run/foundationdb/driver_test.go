package foundationdb

import (
	"context"
	"strings"
	"testing"
)

func TestBinding(t *testing.T) {
	for _, raw := range []string{
		"fdb://tasks?cluster_file=a", "fdb://tasks?source=id", "fdb://tasks?shards=2",
		"fdb://tasks?source=id&shards=0", "fdb://tasks?source=id&shards=257",
		"fdb://tasks?source=id&shards=2&shards=3", "fdb://tasks?source=id&shards=2&cluster_flie=x",
		"fdb://tasks:45?source=id&shards=2", "fdb://user@tasks?source=id&shards=2",
		"fdb://tasks/foo?source=id&shards=2", "fdb://tasks?source=id&shards=2#other",
		"fdb://?source=id&shards=2", "fdb://tasks?source=id&shards=2&cluster_file=%xx",
	} {
		if _, err := Open(t.Context(), raw, []string{"task"}); err == nil {
			t.Error(raw)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if cell, err := Open(ctx, "fdb://tasks?cluster_file=%2Ftmp%2Ftest.cluster&source=id&shards=2", []string{"task"}); err != context.Canceled || cell != nil {
		t.Fatal(err)
	}
}

func TestUnknownSettingIsNamed(t *testing.T) {
	_, err := Open(t.Context(), "fdb://tasks?source=id&shard=2", []string{"task"})
	if err == nil || !strings.Contains(err.Error(), `"shard"`) {
		t.Fatal(err)
	}
}

func TestWrongScheme(t *testing.T) {
	for _, raw := range []string{"postgres://user:secret@host/db", "mysql://secret@host/db", "postgres:localhost", "fdb:tasks", ""} {
		cell, err := Open(t.Context(), raw, []string{"task"})
		if cell != nil || err == nil || !strings.Contains(err.Error(), "fdb://") || strings.Contains(err.Error(), "secret") {
			t.Errorf("unexpected result: %v, %v", cell, err)
		}
	}
}
