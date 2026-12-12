package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/mashiro/urdr/routing"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// bucketKeys contains one stream ID for each bucket, in bucket order.
// The first two bytes of SHA-256, big endian, modulo 12 select the bucket.
var bucketKeys = []string{"11", "15", "40", "2", "0", "5", "6", "3", "9", "18", "1", "17"}

func TestCellDiscovery(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	join := func(s *postgres.Store, name, url string) *postgres.Cell {
		c, err := postgres.JoinCell(ctx, dir, s, postgres.CellConfig{Buckets: 12, Domain: "carts", StreamType: "cart", Name: name, Endpoint: url})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		return c
	}
	gone := keyedAppend("19", 0, "deleted", "old")
	if _, err := a.Append(ctx, gone, nil); err != nil {
		t.Fatal(err)
	}
	if err := a.Delete(ctx, gone.Writes[0].Stream, nil); err != nil {
		t.Fatal(err)
	}
	noop := keyedAppend("13", 0, "noop")
	if _, err := a.Append(ctx, noop, nil); err != nil {
		t.Fatal(err)
	}
	first := join(a, "a", "https://a")
	router := routing.Discover(first, func(endpoint string) string { return endpoint })
	// IDs 0 and 10 share bucket 4 and must move together.
	for _, k := range []string{"0", "10", "2", "1", "3", "6"} {
		if got, err := router.Resolve(ctx, k); err != nil || got != "https://a" {
			t.Fatal(got, err)
		}
		if _, err := a.Append(ctx, keyedAppend(k, 0, k, "item"), nil); err != nil {
			t.Fatal(err)
		}
	}
	second := join(b, "b", "https://b")
	if err := second.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	assertOwners(t, dir, 2, 6)
	if _, err := b.Append(ctx, keyedAppend("19", 0, "resurrect", "new"), nil); !errors.Is(err, store.ErrDeleted) {
		t.Fatal(err)
	}
	if _, err := b.Append(ctx, noop, nil); !errors.Is(err, store.ErrDuplicateCommand) {
		t.Fatal(err)
	}
	for _, key := range []string{"0", "10", "2"} {
		if got, err := router.Resolve(ctx, key); err != nil || got != "https://b" {
			t.Fatal(got, err)
		}
		if _, err := a.Append(ctx, keyedAppend(key, 1, "late", "late"), nil); err == nil {
			t.Fatal("unfenced old owner")
		}
		if _, err := b.Append(ctx, keyedAppend(key, 0, key, "item"), nil); !errors.Is(err, store.ErrDuplicateCommand) {
			t.Fatal(err)
		}
		if _, err := b.Append(ctx, keyedAppend(key, 1, "new"+key, "more"), nil); err != nil {
			t.Fatal(err)
		}
	}
	second.Close()
	join(b, "b", "https://new-b")
	if got, err := router.Resolve(ctx, "0"); err != nil || got != "https://new-b" {
		t.Fatal(got, err)
	}
	var n int
	if err := dir.Pool().QueryRow(ctx, "SELECT (SELECT count(*) FROM urdr_transfer_events)+(SELECT count(*) FROM urdr_transfer_commands)+(SELECT count(*) FROM urdr_transfers)").Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}

func TestCellFromYAML(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	database := func() string {
		config := postgrestest.Pool(t).Config()
		u, err := url.Parse(config.ConnString())
		if err != nil {
			t.Fatal(err)
		}
		u.Path = "/" + config.ConnConfig.Database
		return u.String()
	}
	directory := database()
	open := func(name string) *postgres.Cell {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, name) }))
		t.Cleanup(server.Close)
		conf := fmt.Sprintf("directory: %q\ncell:\n  buckets: 12\n  database: %q\n  name: %s\n  endpoint: %s\n", directory, database(), name, server.URL)
		c, err := postgres.OpenCell(ctx, "carts", "cart", strings.NewReader(conf))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		return c
	}
	a := open("a")
	r := routing.Discover(a, func(endpoint string) string { return endpoint })
	call := routing.Bind(r, func(key string) string { return key }, func(endpoint string, ctx context.Context, key string) (string, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/"+key, nil)
		if err != nil {
			return "", err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return "", err
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		return string(body), err
	})
	for _, k := range []string{"one", "two"} {
		if name, err := call(ctx, k); err != nil || name != "a" {
			t.Fatal(name, err)
		}
		if _, err := a.Store().Append(ctx, keyedAppend(k, 0, k, "add"), nil); err != nil {
			t.Fatal(err)
		}
	}
	b := open("b")
	if err := b.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	if name, err := call(ctx, "two"); err != nil || name != "b" {
		t.Fatal(name, err)
	}
	for i := range 40 {
		k := fmt.Sprintf("new-%d", i)
		name, err := call(ctx, k)
		if err != nil {
			t.Fatal(err)
		}
		if name == "b" {
			if _, err := b.Store().Append(ctx, keyedAppend(k, 0, k, "added"), nil); err != nil {
				t.Fatal(err)
			}
			return
		}
	}
	t.Fatal("new keys never reached the remote cell")
}

func TestCellRecoveryAfterStaging(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	join := func(name string, s *postgres.Store) *postgres.Cell {
		c, err := postgres.JoinCell(ctx, dir, s, postgres.CellConfig{Buckets: 12, Domain: "carts", StreamType: "cart", Name: name, Endpoint: "https://" + name})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		return c
	}
	first := join("a", a)
	for _, key := range []string{bucketKeys[0], bucketKeys[11]} {
		if _, _, err := first.ResolveEndpoint(ctx, key); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Append(ctx, keyedAppend(key, 0, key, "added"), nil); err != nil {
			t.Fatal(err)
		}
	}
	// Fail the directory update after the receiving database commits.
	if _, err := dir.Pool().Exec(ctx, `CREATE FUNCTION stop_activation() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'interrupted handoff'; END $$;
 CREATE TRIGGER interrupt BEFORE UPDATE ON urdr_routes FOR EACH ROW WHEN (NEW.phase='activate') EXECUTE FUNCTION stop_activation()`); err != nil {
		t.Fatal(err)
	}
	second := join("b", b)
	for {
		// Take the donor offline only after all six exports reach the receiver.
		var staged bool
		if err := b.Pool().QueryRow(ctx, `SELECT count(*)=6 FROM urdr_partitions WHERE state='staged'`).Scan(&staged); err != nil {
			t.Fatal(err)
		}
		if staged {
			break
		}
	}
	first.Close()
	second.Close()
	for _, s := range []*postgres.Store{a, b} {
		if _, err := s.Append(ctx, keyedAppend(bucketKeys[0], 1, "late", "added"), nil); err == nil {
			t.Fatal("accepted command during handoff")
		}
	}
	if _, err := dir.Pool().Exec(ctx, "DROP TRIGGER interrupt ON urdr_routes"); err != nil {
		t.Fatal(err)
	}
	restored := join("b", b)
	if err := restored.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	if name, _, err := restored.ResolveEndpoint(ctx, bucketKeys[0]); err != nil || name != "b" {
		t.Fatal(name, err)
	}
	if name, _, err := restored.ResolveEndpoint(ctx, bucketKeys[11]); err != nil || name != "a" {
		t.Fatal("offline owner reassigned", name, err)
	}
	if _, err := b.Append(ctx, keyedAppend(bucketKeys[0], 1, "next", "more"), nil); err != nil {
		t.Fatal(err)
	}
	origin, _ := a.Source(ctx)
	outcome, ok, err := b.Outcome(ctx, bucketKeys[0], 0)
	if !ok || err != nil {
		t.Fatal(ok, err)
	}
	if _, err := store.LocalPosition(origin, outcome.Token); err != nil {
		t.Fatal(err)
	}
}

func TestCellRejectsInvalidConfig(t *testing.T) {
	t.Parallel()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	ctx := t.Context()
	cfg := postgres.CellConfig{Buckets: 12, Domain: "carts", StreamType: "cart", Name: "a", Endpoint: "https://a"}
	first, err := postgres.JoinCell(ctx, dir, a, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if other, err := postgres.JoinCell(ctx, dir, b, cfg); err == nil {
		other.Close()
		t.Fatal("changed database identity")
	}
	for _, n := range []int{-1, 24, 65537} {
		changed := cfg
		changed.Buckets = n
		if other, err := postgres.JoinCell(ctx, dir, a, changed); err == nil {
			other.Close()
			t.Fatal("accepted changed bucket count", n)
		}
	}
	for _, url := range []string{"", "postgres://db", "https://user:secret@example.org", "https://a?secret=1"} {
		cfg.Endpoint = url
		if other, err := postgres.JoinCell(ctx, dir, a, cfg); err == nil {
			other.Close()
			t.Fatal("accepted invalid endpoint")
		}
	}
	if _, err := postgres.OpenPartitions(ctx, dir, "carts", "cart", map[string]*postgres.Store{"a": a}); err == nil {
		t.Fatal("allowed mixed coordination modes")
	}
}

func TestCellLocalRouteSurvivesDirectoryOutage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir, a := postgrestest.Open(t), postgrestest.Open(t)
	c, err := postgres.JoinCell(ctx, dir, a, postgres.CellConfig{Buckets: 12, Domain: "carts", StreamType: "cart", Name: "a", Endpoint: "https://a"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, _, err := c.ResolveEndpoint(ctx, "one"); err != nil {
		t.Fatal(err)
	}
	dir.Close()
	if name, endpoint, err := c.ResolveEndpoint(ctx, "one"); err != nil || name != "a" || endpoint != "https://a" {
		t.Fatal(name, endpoint, err)
	}
	if _, _, err := c.ResolveEndpoint(ctx, "new"); err != nil {
		t.Fatal(err)
	}
}

func TestCellConcurrentExpansion(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir := postgrestest.Open(t)
	open := func(name string, s *postgres.Store) *postgres.Cell {
		c, err := postgres.JoinCell(ctx, dir, s, postgres.CellConfig{Buckets: 12, Domain: "carts", StreamType: "cart", Name: name, Endpoint: "https://" + name})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		return c
	}
	a := postgrestest.Open(t)
	first := open("a", a)
	for _, k := range bucketKeys {
		if _, _, err := first.ResolveEndpoint(ctx, k); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Append(ctx, keyedAppend(k, 0, k, "added"), nil); err != nil {
			t.Fatal(err)
		}
	}
	first.Close()
	b, c := postgrestest.Open(t), postgrestest.Open(t)
	toB, toC := open("b", b), open("c", c)
	open("b", b)
	open("a", a)
	open("a", a)
	for _, target := range []*postgres.Cell{toB, toC} {
		if err := target.WaitRebalanced(ctx); err != nil {
			t.Fatal(err)
		}
	}
	assertOwners(t, dir, 3, 4)
}

// A founder can lose the local commit after the directory has registered
// the cell. Retrying must recover the same assignments and existing streams.
func TestCellRetryFounderEnrollment(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir, local := postgrestest.Open(t), postgrestest.Open(t)
	cfg := postgres.CellConfig{Domain: "carts", StreamType: "cart", Name: "a", Endpoint: "https://a", Buckets: 12}
	if _, err := local.Append(ctx, keyedAppend("cart", 0, "create", "added"), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := local.Pool().Exec(ctx, `CREATE FUNCTION interrupt_enrollment() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'interrupted enrollment'; END $$;
 CREATE TRIGGER interrupt BEFORE INSERT ON urdr_meta FOR EACH ROW WHEN (NEW.key='partition_cell') EXECUTE FUNCTION interrupt_enrollment()`); err != nil {
		t.Fatal(err)
	}
	if c, err := postgres.JoinCell(ctx, dir, local, cfg); err == nil {
		c.Close()
		t.Fatal("enrollment unexpectedly committed")
	}
	assertOwners(t, dir, 1, cfg.Buckets)
	if _, err := local.Pool().Exec(ctx, "DROP TRIGGER interrupt ON urdr_meta"); err != nil {
		t.Fatal(err)
	}
	c, err := postgres.JoinCell(ctx, dir, local, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if owner, _, err := c.ResolveEndpoint(ctx, "cart"); err != nil || owner != "a" {
		t.Fatal(owner, err)
	}
	if _, err := local.Append(ctx, keyedAppend("cart", 1, "update", "changed"), nil); err != nil {
		t.Fatal(err)
	}
	assertOwners(t, dir, 1, cfg.Buckets)
}
