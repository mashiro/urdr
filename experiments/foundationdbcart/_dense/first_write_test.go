//go:build densesystem && firstwrite

package main

import (
	"context"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr/experiments/foundationdbcart/_probe/optin"
)

func TestStampedFirstWrite(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	a, _ := pair(t, 64)
	g := &readCounts{gateway: a}
	srv := httptest.NewServer(handler(g))
	defer srv.Close()
	cmd := command(srv.URL)
	ctx := context.WithValue(t.Context(), optin.Add{}, cmd)
	check := func(l, h, c int32) {
		t.Helper()
		got := [3]int32{g.lookups.Swap(0), g.histories.Swap(0), g.commits.Swap(0)}
		if got != [3]int32{l, h, c} {
			t.Errorf("lookup/history/commit got %v want %d/%d/%d", got, l, h, c)
		}
	}
	first, err := cmd.Execute(ctx, item("cart", "first", "sku"))
	if err != nil || first.Token == "" || first.Version != 1 || first.State != 2 {
		t.Fatal(first, err)
	}
	check(0, 0, 1)
	next, err := cmd.Execute(ctx, item("cart", "second", "sku"))
	if err != nil || next.State != 4 || next.Version != 2 {
		t.Fatal(next, err)
	}
	check(1, 0, 2)
	replay, err := cmd.Execute(ctx, item("cart", "first", "sku"))
	if err != nil || replay.Token != first.Token || replay.Version != 1 || replay.State != 2 {
		t.Fatal(replay, err)
	}
	check(0, 1, 1)
	if _, err := cmd.Execute(ctx, item("cart", "first", "changed")); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	check(0, 0, 1)
	g.lose.Store(true)
	lost, err := cmd.Execute(ctx, item("lost", "once", "sku"))
	if err != nil || lost.Version != 1 || lost.State != 2 || lost.Token == "" {
		t.Fatal(lost, err)
	}
	check(1, 1, 1)
	if _, err := command(srv.URL).Execute(ctx, item("plain", "first", "sku")); err != nil {
		t.Fatal(err)
	}
	check(1, 0, 1)
}

func TestStampedFirstWriteRace(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	a, b := pair(t, 64)
	one, two := httptest.NewServer(handler(a)), httptest.NewServer(handler(b))
	defer one.Close()
	defer two.Close()
	for _, same := range []bool{false, true} {
		id := "distinct"
		if same {
			id = "same"
		}
		type result struct {
			token   string
			version uint64
			state   cart
			err     error
		}
		results := make(chan result, 2)
		start := make(chan struct{})
		for _, url := range []string{one.URL, two.URL} {
			go func() {
				cmd := command(url)
				ctx := context.WithValue(t.Context(), optin.Add{}, cmd)
				key := url
				if same {
					key = "same"
				}
				<-start
				r, e := cmd.Execute(ctx, item(id, key, "sku"))
				results <- result{r.Token, r.Version, r.State, e}
			}()
		}
		close(start)
		x, y := <-results, <-results
		if x.err != nil || y.err != nil || x.token == "" || y.token == "" || x.state != cart(2*x.version) || y.state != cart(2*y.version) {
			t.Fatal(x, y)
		}
		if same {
			if x.version != 1 || x.token != y.token {
				t.Fatal(x, y)
			}
		} else if x.version+y.version != 3 || x.token == y.token {
			t.Fatal(x, y)
		}
	}
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
}

// TestStampedStaleRejection checks that a speculative rejection is
// discarded and that replay retains the original decision after a write.
func TestStampedStaleRejection(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	a, _ := pair(t, 64)
	srv := httptest.NewServer(handler(a))
	defer srv.Close()
	cmd := command(srv.URL)
	ctx := context.WithValue(t.Context(), optin.Add{}, cmd)
	for _, key := range []string{"before", "after"} {
		if _, err := cmd.Execute(ctx, item("cart", key, "sku")); err != nil {
			t.Fatal(err)
		}
		_, err := cmd.Execute(ctx, item("cart", "denied", "reject"))
		if connect.CodeOf(err) != connect.CodeFailedPrecondition || err.Error() != "failed_precondition: 2" {
			t.Fatal(key, err)
		}
	}
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
}
