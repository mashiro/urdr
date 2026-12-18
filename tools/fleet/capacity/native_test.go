//go:build fdb

package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr/internal/fdbcell"
	"github.com/mashiro/urdr/store"
)

// TestNativeCapacity exercises real commits, receipt delivery and both HTTP slots.
func TestNativeCapacity(t *testing.T) {
	if os.Getenv("ROLE") != "native" {
		t.Skip()
	}
	db := systemDB(t)
	schema(t, db)
	g, err := openMonitor()
	if err != nil {
		t.Fatal(err)
	}
	slots := make([]sysSlot, 128)
	for i := range slots {
		slots[i].id = capacityID(i)
	}
	seed(t, g, db, slots[:64])
	// Restart with a new client and the same durable subscriber.
	app, reactor := observer(client(t), db)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	done := make(chan struct{})
	go func() { defer close(done); app.Run(ctx) }()
	defer func() { cancel(); <-done }()
	left := httptest.NewServer(joined(client(t), 0))
	defer left.Close()
	right := httptest.NewServer(joined(client(t), 1))
	defer right.Close()
	h, err := router(left.URL + "," + right.URL)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(h)
	defer server.Close()
	var seen [2]bool
	for i := range slots {
		s := &slots[i]
		resp, err := http.Post(server.URL+"/add/"+s.id, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if s.token == "" {
			s.token = string(b)
			if err := reactor.Await(ctx, s.token); err != nil {
				t.Fatal(err)
			}
		}
		if err != nil || resp.StatusCode != 200 || string(b) != s.token {
			t.Fatal(s.id, string(b), err)
		}
		seen[shard(s.id)%2] = true
	}
	if !seen[0] || !seen[1] {
		t.Fatal(seen)
	}
	if n, a, err := g.Progress(projectionName); err != nil || n != 128 || a != n {
		t.Fatal(n, a, err)
	}
	s := slots[0]
	_, owners, err := g.Placement([]fdbcell.Sample{{Ref: store.StreamRef{Type: "cart", ID: s.id}, CommandID: "app/once", Position: s.token}})
	if err != nil || len(owners) != 3 {
		t.Fatal(owners, err)
	}
	samples := make([]fdbcell.Sample, len(slots))
	for i, s := range slots {
		samples[i] = fdbcell.Sample{Ref: store.StreamRef{Type: "cart", ID: s.id}, CommandID: "app/once", Position: s.token}
	}
	_, teams, err := g.Placement(samples)
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range []string{"head", "history", "outcome"} {
		if len(teams[family]) != 1 || teams[family]["127.0.0.1:4500"] != len(samples) {
			t.Fatal(family, teams)
		}
	}
	t.Logf("verified %v", teams)
	samples[0].CommandID = "app/missing"
	if _, _, err := g.Placement(samples[:1]); err == nil || !strings.Contains(err.Error(), "outcome "+slots[0].id+": missing key") {
		t.Fatalf("expected missing outcome, got %v", err)
	}
	samples[0].CommandID = "app/once"
	samples[0].Position = "invalid"
	if _, _, err := g.Placement(samples[:1]); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("expected invalid position, got %v", err)
	}
	if d := auditReceipts(t, g, db, slots); d.Confirmed != 128 {
		t.Fatal(d)
	}
}
