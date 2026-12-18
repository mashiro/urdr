//go:build fdb

package main

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mashiro/urdr/internal/fdbcell"
	"github.com/mashiro/urdr/store"
)

type monitor interface {
	Progress(string) (uint64, uint64, error)
	Placement([]fdbcell.Sample) (int, map[string]map[string]int, error)
	Audit(context.Context) error
}

func openMonitor() (monitor, error) {
	return fdbcell.Open(clusterFile, "shop", "shop-1", shards, "cart")
}

func sysProgress(g monitor, start time.Time) (ackSample, error) {
	n, a, err := g.Progress(projectionName)
	now := time.Now()
	fmt.Println("PROGRESS ms committed/acked/backlog", now.UnixMilli(), [3]uint64{n, a, n - a}, err)
	return ackSample{At: now.Sub(start), Committed: n, Acked: a}, err
}

func placement(t *testing.T, g monitor, slots []sysSlot) bool {
	var samples []fdbcell.Sample
	for i := 0; i < len(slots); i += max(1, len(slots)/128) {
		if s := slots[i]; s.token != "" {
			samples = append(samples, fdbcell.Sample{Ref: store.StreamRef{Type: "cart", ID: s.id}, CommandID: "app/once", Position: s.token})
		}
	}
	n, owners, err := g.Placement(samples)
	if err != nil {
		t.Log(err)
		return false
	}
	fmt.Println("BOUNDARIES", n)
	emitStage("PLACEMENT", owners)
	return capacityOwners(os.Getenv("SYSTEM_STORAGE"), n, owners)
}

func seed(t *testing.T, g monitor, db *pgxpool.Pool, slots []sysSlot) {
	t.Helper()
	c := client(t)
	app, _ := observer(c, db)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); app.Run(ctx) }()
	defer func() { cancel(); <-done }()
	cmd := cartCommand(c)
	var workers sync.WaitGroup
	for worker := range 64 {
		workers.Go(func() {
			for i := worker; i < len(slots); i += 64 {
				token, err := add(ctx, cmd, slots[i].id)
				slots[i].token = token
				if err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	workers.Wait()
	if t.Failed() {
		t.FailNow()
	}
	deadline := time.Now().Add(90 * time.Second)
	for {
		n, a, err := g.Progress(projectionName)
		if err != nil || n != uint64(len(slots)) || time.Now().After(deadline) {
			t.Fatal("seed progress", n, a, err)
		}
		if n == a {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func capacitySeed(t *testing.T, g monitor, db *pgxpool.Pool) []sysSlot {
	slots := make([]sysSlot, seedCount)
	for i := range slots {
		slots[i].id = capacityID(i)
	}
	if os.Getenv("ROLE") == "seed" {
		seed(t, g, db, slots)
		auditReceipts(t, g, db, slots)
	} else {
		for id, token := range receipts(t, db) {
			i := capacityIndex(id)
			if i < 0 || i >= seedCount {
				t.Fatal("unexpected seed", id)
			}
			slots[i].token = token
		}
		for _, s := range slots {
			if s.token == "" {
				t.Fatal("missing seed", s.id)
			}
		}
	}
	return slots
}

func receipts(t *testing.T, db *pgxpool.Pool) map[string]string {
	rows, err := db.Query(t.Context(), "SELECT cart,position,units FROM receipts")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := map[string]string{}
	for rows.Next() {
		var id, token string
		var units int
		if err := rows.Scan(&id, &token, &units); err != nil || units != 2 || token == "" {
			t.Fatal("bad receipt", id, units, err)
		}
		got[id] = token
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return got
}

type totals struct{ Confirmed, Lost, Invalid, MissingAfterError, Unconfirmed int }

func auditReceipts(t *testing.T, g monitor, db *pgxpool.Pool, slots []sysSlot) totals {
	if err := g.Audit(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := receipts(t, db)
	fmt.Println("AUDITED receipts", len(got), "units", 2*len(got))
	var d totals
	for _, s := range slots {
		token, ok := got[s.id]
		delete(got, s.id)
		switch {
		case s.token != "":
			d.Confirmed++
			if !ok {
				d.Lost++
			} else if token != s.token {
				d.Invalid++
			}
		case s.err != "":
			if ok {
				d.Unconfirmed++
			} else {
				d.MissingAfterError++
			}
		case ok:
			d.Invalid++
		}
	}
	d.Invalid += len(got)
	if d.Invalid+d.Lost != 0 {
		t.Fatal("audit mismatch", d)
	}
	return d
}
