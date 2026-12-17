//go:build densesystem

package main

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

type countedScans struct {
	fdb.Transactor
	reads int
}

func (db *countedScans) ReadTransact(fn func(fdb.ReadTransaction) (any, error)) (any, error) {
	db.reads++
	return db.Transactor.ReadTransact(fn)
}

// TestAuditComparison compares full passes after the subscriber drains.
// Use only on the disposable trial DB after stopping the periodic auditor.
func TestAuditComparison(t *testing.T) {
	if os.Getenv("ROLE") != "audit-compare" {
		t.Skip()
	}
	g, e := open("shop", "cart", "shop-1", 64)
	if e != nil {
		t.Fatal(e)
	}
	before, e := sysProgress(g, time.Now())
	if e != nil || before.Committed == 0 || before.Acked != before.Committed || !g.rangeAudit {
		t.Fatal(before, e)
	}
	db := &countedScans{Transactor: g.db}
	g.db = db
	for _, reuse := range []bool{false, true, true, false} {
		g.shardRead = reuse
		db.reads = 0
		start := time.Now()
		if e := g.auditLog(); e != nil {
			t.Fatal(e)
		}
		fmt.Println("SCAN", reuse, db.reads, time.Since(start).Microseconds())
	}
	after, e := sysProgress(g, time.Now())
	if e != nil || after.Committed != before.Committed || after.Acked != before.Acked {
		t.Fatal(before, after, e)
	}
}
