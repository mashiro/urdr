//go:build denseprofile

package main

import (
	"encoding/json"
	"fmt"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/jackc/pgx/v5"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"sync"
	"testing"
	"time"
)

func TestHistoryEvent(t *testing.T) {
	e := newEvents([]string{"c1"})
	e.add("c1", "once", 123)
	if len(e.rows["c1"]) != 2 {
		t.Fatal(e.rows)
	}
}

type events struct {
	mu      sync.Mutex
	rows    map[string][][]any
	pending sync.Map
}

func newEvents(ids []string) *events {
	e := &events{rows: make(map[string][][]any, len(ids))}
	for i, id := range ids {
		e.rows[id] = [][]any{{"slot", i}}
	}
	return e
}

func (e *events) add(id string, fields ...any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.rows[id] = append(e.rows[id], fields)
}

type attempt struct {
	id            string
	start, submit int64
}

func (e *events) prepare(id string, out *v.CommitDecisionResponse, start int64) {
	e.pending.Store(out, attempt{id, start, time.Now().UnixNano()})
}

func (e *events) commit(out any, err error) {
	now := time.Now().UnixNano()
	r := out.(*v.CommitDecisionResponse)
	value, _ := e.pending.LoadAndDelete(r)
	a := value.(attempt)
	code := 0
	if err != nil {
		code = err.(fdb.Error).Code
	}
	e.add(a.id, "tx", a.start, a.submit, now, code, r.GetToken())
}

func (e *events) dump(t *testing.T) {
	b, err := json.Marshal(e.rows)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println("EVENTS", string(b))
}

// idleStats snapshots cumulative I/O by backend type and maintenance counts.
func idleStats(t *testing.T, c *pgx.Conn, stage string) {
	var data string
	err := c.QueryRow(t.Context(), `SELECT json_build_object(
 'io',(select json_object_agg(backend_type, counts) from
 (select backend_type,json_build_array(sum(reads),sum(writes),sum(hits)) counts
 from pg_stat_io group by backend_type) q),
 'tables',(select json_object_agg(relname,json_build_array(autovacuum_count,autoanalyze_count))
 from pg_stat_user_tables where relname in ('receipts','totals')))::text`).Scan(&data)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println("IDLESTATS", stage, data)
}
