//go:build densesystem

package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"github.com/jackc/pgx/v5/pgxpool"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"google.golang.org/protobuf/proto"
)

// walkDense only scans settled data. Each page gets its own read version.
// Consume after transaction success so retries cannot double count rows.
func walkDense(t *testing.T, g *gateway, consume func(tuple.Tuple, []byte)) {
	begin, end := tuple.Tuple{"dense", g.domain, g.source}.FDBRangeKeys()
	for {
		page, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
			return tx.GetRange(fdb.KeyRange{Begin: begin, End: end}, fdb.RangeOptions{Limit: 512}).GetSliceOrPanic(), nil
		})
		if err != nil {
			t.Fatal(err)
		}
		rows := page.([]fdb.KeyValue)
		if len(rows) == 0 {
			return
		}
		for _, kv := range rows {
			k, e := auditKey(kv.Key)
			if e != nil {
				t.Fatal(e)
			}
			if g.rangeAudit && k[0] == "history" {
				if len(k) != 4 {
					t.Fatal("history key", k)
				}
				id, ok := k[2].(string)
				if !ok || k[1] != int64(g.shard(id)) {
					t.Fatal("history shard", k)
				}
				k = tuple.Tuple{k[0], k[2], k[3]}
			}
			consume(k, kv.Value)
		}
		begin = fdb.Key(append(bytes.Clone(rows[len(rows)-1].Key), 0))
	}
}

func sustainedAudit(t *testing.T, g *gateway, db *pgxpool.Pool, slots []sysSlot) auditResult {
	return indexedAudit(t, g, db, slots, func(id string) int {
		i, e := strconv.Atoi(strings.TrimPrefix(id, "cart"))
		if e != nil {
			return -1
		}
		return i
	})
}

func indexedAudit(t *testing.T, g *gateway, db *pgxpool.Pool, slots []sysSlot, index func(string) int) auditResult {
	rows := make([]proof, len(slots))
	var ends, positions [64]string
	var counts, logs, checkpoints [64]uint64
	marshal := proto.MarshalOptions{Deterministic: true}
	payload, err := marshal.Marshal(load.ItemAdded_builder{Sku: "sku", Quantity: 2}.CartEvent())
	if err != nil {
		t.Fatal(err)
	}
	command := string(item("", "", "").ProtoReflect().Descriptor().FullName())
	mark := func(id string, part byte, token string) *proof {
		i := index(id)
		if i < 0 || i >= len(slots) || slots[i].id != id || !rows[i].add(part, token, slots[i]) {
			t.Fatalf("unexpected, duplicate or inconsistent effect %q part %d token %q", id, part, token)
		}
		return &rows[i]
	}
	shard := func(raw any) int {
		j, ok := raw.(int64)
		if !ok || j < 0 || j >= 64 {
			t.Fatal("bad shard", raw)
		}
		return int(j)
	}
	checkHash := func(row *proof, hash [sha256.Size]byte) {
		if row.mask&(historyPart|logPart) == historyPart|logPart && row.hash != hash {
			t.Fatal("history and log disagree")
		}
		row.hash = hash
	}
	walkDense(t, g, func(k tuple.Tuple, b []byte) {
		id, _ := k[1].(string)
		switch k[0] {
		case "counter":
			n, e := g.total(b)
			if len(k) != 2 || e != nil || n == 0 {
				t.Fatal(k, e)
			}
			counts[shard(k[1])] = n
		case "lane":
			l, e := readLane(b)
			if len(k) != 3 || id != projectionName || e != nil || l.Active != nil || l.Checkpoint == 0 {
				t.Fatal(k, e)
			}
			checkpoints[shard(k[2])] = l.Checkpoint
			positions[shard(k[2])] = l.Position
		case "head":
			n, e := number(b)
			if len(k) != 2 || e != nil || n != 1 {
				t.Fatal(k, e)
			}
			mark(id, headPart, "")
		case "outcome":
			if len(k) != 3 || k[2] != "app/once" {
				t.Fatal(k)
			}
			data, e := marshal.Marshal(item(id, "", "sku"))
			if e != nil {
				t.Fatal(e)
			}
			digest := sha256.Sum256(data)
			out, e := g.outcome(g.shard(id), b, command, digest[:])
			if e != nil || out.GetVersion() != 1 || len(out.GetRejection()) != 0 {
				t.Fatal(k, e)
			}
			mark(id, outcomePart, out.GetToken())
		case "history", "log":
			r := new(v.ClusterRecord)
			var pos string
			if g.stamped {
				if k[0] == "history" {
					if len(b) < 12 {
						t.Fatal(k)
					}
					pos = g.token(g.shard(id), b[:12])
					if g.indexed {
						if len(k) != 3 || k[2] != int64(1) || len(b) != indexSize {
							t.Fatal(k)
						}
						checkHash(mark(id, historyPart, pos), [sha256.Size]byte(b[12:]))
						return
					}
					b = b[12:]
				} else {
					stamp, ok := k[2].(tuple.Versionstamp)
					if !ok {
						t.Fatal(k)
					}
					j := shard(k[1])
					pos = g.token(j, stamp.Bytes())
					ends[j] = pos
				}
			}
			if e := proto.Unmarshal(b, r); e != nil || len(k) != 3 || r.GetVersion() != 1 || r.GetCommand() != command || !bytes.Equal(r.GetEvent().GetData(), payload) {
				t.Fatal(k, e)
			}
			if g.stamped {
				if r.GetPosition() != "" {
					t.Fatal(k)
				}
				r.SetPosition(pos)
			}
			part := historyPart
			if k[0] == "history" {
				if id != r.GetStreamId() || k[2] != int64(1) {
					t.Fatal(k)
				}
			} else {
				part = logPart
				j := shard(k[1])
				logs[j]++
				if g.shard(r.GetStreamId()) != j || !g.stamped && (k[2] != int64(logs[j]) || r.GetPosition() != g.position(j, logs[j])) {
					t.Fatal(k)
				}
			}
			row := mark(r.GetStreamId(), part, r.GetPosition())
			checkHash(row, sha256.Sum256(b))
		default:
			t.Fatal("extra dense key", k)
		}
	})
	if counts != logs || logs != checkpoints || ends != positions {
		t.Fatal("counter, log or ACK mismatch", counts, logs, checkpoints)
	}
	r, e := db.Query(t.Context(), "SELECT projection,cart,position,version,payload FROM receipts")
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	n := 0
	for r.Next() {
		var name, id, pos string
		var version int
		var b []byte
		if e := r.Scan(&name, &id, &pos, &version, &b); e != nil || name != projectionName || version != 1 || !bytes.Equal(b, payload) {
			t.Fatal("SQL receipt", id, e)
		}
		mark(id, sqlPart, pos)
		n++
	}
	if r.Err() != nil {
		t.Fatal(r.Err())
	}
	var ok bool
	if e := db.QueryRow(t.Context(), "SELECT count(*)=1 AND bool_and(projection=$1 AND units=$2) FROM totals", projectionName, n*2).Scan(&ok); e != nil || !ok {
		t.Fatal("SQL total", n, e)
	}
	result := auditCounts(slots, rows)
	fmt.Println("AUDITED receipts", n, "units", n*2)
	return result
}
