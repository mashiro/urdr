//go:build densesystem

package main

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"google.golang.org/protobuf/proto"
)

const seedCount = 65536
const idSpace = 1 << 24

// Scatter both the fixture and each new cohort over the same key ranges.
func capacityID(i int) string { return fmt.Sprintf("cart%08d", i*10368889%idSpace) }
func capacityIndex(id string) int {
	n, e := strconv.Atoi(strings.TrimPrefix(id, "cart"))
	if e != nil || n < 0 || n >= idSpace {
		return -1
	}
	i := n * 11764425 % idSpace
	if capacityID(i) != id {
		return -1
	}
	return i
}

func capacitySeed(t *testing.T, g *gateway, db *pgxpool.Pool) []sysSlot {
	slots := make([]sysSlot, seedCount)
	var seq [64]uint64
	for i := range slots {
		id := capacityID(i)
		j := g.shard(id)
		seq[j]++
		slots[i] = sysSlot{id: id, token: g.position(j, seq[j])}
	}
	if os.Getenv("ROLE") != "seed" {
		if g.stamped {
			rows, err := db.Query(t.Context(), "SELECT cart,position FROM receipts WHERE projection=$1", projectionName)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			found := 0
			for rows.Next() {
				var id, token string
				if err := rows.Scan(&id, &token); err != nil {
					t.Fatal(err)
				}
				if i := capacityIndex(id); i >= 0 && i < seedCount {
					slots[i].token = token
					found++
				}
			}
			if found != seedCount || rows.Err() != nil {
				t.Fatal("seed receipts", found, rows.Err())
			}
		}
		return slots
	}
	marshal := func(m proto.Message) []byte {
		data, e := proto.MarshalOptions{Deterministic: true}.Marshal(m)
		if e != nil {
			panic(e)
		}
		return data
	}
	payload := marshal(load.ItemAdded_builder{Sku: "sku", Quantity: 2}.CartEvent())
	command := string(item("", "", "").ProtoReflect().Descriptor().FullName())
	var counters [64]uint64
	var ends [64]string
	for base := 0; base < seedCount; base += 512 {
		initial := counters
		var future fdb.FutureKey
		_, e := g.db.Transact(func(tx fdb.Transaction) (any, error) {
			counters = initial
			if g.stamped {
				future = tx.GetVersionstamp()
			}
			for offset, s := range slots[base : base+512] {
				if g.stamped {
					s.token = ""
				}
				id := s.id
				j := g.shard(id)
				counters[j]++
				rec := marshal(v.ClusterRecord_builder{StreamId: id, Version: 1, Command: command, RecordedMicros: 1, Position: s.token, Event: v.DecidedEvent_builder{EventCase: "item_added", Data: payload}.Build()}.Build())
				if g.hybrid {
					if err := g.stageBlock(tx, id, nil, 1, uint16(offset), 1, nil); err != nil {
						return nil, err
					}
				} else {
					tx.Set(g.key("head", id), binary.BigEndian.AppendUint64(nil, 1))
				}
				if g.stamped {
					if err := g.stageRecord(tx, j, id, 1, uint16(offset), rec); err != nil {
						return nil, err
					}
					tx.Add(g.key("counter", j), binary.LittleEndian.AppendUint64(nil, 1))
				} else {
					tx.Set(g.key("history", id, 1), rec)
					tx.Set(g.key("log", j, counters[j]), rec)
				}
				request := sha256.Sum256(marshal(item(id, "", "sku")))
				hash := sha256.Sum256(request[:])
				data := marshal(v.CommitDecisionResponse_builder{Version: 1, Token: s.token}.Build())
				key := g.key("outcome", id, "app/once")
				raw := tuple.Tuple{command, hash[:], data}.Pack()
				if g.stamped {
					stampedValue(tx, key, uint16(offset), raw)
				} else {
					tx.Set(key, raw)
				}
			}
			return nil, nil
		})
		if e != nil {
			t.Fatal(e)
		}
		if g.stamped {
			stamp, err := future.Get()
			if err != nil || len(stamp) != 10 {
				t.Fatal(err)
			}
			for i := range 512 {
				s := &slots[base+i]
				j := g.shard(s.id)
				s.token = g.token(j, binary.BigEndian.AppendUint16(stamp, uint16(i)))
				ends[j] = s.token
			}
		}
	}
	_, e := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		for j, n := range counters {
			if !g.stamped {
				tx.Set(g.key("counter", j), binary.BigEndian.AppendUint64(nil, n))
			}
			tx.Set(g.key("lane", projectionName, j), encode(lane{Checkpoint: n, Generation: n, Position: ends[j]}))
		}
		return nil, nil
	})
	if e != nil {
		t.Fatal(e)
	}
	n, e := db.CopyFrom(t.Context(), pgx.Identifier{"receipts"}, []string{"projection", "position", "cart", "version", "payload"}, pgx.CopyFromSlice(len(slots), func(i int) ([]any, error) {
		return []any{projectionName, slots[i].token, slots[i].id, 1, payload}, nil
	}))
	if e != nil || n != seedCount {
		t.Fatal(n, e)
	}
	if _, e = db.Exec(t.Context(), "INSERT INTO totals VALUES($1,$2)", projectionName, seedCount*2); e != nil {
		t.Fatal(e)
	}
	emitStage("SEEDED", counters)
	return slots
}

func placement(t *testing.T, g *gateway, slots []sysSlot) bool {
	bounds, err := g.db.(fdb.Database).LocalityGetBoundaryKeys(tuple.Tuple{"dense", g.domain, g.source}, 0, 0)
	if err != nil {
		t.Log(err)
		return false
	}
	fmt.Println("BOUNDARIES", len(bounds))
	result, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		if e := tx.Options().SetIncludePortInAddress(); e != nil {
			return nil, e
		}
		owners := map[string]map[string]int{}
		for i := 0; i < len(slots); i += max(1, len(slots)/128) {
			s := slots[i]
			if s.token == "" {
				continue
			}
			for kind, key := range map[string]fdb.Key{"head": g.key("head", s.id), "history": g.key("history", s.id, 1), "outcome": g.key("outcome", s.id, "app/once")} {
				if len(tx.Get(key).MustGet()) == 0 {
					return nil, fmt.Errorf("missing %s", s.id)
				}
				addresses := tx.LocalityGetAddressesForKey(key).MustGet()
				sort.Strings(addresses)
				if owners[kind] == nil {
					owners[kind] = map[string]int{}
				}
				owners[kind][strings.Join(addresses, ",")]++
			}
		}
		return owners, nil
	})
	if err != nil {
		t.Log(err)
		return false
	}
	owners := result.(map[string]map[string]int)
	emitStage("PLACEMENT", owners)
	expected := os.Getenv("SYSTEM_STORAGE")
	return expected == "" || capacityOwners(expected, len(bounds), owners)
}

// Different key families can occupy different subsets of the same storage team.
func capacityOwners(expected string, boundaries int, owners map[string]map[string]int) bool {
	want := strings.Split(expected, ",")
	if boundaries < 2 || len(want) < 2 || len(want) > 3 || len(owners) != 3 {
		return false
	}
	seen := map[string]bool{}
	for _, family := range []string{"head", "history", "outcome"} {
		if len(owners[family]) == 0 {
			return false
		}
		for pair, count := range owners[family] {
			a, b, ok := strings.Cut(pair, ",")
			if !ok || count <= 0 || a == b || strings.Contains(b, ",") {
				return false
			}
			seen[a], seen[b] = true, true
		}
	}
	for _, address := range want {
		if !seen[address] {
			return false
		}
		delete(seen, address)
	}
	return len(seen) == 0
}
