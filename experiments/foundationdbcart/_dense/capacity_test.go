//go:build densesystem

package main

import (
	"strings"
	"testing"
	"time"
)

func TestCapacityPlan(t *testing.T) {
	g := gateway{shards: 64, typ: "cart"}
	var shards [64]int
	for i := range 1 << 19 {
		id := capacityID(i)
		if capacityIndex(id) != i {
			t.Fatal(i, id)
		}
		if i < seedCount {
			shards[g.shard(id)]++
		}
	}
	for _, n := range shards {
		if n < 800 || n > 1250 {
			t.Fatal(shards)
		}
	}
	if capacityIndex("cart") >= 0 || capacityIndex("cart0") >= 0 {
		t.Fatal("invalid ID")
	}
	var samples []ackSample
	for i := range 40 {
		samples = append(samples, ackSample{At: time.Duration(i+10) * time.Second, Committed: uint64(i)})
	}
	if !capacityTrend(samples).Growing || !capacityTrend(samples).Complete || capacityTrend(samples[:37]).Complete {
		t.Fatal(capacityTrend(samples))
	}
}

func TestCapacityOwners(t *testing.T) {
	expected := "a:4501,b:4501,c:4501"
	owners := map[string]map[string]int{}
	for _, family := range []string{"head", "history", "outcome"} {
		owners[family] = map[string]int{"a:4501,b:4501": 128}
	}
	owners["outcome"] = map[string]int{"b:4501,c:4501": 128}
	if !capacityOwners(expected, 2, owners) {
		t.Fatal("valid owner pairs")
	}
	if capacityOwners(expected, 1, owners) || capacityOwners("a:4501,b:4501", 2, owners) {
		t.Fatal("wrong split or width")
	}
	for _, bad := range []string{"a:4501,a:4501", "a:4501,d:4501", "b:4501,c:4500", "a:4501,b:4501"} {
		owners["outcome"] = map[string]int{"a:4501,b:4501": 64, bad: 64}
		if capacityOwners(expected, 2, owners) {
			t.Fatal(bad)
		}
	}
}

func TestCapacityK6Receipts(t *testing.T) {
	const data = "0 cart00000000 0 2 result\n1 cart10368889 1000 1001 error\n2 cart03960562 2000 2000 busy\n3 cart14329451 3100 3100 late\nEND 4\n"
	slots, err := readK6(strings.NewReader(data), 1, 0, 4)
	if err != nil {
		t.Fatal(err)
	}
	got := cohort(slots, 4*time.Second)
	if got.OK != 1 || got.Errors != 1 || got.Busy != 1 || got.Late != 1 || !got.Limited {
		t.Fatal(got)
	}
	for _, bad := range []string{data[:len(data)-6], strings.Replace(data, "1 cart", "0 cart", 1), strings.Replace(data, "cart00000000", "cart00000001", 1), strings.Replace(data, "END 4", "END 3", 1)} {
		if _, err := readK6(strings.NewReader(bad), 1, 0, 4); err == nil {
			t.Fatal("accepted malformed k6 receipts")
		}
	}
}
