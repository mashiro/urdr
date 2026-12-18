//go:build fdb

package main

import (
	"fmt"
	"strconv"
	"strings"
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
