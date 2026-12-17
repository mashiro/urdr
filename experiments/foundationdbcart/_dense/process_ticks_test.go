//go:build denseprofile || densesystem

package main

import (
	"strconv"
	"strings"
	"testing"
)

func TestHistoryStat(t *testing.T) {
	if ticks("10 (a b) S 1 2 3 4 5 6 7 8 9 10 123 456 999") != 579 {
		t.Fatal("wrong process CPU")
	}
}

func ticks(stat string) int64 {
	f := strings.Fields(stat[strings.LastIndexByte(stat, ')')+1:])
	var sum int64
	for _, v := range f[11:13] {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			panic(err)
		}
		sum += n
	}
	return sum
}
