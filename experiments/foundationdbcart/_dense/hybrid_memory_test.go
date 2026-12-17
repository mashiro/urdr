//go:build densesystem

package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
)

func TestHybridMemory(t *testing.T) {
	const stat = "file 5678\npgscan 2\nanon 1234\nworkingset_refault_file 3\npgmajfault 4\n"
	const psi = "some avg10=0.12 total=99\nfull avg10=0.00 total=21\n"
	got, err := memoryCounters(stat, psi)
	if err != nil || got != [6]uint64{1234, 5678, 2, 3, 4, 21} {
		t.Fatal(got, err)
	}
	for _, bad := range [][2]string{{"", psi}, {stat, "some total=10"}, {stat, "full total=x"}, {stat, "full total=-1"}, {stat + "anon x", psi}} {
		if _, err := memoryCounters(bad[0], bad[1]); err == nil {
			t.Fatal(bad)
		}
	}
}

// memoryCounters reads Linux cgroup v2 gauges and cumulative counters. The
// final element is time in microseconds with all tasks stalled.
func memoryCounters(stat, pressure string) (out [6]uint64, err error) {
	var seen int
	for line := range strings.Lines(stat) {
		key, value, _ := strings.Cut(strings.TrimSpace(line), " ")
		for i, field := range []string{"anon", "file", "pgscan", "workingset_refault_file", "pgmajfault"} {
			if key == field {
				out[i], err = strconv.ParseUint(value, 10, 64)
				if err != nil {
					return out, err
				}
				seen |= 1 << i
			}
		}
	}
	if seen == 31 {
		for line := range strings.Lines(pressure) {
			if strings.HasPrefix(line, "full ") {
				_, value, _ := strings.Cut(strings.TrimSpace(line), " total=")
				out[5], err = strconv.ParseUint(value, 10, 64)
				return out, err
			}
		}
	}
	return out, fmt.Errorf("incomplete cgroup memory statistics")
}

func reportMemory(t *testing.T, phase string) {
	t.Helper()
	read := func(file string) string {
		data, err := os.ReadFile("/sys/fs/cgroup/memory." + file)
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	m, err := memoryCounters(read("stat"), read("pressure"))
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println("MEMORY", t.Name(), phase, m[0], m[1], m[2], m[3], m[4], m[5])
}
