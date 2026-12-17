//go:build densesystem

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestHybridIO(t *testing.T) {
	got, err := processIO("rchar: 42\nwrite_bytes: 131072\nread_bytes: 4096\ncancelled_write_bytes: 8\n")
	if err != nil || got != [2]int64{4096, 131072} {
		t.Fatal(got, err)
	}
	for _, bad := range []string{"", "read_bytes: 10", "read_bytes: foo\nwrite_bytes: 0"} {
		if _, err := processIO(bad); err == nil {
			t.Fatal(bad)
		}
	}
}

func processIO(data string) (out [2]int64, err error) {
	var mask int
	for line := range strings.Lines(data) {
		key, value, _ := strings.Cut(line, ":")
		if key != "read_bytes" && key != "write_bytes" {
			continue
		}
		i := 0
		if key == "write_bytes" {
			i = 1
		}
		out[i], err = strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		if err != nil {
			return out, err
		}
		mask |= 1 << i
	}
	if mask != 3 {
		return out, fmt.Errorf("incomplete process I/O")
	}
	return out, nil
}

func hybridIO(t *testing.T) (out [4]int64) {
	t.Helper()
	for i, name := range []string{"FDB_PID", "TXN_PID"} {
		if pid := os.Getenv(name); pid != "" {
			data, err := os.ReadFile("/proc/" + pid + "/io")
			if err != nil {
				t.Fatal(err)
			}
			values, err := processIO(string(data))
			if err != nil {
				t.Fatal(err)
			}
			copy(out[2*i:], values[:])
		}
	}
	return out
}

func TestHybridBloomSetting(t *testing.T) {
	for _, tc := range []struct {
		data string
		want bool
	}{
		{"  whole_key_filtering=true\n", true},
		{"prefix_whole_key_filtering=true\n", false},
		{"whole_key_filtering=false", false},
		{"whole_key_filtering=true\nwhole_key_filtering=false", false},
	} {
		if allWholeKeys(tc.data) != tc.want {
			t.Fatal(tc.data)
		}
	}
}

func allWholeKeys(data string) bool {
	found := false
	for line := range strings.Lines(data) {
		key, value, _ := strings.Cut(strings.TrimSpace(line), "=")
		if key == "whole_key_filtering" {
			if value != "true" {
				return false
			}
			found = true
		}
	}
	return found
}

func checkHybridBloom(t *testing.T) {
	t.Helper()
	found := 0
	err := filepath.WalkDir("/tmp/data", func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasPrefix(d.Name(), "OPTIONS-") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if !allWholeKeys(string(raw)) {
			return fmt.Errorf("whole-key filtering missing from %s", path)
		}
		found++
		return nil
	})
	if err != nil || found == 0 {
		t.Fatalf("storage options %d: %v", found, err)
	}
	fmt.Println("BLOOM", t.Name(), found)
}
