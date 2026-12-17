//go:build densesystem

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestHybridCPUProfile(t *testing.T) {
	if got, err := profileArgument(""); err != nil || got != "" {
		t.Fatal(got, err)
	}
	dir := t.TempDir()
	first, err := profileArgument(dir)
	if err != nil {
		t.Fatal(err)
	}
	second, err := profileArgument(dir)
	if err != nil || first == second {
		t.Fatal(first, second, err)
	}
	for _, arg := range []string{first, second} {
		path, ok := strings.CutPrefix(arg, "-test.cpuprofile=")
		if !ok || filepath.Dir(path) != dir {
			t.Fatal(arg)
		}
		if _, err := os.Stat(path); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := profileArgument(filepath.Join(dir, "missing")); err == nil {
		t.Fatal("missing profile directory accepted")
	}
}

// profileArgument reserves a separate pprof output for each child.
// The parent and correctness tests run without profiling.
func profileArgument(dir string) (string, error) {
	if dir == "" {
		return "", nil
	}
	f, err := os.CreateTemp(dir, "joined-*.pprof")
	if err != nil {
		return "", err
	}
	if err := f.Close(); err != nil {
		return "", err
	}
	return "-test.cpuprofile=" + f.Name(), nil
}
