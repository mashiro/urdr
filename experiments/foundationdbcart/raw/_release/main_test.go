package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRelease(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "storage-x.rocksdb")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	var log bytes.Buffer
	p := newProbe(root, &log)
	now := time.Now()
	poll := func(at time.Duration, held int) {
		t.Helper()
		if err := p.poll(now.Add(at)); err != nil {
			t.Fatal(err)
		}
		if len(p.files) != held {
			t.Fatalf("held %d want %d", len(p.files), held)
		}
	}
	files := []string{"a.sst", "b.sst", "c.log"}
	for _, name := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("1234"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	poll(0, 2)
	for _, name := range files {
		if err := os.Remove(filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	poll(time.Second, 2)
	poll(3999*time.Millisecond, 2)
	poll(4*time.Second, 1)
	poll(4499*time.Millisecond, 1)
	poll(4500*time.Millisecond, 0)
	if strings.Count(log.String(), "RELEASE ") != 2 || strings.Contains(log.String(), "c.log") {
		t.Fatal(log.String())
	}
}
