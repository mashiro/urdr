package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestProtoWritesTheProtosAnApplicationImports(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	own := filepath.Join(dir, "urdr", "v1")
	if err := os.MkdirAll(own, 0o755); err != nil {
		t.Fatal(err)
	}
	// A proto an earlier urdr had, and a file that is not a proto.
	for _, name := range []string{"gone.proto", "notes.txt"} {
		if err := os.WriteFile(filepath.Join(own, name), []byte("old"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	if code, _, stderr := urdr(t, "proto", dir); code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	for _, path := range []string{
		"urdr/v1/options.proto", "urdr/v1/urdr.proto", "urdr/v1/admin.proto",
		"buf/validate/validate.proto", "buf/validate/LICENSE",
	} {
		got, err := os.ReadFile(filepath.Join(dir, path))
		if err != nil {
			t.Fatal(err)
		}
		want, err := os.ReadFile(filepath.Join("..", "..", "proto", path))
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(want) {
			t.Errorf("%s differs from the repository's", path)
		}
	}
	if _, err := os.Stat(filepath.Join(own, "gone.proto")); !os.IsNotExist(err) {
		t.Errorf("gone.proto: %v, want it removed", err)
	}
	if _, err := os.Stat(filepath.Join(own, "notes.txt")); err != nil {
		t.Errorf("notes.txt: %v, want it kept", err)
	}

	// Writing again over the files is fine.
	if code, _, stderr := urdr(t, "proto", dir); code != 0 {
		t.Fatalf("again: exit %d: %s", code, stderr)
	}
}

func TestProtoNeedsADirectory(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{{"proto"}, {"proto", ""}} {
		if code, _, _ := urdr(t, args...); code == 0 {
			t.Errorf("urdr %q succeeded", args)
		}
	}
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := urdr(t, "proto", file); code == 0 || stderr == "" {
		t.Errorf("urdr proto into a file: exit %d, %q", code, stderr)
	}
}
