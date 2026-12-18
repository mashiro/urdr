package main

import (
	"archive/tar"
	"compress/gzip"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/mashiro/urdr/tools/fleet/internal/spec"
)

func TestRoleBundles(t *testing.T) {
	var c spec.Cart
	if err := json.Unmarshal([]byte(read(".", "cart.json")), &c); err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir())
	for _, path := range []string{output + "agent", output + "load", source + "collector.sh", source + "collector.yaml", source + "install.sh", "tests/load/cart.js"} {
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(path), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, enabled := range []int{1, 0} {
		c.Otelop.Count = enabled
		r := run{root: t.TempDir(), cart: &c, pool: pool{Types: c.Types()}}
		paths, err := r.bundles()
		if err != nil || len(paths) != 3+enabled {
			t.Fatal(paths, err)
		}
		var password string
		for role, path := range paths {
			files := unpack(t, path)
			if files["agent"] == "" || files["install.sh"] == "" || files["cart.json"] == "" ||
				(files["password"] != "") != (role == "app" || role == "db") ||
				(files["collector.yaml"] != "") != (enabled == 1) ||
				(files["cart.js"] != "") != (role == "k6") ||
				(files["load"] != "") != (role == "app") {
				t.Fatal("unexpected contents for", role)
			}
			if p := files["password"]; p != "" {
				if len(p) != 64 || password != "" && password != p {
					t.Fatal("password mismatch")
				}
				password = p
			}
		}
	}
}

func unpack(t *testing.T, path string) map[string]string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = z.Close() }()
	tr := tar.NewReader(z)
	files := map[string]string{}
	for {
		h, e := tr.Next()
		if e == io.EOF {
			return files
		}
		if e != nil {
			t.Fatal(e)
		}
		b, e := io.ReadAll(tr)
		if e != nil {
			t.Fatal(e)
		}
		files[h.Name] = string(b)
	}
}

func TestSampleCoverage(t *testing.T) {
	var c spec.Cart
	if err := json.Unmarshal([]byte(read(".", "cart.json")), &c); err != nil {
		t.Fatal(err)
	}
	r := run{cart: &c}
	var rows []sample
	for i := range c.Types() {
		for _, m := range hostMetrics {
			rows = append(rows, sample{c.Name(i), m, 1000, 100000, 90})
		}
	}
	if err := r.checkHosts(rows, 0, 100000); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []sample{{"db-0", hostMetrics[0], 1000, 100000, 89}, {"db-0", hostMetrics[0], 4000, 100000, 90}, {"db-0", hostMetrics[0], 1000, 96000, 90}, {}} {
		rows[0] = bad
		if r.checkHosts(rows, 0, 100000) == nil {
			t.Fatal("accepted gap", bad)
		}
	}
}

func TestCapacityBundles(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, path := range []string{output + "agent", output + "gateway", output + "systemtest", source + "collector.sh", source + "collector.yaml", source + "install.sh", source + "fdb-release.sh", "tests/load/capacity.js"} {
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(path), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for role, want := range map[string]string{"gateway": output + "gateway", "driver": output + "systemtest", "generator": "tests/load/capacity.js"} {
		path := filepath.Join(t.TempDir(), role+".tar.gz")
		if err := (run{}).bundle(path, role, ""); err != nil {
			t.Fatal(err)
		}
		files := unpack(t, path)
		if files["fdb-release.sh"] != source+"fdb-release.sh" {
			t.Fatalf("%s bundle missing FDB release pins", role)
		}
		if files[filepath.Base(want)] != want {
			t.Fatalf("%s bundle missing %s", role, want)
		}
	}
}
