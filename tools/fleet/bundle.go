package main

import (
	"archive/tar"
	"compress/gzip"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/mashiro/urdr/tools/fleet/internal/spec"
)

const source = "tools/fleet/"
const output = "bin/fleet-linux/"
const postgresTool = "postgres = \"19.0\""

func (r run) name(i int) string { return r.layout.Name(i) }

// receiver returns the rank that collects telemetry, if any does.
func (r run) receiver() (int, bool) { return r.layout.Receiver() }
func (r run) enabled() bool         { _, ok := r.receiver(); return ok }
func (r run) role(i int) string     { return spec.RoleOf(r.layout, i) }

// receives reports whether hosts of the role include the receiver.
func (r run) receives(role string) bool {
	rank, ok := r.receiver()
	return ok && r.role(rank) == role
}
func (r run) bundles() (map[string]string, error) {
	secret := make([]byte, 32)
	rand.Read(secret)
	paths := map[string]string{}
	for i := range r.pool.types() {
		role := r.role(i)
		if paths[role] != "" {
			continue
		}
		path := filepath.Join(r.root, role+".tar.gz")
		if err := r.bundle(path, role, fmt.Sprintf("%x", secret)); err != nil {
			return paths, err
		}
		paths[role] = path
	}
	return paths, nil
}
func (r run) bundle(path, role, password string) (err error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = os.Remove(path)
		}
	}()
	defer func() { err = errors.Join(err, f.Close()) }()
	z, _ := gzip.NewWriterLevel(f, gzip.BestSpeed)
	t := tar.NewWriter(z)
	write := func(name string, b []byte) error {
		if e := t.WriteHeader(&tar.Header{Name: name, Mode: 0700, Size: int64(len(b))}); e != nil {
			return e
		}
		_, e := t.Write(b)
		return e
	}
	paths := []string{output + "agent", source + "install.sh"}
	if r.enabled() {
		paths = append(paths, source+"collector.sh", source+"collector.yaml")
	}
	name, secret := "cart.json", role == "app" || role == "db"
	var tools []string
	if r.fdb != nil {
		// Every FoundationDB host needs the client, and the servers too.
		name, secret = "fdb.json", role == "driver" || role == "sql"
		paths = append(paths, source+"fdb-release.sh")
		if err = write("fdb", nil); err != nil {
			return err
		}
		switch role {
		case "app", "driver":
			paths = append(paths, output+"fdbload")
		case "sql":
			paths = append(paths, output+"fdbload")
			tools = append(tools, postgresTool)
		}
	} else {
		switch role {
		case "app":
			paths = append(paths, output+"load")
		case "db":
			tools = append(tools, postgresTool)
		case "k6":
			paths = append(paths, "tests/load/cart.js")
			tools = append(tools, "k6 = \"2.4.0\"")
		}
	}
	if r.receives(role) {
		tools = append(tools, "\"github:mashiro/otelop\" = \"3.2.0\"")
	}
	b, e := json.Marshal(r.layout)
	if e != nil {
		return e
	}
	if err = write(name, b); err != nil {
		return err
	}
	if secret {
		if err = write("password", []byte(password)); err != nil {
			return err
		}
	}
	if len(tools) > 0 {
		if err = write("mise.toml", []byte("[tools]\n"+strings.Join(tools, "\n")+"\n")); err != nil {
			return err
		}
	}
	for _, path := range paths {
		info, e := os.Lstat(path)
		if e != nil {
			return e
		}
		if !info.Mode().IsRegular() || info.Size() == 0 {
			return fmt.Errorf("unsafe bundle input %s", path)
		}
		data, e := os.ReadFile(path)
		if e != nil {
			return e
		}
		if err = write(filepath.Base(path), data); err != nil {
			return err
		}
	}
	if err = t.Close(); err != nil {
		return err
	}
	return z.Close()
}
