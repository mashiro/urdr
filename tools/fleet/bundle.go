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
)

const source = "tools/fleet/"
const experiment = "experiments/foundationdbcart/"
const output = "bin/fleet-linux/"

func (r run) name(i int) string {
	if r.cart != nil {
		return r.cart.Name(i)
	}
	return fmt.Sprintf("fdb-%d", i)
}
func (r run) enabled() bool { return r.cart == nil || r.cart.Otelop.Count == 1 }
func (r run) role(i int) string {
	if r.cart == nil {
		return []string{"storage", "storage", "storage", "gateway", "gateway", "driver", "generator"}[i]
	}
	role, _, _ := strings.Cut(r.cart.Name(i), "-")
	return role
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
	if r.cart == nil {
		if err = write("fdb", nil); err != nil {
			return err
		}
	} else {
		b, e := json.Marshal(r.cart)
		if e != nil {
			return e
		}
		if err = write("cart.json", b); err != nil {
			return err
		}
		if role == "app" || role == "db" {
			if err = write("password", []byte(password)); err != nil {
				return err
			}
		}
	}
	tools := ""
	switch role {
	case "gateway":
		paths = append(paths, experiment+".local/capacity/gateway")
	case "driver":
		paths = append(paths, experiment+".local/capacity/systemtest")
		tools = "postgres = \"19.0\""
	case "generator":
		paths = append(paths, experiment+"capacity.js")
		tools = "k6 = \"2.4.0\"\n\"github:mashiro/otelop\" = \"3.1.0\""
	case "app":
		paths = append(paths, output+"load")
	case "db":
		tools = "postgres = \"19.0\""
	case "otelop":
		tools = "\"github:mashiro/otelop\" = \"3.1.0\""
	case "k6":
		paths = append(paths, "tests/load/cart.js")
		tools = "k6 = \"2.4.0\""
	}
	if tools != "" {
		if err = write("mise.toml", []byte("[tools]\n"+tools+"\n")); err != nil {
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
