package main

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

func (j job) download(ctx context.Context, i int, phase, path string, port int) error {
	script := fmt.Sprintf("cd %s\n", work)
	name := phase + ".gz"
	lifetime := 180
	switch phase {
	case "seal":
		// done proves the receiver closed cleanly. A failed workload is
		// checked during drain and makes the recovered file unconfirmed.
		// The database travels compressed, and the session may take all
		// the time that is left.
		name = "otelop.duckdb.gz"
		script += `touch seal
timeout 120 sh -c 'until test -f done; do sleep .2; done'
test -s otelop.duckdb
test ! -e otelop.duckdb.wal
test -s otelop.duckdb.gz || { gzip -1 -c otelop.duckdb > otelop.duckdb.part; mv otelop.duckdb.part otelop.duckdb.gz; }
chmod 644 otelop.duckdb.gz
`
		if end, ok := ctx.Deadline(); ok {
			lifetime = max(lifetime, int(time.Until(end).Seconds()))
		}
	case "progress":
		lifetime = 45
		fallthrough
	default:
		script += fmt.Sprintf("runuser -u ubuntu -- ./agent export > %s\nchmod 644 %s\n", name, name)
	}
	script += fmt.Sprintf(`systemd-run --collect --uid=ubuntu --working-directory=%s --property=RuntimeMaxSec=%d --unit=width-%s-%d /usr/bin/systemd-socket-activate --inetd --accept --listen=127.0.0.1:%d -- /bin/cat %s
wc -c < %s
sha256sum %s | cut -d ' ' -f1`, work, lifetime, phase, time.Now().UnixNano(), port, name, name, name)
	if phase == "seal" {
		script += "\nsha256sum otelop.duckdb | cut -d ' ' -f1"
	}
	text, err := j.command(ctx, i, phase, script)
	if err != nil {
		return err
	}
	var size int64
	var sha, original string
	if phase != "seal" {
		if _, err = fmt.Sscan(text, &size, &sha); err != nil {
			return err
		}
		return j.tx(ctx, j.nodes[i].InstanceId, port, path, false, size, sha)
	}
	if _, err = fmt.Sscan(text, &size, &sha, &original); err != nil {
		return err
	}
	packed := path + ".gz"
	if err = j.tx(ctx, j.nodes[i].InstanceId, port, packed, false, size, sha); err != nil {
		return err
	}
	if err = inflate(packed, path, original); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(filepath.Dir(path), "sha256"), []byte(original+"\n"), 0600)
}

// inflate writes the file that packed compresses to path and removes
// packed, provided the result has the digest sha.
func inflate(packed, path, sha string) (err error) {
	in, err := os.Open(packed)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	z, err := gzip.NewReader(in)
	if err != nil {
		return err
	}
	part := path + ".part"
	out, err := os.OpenFile(part, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	h := sha256.New()
	_, err = io.Copy(io.MultiWriter(out, h), z)
	if err = errors.Join(err, z.Close(), out.Close()); err == nil && fmt.Sprintf("%x", h.Sum(nil)) != sha {
		err = errors.New("capture digest mismatch")
	}
	if err != nil {
		return errors.Join(err, os.Remove(part))
	}
	if err = os.Rename(part, path); err != nil {
		return err
	}
	return os.Remove(packed)
}

// fetch downloads one rank's text evidence into dir.
func (j job) fetch(ctx context.Context, i int, dir, phase string, port int) error {
	rank := filepath.Join(dir, j.name(i))
	if err := os.MkdirAll(rank, 0700); err != nil {
		return err
	}
	path := filepath.Join(rank, "evidence.gz")
	if err := j.download(ctx, i, phase, path, port); err != nil {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	z, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer func() { _ = z.Close() }()
	var files map[string]string
	if err = json.NewDecoder(z).Decode(&files); err != nil {
		return err
	}
	for name, data := range files {
		if !filepath.IsLocal(name) {
			return fmt.Errorf("unsafe evidence name %q", name)
		}
		if err = os.MkdirAll(filepath.Join(rank, filepath.Dir(name)), 0700); err != nil {
			return err
		}
		if err = os.WriteFile(filepath.Join(rank, name), []byte(data), 0600); err != nil {
			return err
		}
	}
	return nil
}
func read(dir, name string) string { b, _ := os.ReadFile(filepath.Join(dir, name)); return string(b) }

// driver is the rank whose log holds the FoundationDB results.
func (j job) driver() int { return j.fdb.Rank("driver") }

// progress keeps a copy of the driver's evidence while the run goes on.
// A reclaimed driver host then loses the stage it was measuring, not
// the stages before it.
func (j job) progress(ctx context.Context) error {
	tmp, err := os.MkdirTemp(j.root, ".progress-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmp) }()
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	if err = j.fetch(ctx, j.driver(), tmp, "progress", 18988); err != nil {
		return err
	}
	if read(tmp, j.name(j.driver())+"/ready") != strconv.FormatInt(j.stop().Unix(), 10) {
		return errors.New("missing driver generation")
	}
	dest := filepath.Join(j.root, "progress")
	if err = os.RemoveAll(dest); err != nil {
		return err
	}
	return os.Rename(tmp, dest)
}

// drains lists the roles to stop together, in order: what writes before
// what it writes to, and the telemetry receiver's host last.
func (j job) drains() [][]string {
	if j.cart != nil {
		return [][]string{{"k6", "app"}, {"db", "otelop"}}
	}
	return [][]string{{"driver", "app"}, {"log", "storage"}, {"sql"}}
}
func (j job) capture(ctx context.Context) error {
	var drain error
	for _, roles := range j.drains() {
		drain = errors.Join(drain, j.phase(ctx, 60*time.Second, "drain", func(ctx context.Context, i int) error {
			if !slices.Contains(roles, j.role(i)) {
				return nil
			}
			_, e := j.command(ctx, i, "drain", "cd "+work+`; touch finish; timeout 45 sh -c 'until test -f drained; do sleep .2; done'; test ! -f failed`)
			return e
		}))
	}
	exported := make(chan error, 1)
	go func() {
		c, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		exported <- j.each(c, "export", func(ctx context.Context, i int) error {
			return again(ctx, 2, time.Second, func() error { return j.fetch(ctx, i, j.root, "export", 18989) })
		})
	}()
	var seal error
	if rank, ok := j.receiver(); ok {
		dest := filepath.Join(j.root, "otelop-0")
		seal = os.MkdirAll(dest, 0700)
		name := "otelop.duckdb"
		if drain != nil {
			name += ".unconfirmed"
		}
		if seal == nil {
			// The receiver stays closed, so asking again only repeats the copy.
			seal = again(ctx, 2, time.Second, func() error { return j.download(ctx, rank, "seal", filepath.Join(dest, name), 18990) })
		}
		if seal == nil && drain == nil {
			seal = os.WriteFile(filepath.Join(dest, "done"), nil, 0600)
		}
	}
	return errors.Join(drain, seal, <-exported)
}

var summary = regexp.MustCompile(`(?m)^URDR_RESULT generator=([0-9]+) checks: ([0-9]+) passed, ([0-9]+) failed$`)

func (j job) check() error {
	if j.cart != nil {
		return j.cartResults()
	}
	// The last export can be missing or shorter than the copy taken
	// while the driver host was still there.
	name := j.name(j.driver())
	log := read(j.root, name+"/driver")
	if kept := read(j.root, "progress/"+name+"/driver"); len(kept) > len(log) {
		log = kept
	}
	r, err := verify(j.fdb, log)
	if _, e := os.Stat(filepath.Join(j.root, "node-loss.json")); e == nil {
		r.Loss = true
		err = errors.Join(err, errors.New("node loss"))
	}
	stop := strconv.FormatInt(j.stop().Unix(), 10)
	for i := range j.nodes {
		if read(j.root, j.name(i)+"/ready") != stop || strings.TrimSpace(read(j.root, j.name(i)+"/stats")) == "" {
			err = errors.Join(err, fmt.Errorf("missing or stale evidence of %s", j.name(i)))
		}
	}
	if err != nil {
		r.Failure = err.Error()
	}
	return errors.Join(err, j.save("results.json", r))
}
func (j job) cartResults() error {
	var log strings.Builder
	for i := range j.cart.K6.Count {
		dir := filepath.Join(j.root, fmt.Sprintf("k6-%d", i))
		data := read(dir, "driver")
		rows := summary.FindAllStringSubmatch(data, -1)
		if len(rows) != 1 || rows[0][1] != strconv.Itoa(i) || rows[0][2] == "0" || rows[0][3] != "0" {
			return fmt.Errorf("invalid generator %d summary", i)
		}
		if _, err := strconv.ParseInt(read(dir, "start"), 10, 64); err != nil {
			return err
		}
		log.WriteString(data)
	}
	fmt.Print(log.String())
	return os.WriteFile(filepath.Join(j.root, "run.log"), []byte(log.String()), 0600)
}
