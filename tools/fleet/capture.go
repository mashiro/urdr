package main

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

func (j job) download(ctx context.Context, i int, phase, path string, port int) error {
	script := fmt.Sprintf("cd %s\n", work)
	name := phase + ".gz"
	if phase == "seal" {
		// done proves the receiver closed cleanly. A failed workload is
		// checked during drain and makes the recovered file unconfirmed.
		name = "otelop.duckdb"
		script += `touch seal
timeout 42 sh -c 'until test -f done; do sleep .2; done'
test -s otelop.duckdb
test ! -e otelop.duckdb.wal
`
	} else {
		script += fmt.Sprintf("runuser -u ubuntu -- ./agent export > %s\nchmod 644 %s\n", name, name)
	}
	lifetime := 180
	if phase == "progress" {
		lifetime = 45
	}
	script += fmt.Sprintf(`systemd-run --collect --uid=ubuntu --working-directory=%s --property=RuntimeMaxSec=%d --unit=width-%s-%d /usr/bin/systemd-socket-activate --inetd --accept --listen=127.0.0.1:%d -- /bin/cat %s
wc -c < %s
sha256sum %s | cut -d ' ' -f1`, work, lifetime, phase, time.Now().UnixNano(), port, name, name, name)
	text, err := j.command(ctx, i, phase, script)
	if err != nil {
		return err
	}
	var size int64
	var sha string
	if _, err = fmt.Sscan(text, &size, &sha); err != nil {
		return err
	}
	if err = j.tx(ctx, j.nodes[i].InstanceId, port, path, false, size, sha); err != nil {
		return err
	}
	if phase == "seal" {
		return os.WriteFile(filepath.Join(filepath.Dir(path), "sha256"), []byte(sha+"\n"), 0600)
	}
	return nil
}
func (j job) export(ctx context.Context, dir string, progress bool) error {
	phase, port := "export", 18989
	if progress {
		phase, port = "progress", 18988
	}
	return j.each(ctx, phase, func(ctx context.Context, i int) error {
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
		for _, name := range []string{"ready", "driver", "start", "stats", "seed", "pre"} {
			if data := files[name]; data != "" {
				if err = os.WriteFile(filepath.Join(rank, name), []byte(data), 0600); err != nil {
					return err
				}
			}
		}
		return nil
	})
}
func read(dir, name string) string { b, _ := os.ReadFile(filepath.Join(dir, name)); return string(b) }
func (j job) progress(ctx context.Context) error {
	tmp, err := os.MkdirTemp(j.root, ".progress-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmp) }()
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	err = j.export(ctx, tmp, true)
	if read(tmp, "fdb-5/ready") != connection(j.nodes, j.stop().Unix()) {
		return errors.Join(err, errors.New("missing driver generation"))
	}
	log := read(tmp, "fdb-5/driver")
	pos := strings.LastIndex(log, "\nDRAIN ")
	if pos < 0 {
		return err
	}
	end := strings.IndexByte(log[pos+1:], '\n')
	if end < 0 {
		return err
	}
	log = log[:pos+end+2]
	rows, e := windows(log)
	if e != nil || len(rows) == 0 {
		return errors.Join(err, e)
	}
	dest := filepath.Join(j.root, fmt.Sprintf("progress-%d", rows[len(rows)-1].Rate))
	if _, e = os.Stat(dest); e == nil {
		return err
	}
	if e = os.WriteFile(filepath.Join(tmp, "fdb-5/driver"), []byte(log), 0600); e != nil {
		return e
	}
	if e = (run{root: tmp}).save("results.json", report{Stages: rows, Audit: "unconfirmed", Placement: "unconfirmed"}); e != nil {
		return e
	}
	return errors.Join(err, os.Rename(tmp, dest))
}
func (j job) capture(ctx context.Context) error {
	var drain error
	// Keep databases alive through app shutdown and the receiver through all collectors.
	phases := [][]string{nil}
	if j.cart != nil {
		phases = [][]string{{"k6", "app"}, {"db", "otelop"}}
	}
	for _, roles := range phases {
		drain = errors.Join(drain, j.phase(ctx, 60*time.Second, "drain", func(ctx context.Context, i int) error {
			if roles != nil && j.role(i) != roles[0] && j.role(i) != roles[1] {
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
		exported <- j.export(c, j.root, false)
	}()
	var seal error
	if j.enabled() {
		dest := filepath.Join(j.root, "otelop-0")
		seal = os.MkdirAll(dest, 0700)
		name := "otelop.duckdb"
		if drain != nil {
			name += ".unconfirmed"
		}
		if seal == nil {
			seal = j.download(ctx, len(j.nodes)-1, "seal", filepath.Join(dest, name), 18990)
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
	stop := j.stop().Unix()
	cluster := connection(j.nodes, stop)
	r, err := verify(read(j.root, "fdb-5/driver"), read(j.root, "fdb-5/pre"), cluster, stop)
	if _, e := os.Stat(filepath.Join(j.root, "node-loss.json")); e == nil {
		r.Loss = true
		err = errors.Join(err, errors.New("node loss"))
	}
	if err != nil {
		// A lost driver can leave the last export shorter than a checkpoint.
		// Recover only completed windows, never proof of the final audit.
		for i := len(rates) - 1; i >= len(r.Stages); i-- {
			dir := filepath.Join(j.root, fmt.Sprintf("progress-%d", rates[i]), "fdb-5")
			if read(dir, "ready") != cluster {
				continue
			}
			rows, e := windows(read(dir, "driver"))
			if e == nil && len(rows) == i+1 {
				r.Stages = rows
				break
			}
		}
	}
	if e := j.save("results.json", r); e != nil {
		return e
	}
	if err != nil {
		return err
	}
	for i := range j.nodes {
		if read(j.root, j.name(i)+"/ready") != cluster || strings.TrimSpace(read(j.root, j.name(i)+"/stats")) == "" {
			return fmt.Errorf("missing or stale rank %d", i)
		}
	}
	var seeds []int
	for _, line := range strings.Split(read(j.root, "fdb-5/seed"), "\n") {
		if strings.HasPrefix(line, "SEEDED ") {
			if e := json.Unmarshal([]byte(line[7:]), &seeds); e != nil {
				return e
			}
		}
	}
	n := 0
	for _, v := range seeds {
		n += v
	}
	if n != 65536 || len(seeds) != 64 {
		return errors.New("seed mismatch")
	}
	return nil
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
