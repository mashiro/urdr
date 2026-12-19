package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func sample(ctx context.Context) {
	f, err := os.Create("stats")
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()
	enc := json.NewEncoder(f)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		row := map[string]any{"time": time.Now().UnixMilli()}
		for _, name := range []string{"stat", "diskstats", "net/dev", "meminfo", "pressure/cpu"} {
			b, e := os.ReadFile("/proc/" + name)
			if e != nil {
				continue
			}
			data := string(b)
			if name == "stat" {
				data, _, _ = strings.Cut(data, "\n")
			}
			if name == "diskstats" {
				var disks []string
				for _, line := range strings.Split(data, "\n") {
					if strings.Contains(line, "nvme") {
						disks = append(disks, line)
					}
				}
				data = strings.Join(disks, "\n")
			}
			row[name] = data
		}
		paths, _ := filepath.Glob("/proc/[0-9]*/stat")
		for _, path := range paths {
			b, err := os.ReadFile(path)
			if err != nil {
				continue
			}
			fields := strings.Fields(string(b))
			if len(fields) < 24 {
				continue
			}
			switch fields[1] {
			case "(fdbserver)", "(postgres)", "(fdbload)", "(load)", "(k6)", "(otelop)", "(otelcol)":
				row[fields[0]] = []string{fields[1], fields[13], fields[14], fields[23]}
			}
		}
		if enc.Encode(row) != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// export only reads text evidence. The receiver has a separate close barrier.
func export() error {
	files, err := evidence()
	if err != nil {
		return err
	}
	z := gzip.NewWriter(os.Stdout)
	if err := json.NewEncoder(z).Encode(files); err != nil {
		return err
	}
	return z.Close()
}

// logTail is how much of the end of one process's output is kept.
const logTail = 256 << 10

// evidence collects the text files of the working directory. The output
// of every process comes along, so that one that stalls or exits can be
// explained after its host is gone.
func evidence() (map[string]string, error) {
	files := map[string]string{}
	names := []string{"ready", "driver", "stats", "start"}
	for _, pattern := range []string{"pre-*.json", "status/*.json", "*.log"} {
		found, _ := filepath.Glob(pattern)
		names = append(names, found...)
	}
	for _, name := range names {
		b, err := os.ReadFile(name)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if name == "stats" {
			b = b[:bytes.LastIndexByte(b, '\n')+1]
		}
		if strings.HasSuffix(name, ".log") && len(b) > logTail {
			b = b[len(b)-logTail:]
		}
		files[name] = string(b)
	}
	return files, nil
}
