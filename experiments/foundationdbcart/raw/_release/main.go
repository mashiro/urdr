// Command release tests delayed reclamation in a disposable FDB container.
package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

type held struct {
	file *os.File
	due  time.Time
}

type probe struct {
	pattern string
	out     io.Writer
	files   map[string]*held
	next    time.Time
}

func newProbe(root string, out io.Writer) *probe {
	return &probe{pattern: filepath.Join(root, "storage-*.rocksdb", "*.sst"), out: out, files: make(map[string]*held)}
}

func (p *probe) poll(now time.Time) error {
	paths, err := filepath.Glob(p.pattern)
	if err != nil {
		return err
	}
	for _, path := range paths {
		if p.files[path] != nil {
			continue
		}
		f, err := os.Open(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		p.files[path] = &held{file: f}
	}
	var first string
	for path, h := range p.files {
		if h.due.IsZero() {
			_, err := os.Stat(path)
			if err == nil {
				continue
			}
			if !os.IsNotExist(err) {
				return err
			}
			h.due = now.Add(3 * time.Second)
		}
		if !now.Before(h.due) && (first == "" || path < first) {
			first = path
		}
	}
	if first == "" || now.Before(p.next) {
		return nil
	}
	h := p.files[first]
	info, err := h.file.Stat()
	if err != nil {
		return err
	}
	start := time.Now().UnixMicro()
	if err := h.file.Close(); err != nil {
		return err
	}
	delete(p.files, first)
	p.next = now.Add(500 * time.Millisecond)
	_, err = fmt.Fprintf(p.out, "RELEASE %d %d %d %s\n", start, time.Now().UnixMicro(), info.Size(), first)
	return err
}

func main() {
	p := newProbe("/tmp/data", os.Stdout)
	for {
		if err := p.poll(time.Now()); err != nil {
			panic(err)
		}
		time.Sleep(125 * time.Millisecond)
	}
}
