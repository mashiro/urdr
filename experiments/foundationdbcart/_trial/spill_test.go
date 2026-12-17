package main

import (
	"bufio"
	"encoding/gob"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

const scratchLimit = 768 << 20
const skuLimit = 65536

type partitions struct {
	files        [64]*partition
	remaining    int
	last         string
	events, used int
}

type partition struct {
	file               *os.File
	buf                *bufio.Writer
	enc                *gob.Encoder
	rows, events, size int
	remaining          *int
}

func newPartitions(t *testing.T) *partitions {
	t.Helper()
	dir := t.TempDir()
	p := &partitions{remaining: scratchLimit}
	for i := range p.files {
		f, err := os.CreateTemp(dir, "cart-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := f.Close(); err != nil {
				t.Error(err)
			}
		})
		b := &partition{file: f, buf: bufio.NewWriterSize(f, 64<<10), remaining: &p.remaining}
		b.enc = gob.NewEncoder(b)
		p.files[i] = b
	}
	return p
}

func (b *partition) Write(data []byte) (int, error) {
	if len(data) > *b.remaining || b.size+len(data) > 24<<20 {
		return 0, fmt.Errorf("audit scratch limit")
	}
	*b.remaining -= len(data)
	b.size += len(data)
	return b.buf.Write(data)
}

// add preserves feed order globally and within each cart. Hashes only route rows.
func (p *partitions) add(row auditRow) error {
	var id string
	switch row.Kind {
	case 'L':
		rec := new(v.ClusterRecord)
		if len(row.Key) != 11 || string(row.Key[1:]) <= p.last || proto.Unmarshal(row.Value, rec) != nil {
			return fmt.Errorf("invalid feed order or record")
		}
		p.last = string(row.Key[1:])
		p.events++
		id = rec.GetStreamId()
	case 'r':
		id = row.Cart
	default:
		key, err := tuple.Unpack(row.Key)
		if err != nil || len(key) < 2 {
			return fmt.Errorf("invalid tuple")
		}
		id, _ = key[1].(string)
	}
	if id == "" {
		return fmt.Errorf("empty cart")
	}
	b := p.files[crc32.ChecksumIEEE([]byte(id))%uint32(len(p.files))]
	if row.Kind == 'L' {
		b.events++
		if b.events > 32768 {
			return fmt.Errorf("audit partition too hot")
		}
	}
	if b.rows == 0 {
		p.used++
	}
	b.rows++
	return b.enc.Encode(row)
}

func (p *partitions) compare(sample func()) (*comparison, error) {
	all := newComparison()
	for _, b := range p.files {
		if err := b.buf.Flush(); err != nil {
			return nil, err
		}
		if _, err := b.file.Seek(0, io.SeekStart); err != nil {
			return nil, err
		}
		dec := gob.NewDecoder(bufio.NewReaderSize(b.file, 64<<10))
		c := newComparison()
		c.totals = all.totals
		for i := range b.rows {
			var row auditRow
			if err := dec.Decode(&row); err != nil {
				return nil, fmt.Errorf("scratch row %d: %w", i, err)
			}
			if err := c.accept(row); err != nil {
				return nil, err
			}
			if sample != nil && i%10000 == 0 {
				sample()
			}
		}
		if err := dec.Decode(new(auditRow)); err != io.EOF {
			return nil, fmt.Errorf("unexpected scratch suffix: %v", err)
		}
		if err := c.finish(); err != nil {
			return nil, err
		}
		all.count += c.count
		all.streams += c.streams
		all.rejected += c.rejected
		all.units += c.units
	}
	if all.count != p.events || all.count == 0 {
		return nil, fmt.Errorf("incomplete feed")
	}
	return all, nil
}
