package main

import (
	"encoding/binary"
	"fmt"
	"slices"
)

type result struct {
	c    command
	rows []record
}

// audit rebuilds the expected namespace from acknowledged positions and
// checks stream order independently of client completion order.
func (s space) audit(results []result, db map[string]string) error {
	want := map[string]string{}
	counts := map[byte]uint64{}
	var keys []string
	for _, r := range results {
		c := r.c
		if len(r.rows) != len(c.streams) || len(r.rows) == 0 {
			return fmt.Errorf("missing reply for %d", c.id)
		}
		k := s.source + "o" + number(uint64(c.streams[0])) + number(c.id)
		if _, exists := want[k]; exists {
			return fmt.Errorf("duplicate command %d", c.id)
		}
		saved, e := s.restore(c, db[k])
		if e != nil || !slices.Equal(saved.rows, r.rows) {
			return fmt.Errorf("outcome mismatch %d", c.id)
		}
		want[k] = db[k]
		for i, row := range r.rows {
			if s.sparse && int(binary.BigEndian.Uint16([]byte(row.pos[10:]))) != i {
				return fmt.Errorf("ordinal mismatch %d", c.id)
			}
			if _, exists := want[row.key()]; exists {
				return fmt.Errorf("duplicate position %x", row.key())
			}
			data := c.envelope(i, row.version)
			want[row.key()] = data
			want[s.source+"e"+data[:16]] = data + row.pos
			keys = append(keys, row.key())
		}
	}
	slices.Sort(keys)
	heads := map[string]uint64{}
	for _, k := range keys {
		data := want[k]
		h := s.source + "h" + data[:8]
		heads[h]++
		if decode(data[8:]) != heads[h] {
			return fmt.Errorf("stream order at %x", k)
		}
		want[h] = number(heads[h])
		if !s.sparse {
			j := k[len(s.source)+1]
			counts[j]++
			if decode(k[len(k)-8:]) != counts[j] {
				return fmt.Errorf("dense gap at %x", k)
			}
			want[lane{s.source, j}.counter()] = number(counts[j])
		}
	}
	for k, v := range want {
		if db[k] != v {
			return fmt.Errorf("wrong or missing key %x", k)
		}
	}
	if len(db) != len(want) {
		return fmt.Errorf("unexpected keys: got %d want %d", len(db), len(want))
	}
	return nil
}
