package main

import (
	"encoding/binary"
	"fmt"
	"maps"
	"sync"
)

// ownership models the active transaction per shard at two closed-loop
// workers. A second worker waits for the first before starting FDB reads.
type ownership [64]sync.Mutex

func (o *ownership) gate(c command) *sync.Mutex {
	return &o[route(c.streams[0])]
}

func (s space) auditOwned(results []result, db map[string]string) error {
	if !s.sparse {
		return s.audit(results, db)
	}
	counts := map[lane]uint64{}
	for _, r := range results {
		for _, row := range r.rows {
			counts[row.lane]++
		}
	}
	data := maps.Clone(db)
	for l, n := range counts {
		v := db[l.counter()]
		if len(v) != 8 || binary.LittleEndian.Uint64([]byte(v)) != n {
			return fmt.Errorf("wrong event total on shard %d", l.shard)
		}
		delete(data, l.counter())
	}
	return s.audit(results, data)
}
