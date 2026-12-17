package main

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/fnv"
	"math"
	"strconv"
)

type space struct {
	source string
	sparse bool
}
type lane struct {
	source string
	shard  byte
}
type record struct {
	lane
	pos     string
	version uint64
}
type command struct {
	id      uint64
	streams []uint32
}

func route(id uint32) byte {
	h := fnv.New32a()
	h.Write([]byte("cart\x00" + strconv.FormatUint(uint64(id), 10)))
	return byte(h.Sum32() % 64)
}
func number(v uint64) string { return string(binary.BigEndian.AppendUint64(nil, v)) }
func decode(v string) uint64 { return binary.BigEndian.Uint64([]byte(v)) }
func ordinal(i int) (uint16, error) {
	if i < 0 || i > math.MaxUint16 {
		return 0, errors.New("ordinal overflow")
	}
	return uint16(i), nil
}
func (l lane) prefix() string  { return l.source + "L" + string(l.shard) }
func (l lane) counter() string { return l.source + "c" + string(l.shard) }
func (r record) key() string   { return r.prefix() + r.pos }
func (l lane) after(r record) (string, error) {
	if l != r.lane {
		return "", errors.New("cursor belongs to another lane")
	}
	return r.key() + "\x00", nil
}

const hole = "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"

type mutation struct {
	key, value string
	// Offset is positive for a stamped key, negative for a stamped value.
	// Zero is an ordinary set. All placeholders follow a nonempty prefix.
	offset int
}

func fill(v string, i int, stamp string) string { return v[:i] + stamp + v[i+10:] }
func (m mutation) resolve(stamp string) (string, string) {
	if m.offset > 0 {
		return fill(m.key, m.offset, stamp), m.value
	}
	if m.offset < 0 {
		return m.key, fill(m.value, -m.offset, stamp)
	}
	return m.key, m.value
}

type batch struct {
	writes         []mutation
	outcome        string
	rows           []record
	replay, sparse bool
}

func (b batch) saved(stamp string) string {
	if b.sparse && !b.replay {
		return fill(b.outcome, 32, stamp)
	}
	return b.outcome
}
func (b batch) resolved(stamp string) []record {
	rows := append([]record(nil), b.rows...)
	if b.sparse && !b.replay {
		for i := range rows {
			rows[i].pos = stamp + rows[i].pos[10:]
		}
	}
	return rows
}

func (c command) digest() string {
	h := sha256.New()
	h.Write([]byte("add"))
	for _, id := range c.streams {
		h.Write([]byte(number(uint64(id))))
	}
	return string(h.Sum(nil))
}
func (c command) envelope(i int, v uint64) string {
	return number(uint64(c.streams[i])) + number(v) + number(c.id) + number(uint64(i)) + string(make([]byte, 128))
}

type read func(string) (string, error)

func (get read) current(key string) (uint64, error) {
	v, e := get(key)
	if e != nil || v == "" {
		return 0, e
	}
	if len(v) != 8 {
		return 0, errors.New("bad integer")
	}
	return decode(v), nil
}

func (s space) restore(c command, v string) (batch, error) {
	width, base := 16, 32
	if s.sparse {
		width, base = 10, 42
	}
	if len(v) != base+width*len(c.streams) || v[:32] != c.digest() {
		return batch{}, errors.New("invalid outcome or command mismatch")
	}
	b := batch{outcome: v, replay: true, sparse: s.sparse}
	for i, id := range c.streams {
		at := base + i*width
		pos := v[at+8 : at+width]
		if s.sparse {
			pos = v[32:42] + pos
		}
		b.rows = append(b.rows, record{lane{s.source, route(id)}, pos, decode(v[at:])})
	}
	return b, nil
}

// plan only stages mutations. The caller must discard the entire batch on conflict.
func (s space) plan(c command, get read, expected map[uint32]uint64) (batch, error) {
	if len(c.streams) == 0 || len(c.streams) > 256 {
		return batch{}, errors.New("trial batch size")
	}
	heads := map[uint32]uint64{}
	for _, id := range c.streams {
		if _, ok := heads[id]; ok {
			continue
		}
		v, e := get.current(s.source + "h" + number(uint64(id)))
		if e != nil {
			return batch{}, e
		}
		heads[id] = v
	}
	key := s.source + "o" + number(uint64(c.streams[0])) + number(c.id)
	prior, e := get(key)
	if e != nil {
		return batch{}, e
	}
	if prior != "" {
		return s.restore(c, prior)
	}
	for id, v := range heads {
		if expected != nil && expected[id] != v {
			return batch{}, errors.New("stale head")
		}
	}
	counters := map[lane]uint64{}
	b := batch{sparse: s.sparse}
	out := []byte(c.digest())
	outcomeOffset := 0
	if s.sparse {
		out = append(out, hole...)
		outcomeOffset = -32
	}
	for i, id := range c.streams {
		l := lane{s.source, route(id)}
		if heads[id] >= math.MaxInt64 {
			return batch{}, errors.New("version overflow")
		}
		heads[id]++
		v := heads[id]
		out = binary.BigEndian.AppendUint64(out, v)
		history := s.source + "e" + number(uint64(id)) + number(v)
		data := c.envelope(i, v)
		var pos string
		var ko, vo int
		if s.sparse {
			n, err := ordinal(i)
			if err != nil {
				return batch{}, err
			}
			suffix := binary.BigEndian.AppendUint16(nil, n)
			out = append(out, suffix...)
			pos = hole + string(suffix)
			ko, vo = len(l.prefix()), -len(data)
		} else {
			q, ok := counters[l]
			if !ok {
				q, e = get.current(l.counter())
				if e != nil {
					return batch{}, e
				}
			}
			if q == math.MaxUint64 {
				return batch{}, errors.New("sequence overflow")
			}
			counters[l] = q + 1
			pos = number(q + 1)
			out = append(out, pos...)
		}
		r := record{l, pos, v}
		b.rows = append(b.rows, r)
		b.writes = append(b.writes, mutation{r.key(), data, ko}, mutation{history, data + pos, vo})
	}
	for id, v := range heads {
		b.writes = append(b.writes, mutation{s.source + "h" + number(uint64(id)), number(v), 0})
	}
	for l, q := range counters {
		b.writes = append(b.writes, mutation{l.counter(), number(q), 0})
	}
	b.outcome = string(out)
	b.writes = append(b.writes, mutation{key, b.outcome, outcomeOffset})
	return b, nil
}
