package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
)

// move holds immutable inputs supplied again on every restart.
type move struct {
	src, dst *gateway
	route    ownerRoute
	id       string
}

type inventory struct {
	Counts [3]uint64
	Digest [32]byte
}

type checkpoint struct {
	Binding  []byte
	Phase    string
	Family   int
	Cursor   []byte
	Seen     inventory
	Expected inventory
}

var families = [...]string{"head", "history", "outcome"}

func (m move) binding() []byte {
	return tuple.Tuple{m.src.domain, m.src.typ, m.src.shards, m.route.encode(true), m.id, m.dst.source, m.dst.shards, m.dst.generation}.Pack()
}

func (m move) prefix() fdb.Key { return m.dst.key("stage", m.route.bucket, "rows") }

func (m move) inactive(target bool) []byte {
	r := m.route
	r.generation++
	if target {
		r.source = m.dst.source
	}
	return r.encode(false)
}

func (c checkpoint) save(tx fdb.Transaction, key fdb.Key) error {
	raw, err := json.Marshal(c)
	if err == nil {
		tx.Set(key, raw)
	}
	return err
}

func (m move) load(tx fdb.ReadTransaction, key fdb.Key, target bool) (checkpoint, error) {
	var c checkpoint
	g := m.src
	if target {
		g = m.dst
	}
	if !bytes.Equal(tx.Get(g.guardKey(m.route)).MustGet(), m.inactive(target)) ||
		json.Unmarshal(tx.Get(key).MustGet(), &c) != nil || !bytes.Equal(c.Binding, m.binding()) {
		return c, fenced()
	}
	return c, nil
}

func (m move) valid() bool {
	return m.src.matches(m.route) && valid(m.id) && valid(m.dst.source) &&
		m.src.source != m.dst.source && m.src.domain == m.dst.domain &&
		m.src.typ == m.dst.typ && m.dst.generation == m.route.generation+1
}

// begin is the only operation allowed to retire an active bucket.
func (m move) begin() error {
	if !m.valid() {
		return fenced()
	}
	key := m.src.key("cut", m.route.bucket)
	_, err := m.src.db.Transact(func(tx fdb.Transaction) (any, error) {
		if tx.Get(key).MustGet() != nil {
			_, err := m.load(tx, key, false)
			return nil, err
		}
		if tx.Get(m.src.key("origin", m.route.bucket)).MustGet() != nil {
			return nil, fenced()
		}
		if err := m.src.checkOwner(tx, m.route); err != nil {
			return nil, err
		}
		tx.Set(m.src.guardKey(m.route), m.inactive(false))
		c := checkpoint{Binding: m.binding(), Phase: "manifest"}
		return nil, c.save(tx, key)
	})
	return err
}

// step advances a previously reserved move. A retry rechecks durable state.
func (m move) step(limit int) (string, error) {
	if limit < 1 || limit > 32 || !m.valid() {
		return "", fenced()
	}
	key := m.src.key("cut", m.route.bucket)
	result, err := m.src.db.Transact(func(tx fdb.Transaction) (any, error) {
		c, err := m.load(tx, key, false)
		if err != nil || c.Phase == "sealed" {
			return c, err
		}
		if c.Phase != "manifest" {
			return nil, fenced()
		}
		if _, err = m.scan(tx, m.src, &c, limit); err != nil {
			return nil, err
		}
		if c.Family == len(families) {
			c.Phase = "sealed"
		}
		return c, c.save(tx, key)
	})
	if err != nil {
		return "", err
	}
	cut := result.(checkpoint)
	if cut.Phase != "sealed" {
		return cut.Phase, nil
	}
	return m.transfer(cut.Seen, limit)
}

func (m move) transfer(expected inventory, limit int) (string, error) {
	key := m.dst.key("import", m.route.bucket)
	// Capture the exact previous checkpoint before fetching a source page.
	result, err := m.dst.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		return tx.Get(key).MustGet(), nil
	})
	if err != nil {
		return "", err
	}
	prior := result.([]byte)
	var next checkpoint
	var rows []fdb.KeyValue
	if prior != nil {
		if json.Unmarshal(prior, &next) != nil || !bytes.Equal(next.Binding, m.binding()) || next.Expected != expected {
			return "", fenced()
		}
		if next.Phase == "copy" {
			batch, err := m.fetch(next, limit)
			if err != nil {
				return "", err
			}
			next, rows = batch.state, batch.rows
		}
	}
	result, err = m.dst.db.Transact(func(tx fdb.Transaction) (any, error) {
		if !bytes.Equal(tx.Get(key).MustGet(), prior) {
			return "retry", nil
		}
		if prior == nil {
			guard := m.dst.guardKey(m.route)
			if tx.Get(guard).MustGet() != nil {
				return nil, fenced()
			}
			tx.Set(guard, m.inactive(true))
			c := checkpoint{Binding: m.binding(), Phase: "copy", Expected: expected}
			return c.Phase, c.save(tx, key)
		}
		current, err := m.load(tx, key, true)
		if err != nil {
			return nil, err
		}
		switch current.Phase {
		case "verified":
			return current.Phase, nil
		case "copy":
			current = next
			for _, row := range rows {
				k := append(m.prefix(), row.Key...)
				if tx.Get(k).MustGet() != nil {
					return nil, fenced()
				}
				tx.Set(k, row.Value)
			}
			if current.Family == len(families) {
				if current.Seen != expected {
					return nil, fenced()
				}
				current.Phase = "verify"
				current.Seen = inventory{}
				current.Cursor = nil
			}
		case "verify":
			if err := m.verify(tx, &current, limit); err != nil {
				return nil, err
			}
		default:
			return nil, fenced()
		}
		return current.Phase, current.save(tx, key)
	})
	if err != nil {
		return "", err
	}
	return result.(string), nil
}

type copyPage struct {
	state checkpoint
	rows  []fdb.KeyValue
}

func (m move) fetch(previous checkpoint, limit int) (copyPage, error) {
	result, err := m.src.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		cut, err := m.load(tx, m.src.key("cut", m.route.bucket), false)
		if err != nil || cut.Phase != "sealed" || cut.Seen != previous.Expected {
			return nil, fenced()
		}
		candidate := previous
		rows, err := m.scan(tx, m.src, &candidate, limit)
		return copyPage{candidate, rows}, err
	})
	if err != nil {
		return copyPage{}, err
	}
	return result.(copyPage), nil
}

// page uses prefixes ending in a tuple string terminator. Include even
// malformed suffixes in verification. Resume strictly after the last key.
func page(tx fdb.ReadTransaction, prefix, cursor fdb.Key, limit int) []fdb.KeyValue {
	end := bytes.Clone(prefix)
	end[len(end)-1]++
	begin := prefix
	if cursor != nil {
		begin = append(bytes.Clone(cursor), 0)
	}
	return tx.GetRange(fdb.KeyRange{Begin: begin, End: fdb.Key(end)}, fdb.RangeOptions{Limit: limit}).GetSliceOrPanic()
}

func (i *inventory) add(family int, row fdb.KeyValue) {
	i.Counts[family]++
	i.Digest = sha256.Sum256(tuple.Tuple{i.Digest[:], []byte(row.Key), row.Value}.Pack())
}

func (m move) scan(tx fdb.ReadTransaction, cell *gateway, c *checkpoint, limit int) ([]fdb.KeyValue, error) {
	if c.Family < 0 || c.Family >= len(families) {
		return nil, fenced()
	}
	prefix := cell.key(families[c.Family])
	rows := page(tx, prefix, c.Cursor, limit)
	var selected []fdb.KeyValue
	for _, row := range rows {
		parts, err := tuple.Unpack(row.Key[len(prefix):])
		if err != nil || len(parts) == 0 {
			return nil, fenced()
		}
		id, ok := parts[0].(string)
		if !ok || !valid(id) || len(row.Value) > maxValue {
			return nil, fenced()
		}
		c.Cursor = row.Key
		if m.src.route(id) == m.route {
			if cell != m.src {
				row.Key = append(m.src.key(families[c.Family]), row.Key[len(prefix):]...)
			}
			selected = append(selected, row)
			c.Seen.add(c.Family, row)
		}
	}
	if len(rows) < limit {
		c.Family++
		c.Cursor = nil
	}
	return selected, nil
}

func (m move) verify(tx fdb.ReadTransaction, c *checkpoint, limit int) error {
	prefix := m.prefix()
	rows := page(tx, prefix, c.Cursor, limit)
	for _, row := range rows {
		c.Cursor = row.Key
		row.Key = row.Key[len(prefix):]
		family, _, err := m.classify(row)
		if err != nil {
			return err
		}
		c.Seen.add(family, row)
	}
	if len(rows) < limit {
		if c.Seen != c.Expected {
			return fenced()
		}
		c.Phase = "verified"
	}
	return nil
}
