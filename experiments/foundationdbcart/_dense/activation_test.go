package main

import (
	"bytes"
	"encoding/json"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
)

func (m move) target() ownerRoute {
	return ownerRoute{m.route.bucket, m.dst.source, m.dst.generation}
}

// sealed reads the permanent retirement proof independently of the destination.
func (m move) sealed() (inventory, error) {
	if !m.valid() || !m.dst.matches(m.target()) {
		return inventory{}, fenced()
	}
	result, err := m.src.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		cut, err := m.load(tx, m.src.key("cut", m.route.bucket), false)
		if err != nil || cut.Phase != "sealed" || cut.Family != len(families) {
			return nil, fenced()
		}
		return cut.Seen, nil
	})
	if err != nil {
		return inventory{}, err
	}
	return result.(inventory), nil
}

// install advances at most one bounded page per committed callback.
func (m move) install(limit int) (string, error) {
	if limit < 1 || limit > 32 {
		return "", fenced()
	}
	expected, err := m.sealed()
	if err != nil {
		return "", err
	}
	key := m.dst.key("import", m.route.bucket)
	result, err := m.dst.db.Transact(func(tx fdb.Transaction) (any, error) {
		c, err := m.load(tx, key, true)
		if err != nil || c.Expected != expected {
			return nil, fenced()
		}
		if c.Phase == "verified" {
			if c.Family != len(families) || c.Seen != expected {
				return nil, fenced()
			}
			c.Phase = "install"
			c.Seen = inventory{}
			c.Cursor = nil
		}
		switch c.Phase {
		case "install":
			if err := m.insertPage(tx, &c, limit); err != nil {
				return nil, err
			}
		case "audit":
			rows, err := m.scan(tx, m.dst, &c, limit)
			if err != nil {
				return nil, err
			}
			for _, row := range rows {
				if !bytes.Equal(tx.Get(append(m.prefix(), row.Key...)).MustGet(), row.Value) {
					return nil, fenced()
				}
			}
			if c.Family == len(families) {
				if c.Seen != expected {
					return nil, fenced()
				}
				c.Phase = "ready"
			}
		case "ready":
			return c.Phase, nil
		default:
			return nil, fenced()
		}
		return c.Phase, c.save(tx, key)
	})
	if err != nil {
		return "", err
	}
	return result.(string), nil
}

func (m move) insertPage(tx fdb.Transaction, c *checkpoint, limit int) error {
	prefix := m.prefix()
	rows := page(tx, prefix, c.Cursor, limit)
	for _, row := range rows {
		c.Cursor = row.Key
		row.Key = row.Key[len(prefix):]
		family, suffix, err := m.classify(row)
		if err != nil {
			return err
		}
		key := append(m.dst.key(families[family]), suffix...)
		if tx.Get(key).MustGet() != nil {
			return fenced()
		}
		tx.Set(key, row.Value)
		c.Seen.add(family, row)
	}
	if len(rows) < limit {
		if c.Seen != c.Expected {
			return fenced()
		}
		c.Phase = "audit"
		c.Cursor = nil
		c.Family = 0
		c.Seen = inventory{}
	}
	return nil
}

func (m move) classify(row fdb.KeyValue) (int, []byte, error) {
	for i, name := range families {
		suffix, ok := bytes.CutPrefix(row.Key, m.src.key(name))
		if !ok {
			continue
		}
		parts, err := tuple.Unpack(suffix)
		if err != nil || len(parts) == 0 || len(row.Value) > maxValue {
			return 0, nil, fenced()
		}
		id, ok := parts[0].(string)
		if !ok || !valid(id) || m.src.route(id) != m.route {
			return 0, nil, fenced()
		}
		return i, suffix, nil
	}
	return 0, nil, fenced()
}

// activate never reapplies data, even if the commit response was lost.
func (m move) activate() error {
	expected, err := m.sealed()
	if err != nil {
		return err
	}
	g, r := m.dst, m.target()
	key := g.key("import", r.bucket)
	origin := g.key("origin", r.bucket)
	proof := tuple.Tuple{r.encode(true), m.src.source, m.src.shards}.Pack()
	_, err = g.db.Transact(func(tx fdb.Transaction) (any, error) {
		var c checkpoint
		if json.Unmarshal(tx.Get(key).MustGet(), &c) != nil || !bytes.Equal(c.Binding, m.binding()) ||
			c.Expected != expected || c.Seen != expected || c.Family != len(families) || c.Cursor != nil {
			return nil, fenced()
		}
		old := tx.Get(origin).MustGet()
		if c.Phase == "active" && bytes.Equal(old, proof) {
			return nil, g.checkOwner(tx, r)
		}
		if c.Phase != "ready" || old != nil || !bytes.Equal(tx.Get(g.guardKey(r)).MustGet(), m.inactive(true)) {
			return nil, fenced()
		}
		tx.Set(origin, proof)
		tx.Set(g.guardKey(r), r.encode(true))
		c.Phase = "active"
		return nil, c.save(tx, key)
	})
	return err
}
