package main

import (
	"bytes"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

// register and freeze are fixture operations. A retired key is never cleared.
func (g *gateway) register(r ownerRoute) error {
	if !g.matches(r) {
		return fenced()
	}
	_, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		key := g.guardKey(r)
		if tx.Get(key).MustGet() != nil {
			return nil, fenced()
		}
		tx.Set(key, r.encode(true))
		return nil, nil
	})
	return err
}

func (g *gateway) freeze(r ownerRoute) error {
	if !g.matches(r) {
		return fenced()
	}
	retired := r
	retired.generation++
	_, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		key := g.guardKey(r)
		if !bytes.Equal(tx.Get(key).MustGet(), r.encode(true)) {
			return nil, fenced()
		}
		tx.Set(key, retired.encode(false))
		return nil, nil
	})
	return err
}
