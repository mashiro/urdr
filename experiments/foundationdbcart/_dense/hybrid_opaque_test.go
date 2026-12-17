//go:build densesystem

package main

import (
	"encoding/hex"
	"testing"
)

func TestHybridOpaqueKeys(t *testing.T) {
	seen := make(map[string]struct{})
	for cart := range 256 {
		for version := range 128 {
			k := opaqueKey(cart, version)
			if _, err := hex.DecodeString(k); err != nil || len(k) != 32 || k != opaqueKey(cart, version) {
				t.Fatal(k, err)
			}
			if _, dup := seen[k]; dup {
				t.Fatal("repeated command ID", cart, version)
			}
			seen[k] = struct{}{}
		}
	}
}
