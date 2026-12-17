//go:build densesystem

package main

import (
	"encoding/json"
	"maps"
	"testing"

	"github.com/mashiro/urdr/internal/loadcart"
)

func TestHybridCartSnapshot(t *testing.T) {
	for _, c := range []loadcart.State{{}, {Lines: map[string]int32{}}, {Items: 9, Lines: map[string]int32{"sku-0": 1, "日本語": 2, "": 6}}, {Items: -3, Lines: map[string]int32{"special\x00": -3}}} {
		data, err := encodeCart(c)
		if err != nil {
			t.Fatal(err)
		}
		got, err := decodeCart(data)
		if err != nil || got.Items != c.Items || !maps.Equal(got.Lines, c.Lines) || (c.Lines == nil) != (got.Lines == nil) {
			t.Fatal(got, err)
		}
		for n := range len(data) {
			if _, err := decodeCart(data[:n]); err == nil {
				t.Fatal("accepted truncated cart", n)
			}
		}
		if _, err := decodeCart(append(data, 0)); err == nil {
			t.Fatal("accepted trailing bytes")
		}
		if got.Lines != nil {
			got.Lines["later"] = 77
			restored, err := decodeCart(data)
			if err != nil || !maps.Equal(restored.Lines, c.Lines) {
				t.Fatal("snapshot mutated", restored, err)
			}
		}
	}
}

func TestHybridBadCartSnapshot(t *testing.T) {
	for _, data := range [][]byte{
		{0, 0, 0, 0, 128},
		{0, 0, 0, 0, 2, 255, 255, 255, 255, 255},
		{0, 0, 0, 0, 3, 0, 1, 0, 0, 0, 0, 2, 0, 0, 0},
	} {
		if _, err := decodeCart(data); err == nil {
			t.Fatalf("accepted invalid bytes %x", data)
		}
	}
}

func BenchmarkCartSnapshot(b *testing.B) {
	c := loadcart.State{Items: 8940, Lines: map[string]int32{"sku-0": 2980, "sku-1": 2980, "sku-2": 2980}}
	for _, binary := range []bool{false, true} {
		name := "json"
		if binary {
			name = "binary"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var data []byte
				var got loadcart.State
				var err error
				if binary {
					data, err = encodeCart(c)
					if err == nil {
						got, err = decodeCart(data)
					}
				} else {
					data, err = json.Marshal(c)
					if err == nil {
						err = json.Unmarshal(data, &got)
					}
				}
				if err != nil || got.Items != c.Items {
					b.Fatal(got, err)
				}
			}
		})
	}
}
