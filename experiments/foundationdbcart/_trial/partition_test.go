package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPartitionAudit(t *testing.T) {
	for mode, want := range map[string]string{
		"clean":     "",
		"duplicate": "receipt mismatch",
		"missing":   "receipts=1",
		"swap":      "receipt mismatch",
		"history":   "history mismatch",
		"outcome":   "outcome mismatch",
		"tail":      "invalid feed order",
		"short":     "scratch row",
		"limit":     "scratch limit",
		"hot":       "partition too hot",
	} {
		t.Run(mode, func(t *testing.T) {
			var dir string
			t.Cleanup(func() {
				if _, err := os.Stat(dir); !os.IsNotExist(err) {
					t.Errorf("scratch still present: %v", err)
				}
			})
			p := newPartitions(t)
			dir = filepath.Dir(p.files[0].file.Name())
			if mode == "hot" {
				for _, b := range p.files {
					b.events = 32768
				}
			}
			var err error
			var receipts int
			synthetic(t, 1000, func(row auditRow) {
				if err != nil {
					return
				}
				if row.Kind == 'r' {
					receipts++
					if receipts == 1 {
						switch mode {
						case "duplicate":
							err = p.add(row)
						case "missing":
							return
						case "swap":
							row.SKU = "other"
						}
					}
				}
				if mode == "history" && row.Kind == 'e' {
					row.Value[10] ^= 1
				}
				if mode == "outcome" && row.Kind == 'o' {
					row.Value[0] ^= 1
				}
				if mode == "tail" && row.Kind == 'L' {
					row.Key[1] = 0
					row.Key[8] = 0
				}
				if mode == "limit" {
					p.remaining = 0
				}
				if err == nil {
					err = p.add(row)
				}
			})
			if mode == "short" {
				for _, part := range p.files {
					if part.rows > 0 {
						if e := part.buf.Flush(); e != nil {
							t.Fatal(e)
						}
						if e := os.Truncate(part.file.Name(), 0); e != nil {
							t.Fatal(e)
						}
						break
					}
				}
			}
			if err == nil {
				_, err = p.compare(nil)
			}
			if (err == nil) != (want == "") || err != nil && !strings.Contains(err.Error(), want) {
				t.Fatalf("%s: %v", mode, err)
			}
		})
	}
}
