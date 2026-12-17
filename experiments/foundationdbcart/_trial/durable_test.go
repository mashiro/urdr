package main

import "testing"

func TestReceiptIdentity(t *testing.T) {
	want := receipt{"p", "cart", 1, "sku", 1}
	for _, wrong := range []receipt{
		{"x", "cart", 1, "sku", 1}, {"p", "x", 1, "sku", 1},
		{"p", "cart", 2, "sku", 1}, {"p", "cart", 1, "x", 1}, {"p", "cart", 1, "sku", 2},
	} {
		pending := map[string]receipt{"p": want}
		if matchReceipt(pending, wrong) == nil || matchReceipt(pending, want) != nil || matchReceipt(pending, want) == nil {
			t.Fatal(wrong)
		}
	}
}
