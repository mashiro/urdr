package main

import "testing"

func TestOfferPool(t *testing.T) {
	for _, tc := range []struct {
		flag string
		want int
	}{{"0", 128}, {"1", 512}} {
		t.Setenv("FDB_REUSE", tc.flag)
		tr := offerTransport()
		if tr.MaxIdleConnsPerHost != tc.want || tr.MaxConnsPerHost != 0 || tr.MaxIdleConns != 0 {
			t.Fatal("unexpected offer pool", tc.flag)
		}
	}
}

func TestBoundedOffer(t *testing.T) {
	for _, tc := range []struct {
		flag string
		want int
	}{{"1", 128}, {"192", 192}, {"320", 320}} {
		t.Setenv("FDB_BOUNDED_OFFER", tc.flag)
		tr := offerTransport()
		if tr.MaxConnsPerHost != tc.want || tr.MaxIdleConnsPerHost != tc.want {
			t.Errorf("flag %s: active %d, idle %d, want %d", tc.flag, tr.MaxConnsPerHost, tr.MaxIdleConnsPerHost, tc.want)
		}
	}
}
