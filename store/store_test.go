package store

import (
	"testing"
	"unicode/utf8"
)

func TestBoundsAreTheIDsTheFilterChooses(t *testing.T) {
	for _, tc := range []struct {
		f         StreamFilter
		from      string
		inclusive bool
		to        string
	}{
		{StreamFilter{}, "", true, ""},
		{StreamFilter{Prefix: "ab"}, "ab", true, "ac"},
		{StreamFilter{Prefix: "aé"}, "aé", true, "aê"},
		{StreamFilter{Prefix: "a\U0010FFFF"}, "a\U0010FFFF", true, "b"},
		{StreamFilter{Prefix: "\U0010FFFF"}, "\U0010FFFF", true, ""},
		{StreamFilter{Prefix: "a퟿"}, "a퟿", true, "a"},
		{StreamFilter{After: "x"}, "x", false, ""},
		{StreamFilter{Prefix: "ab", After: "aa"}, "ab", true, "ac"},
		{StreamFilter{Prefix: "ab", After: "ab1"}, "ab1", false, "ac"},
	} {
		from, inclusive, to := tc.f.Bounds()
		if from != tc.from || inclusive != tc.inclusive || to != tc.to || !utf8.ValidString(to) {
			t.Errorf("%+v: %q %v %q, want %q %v %q", tc.f, from, inclusive, to, tc.from, tc.inclusive, tc.to)
		}
	}
}
