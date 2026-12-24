package store_test

import (
	"encoding/base64"
	"math"
	"strings"
	"testing"

	"github.com/mashiro/urdr/store"
)

func TestPositionKeepsAnyOrderKey(t *testing.T) {
	seen := map[string]bool{}
	for _, want := range []store.Position{
		{Source: "orders/eu", Shard: 0, Key: "\x00"},
		{Source: "orders/eu", Shard: 0, Key: "\x00\x00"},
		{Source: "orders/eu", Shard: 1, Key: "\x00"},
		{Source: "orders", Shard: 0, Key: "\x00"},
		{Source: "日本", Shard: 255, Key: strings.Repeat("\xff", 12)},
		{Source: "a", Shard: 256, Key: "7:19"},
		{Source: strings.Repeat("s", store.MaxSource), Shard: store.MaxShards - 1, Key: strings.Repeat("k", store.MaxKey)},
		{Source: "a", Shard: store.MaxShards - 1, Key: "/%.\n"},
	} {
		value := want.String()
		if seen[value] {
			t.Errorf("%+v shares %q with another position", want, value)
		}
		seen[value] = true
		if strings.ContainsAny(value, "/%\n \"") {
			t.Errorf("%q needs escaping in a state key", value)
		}
		if got, err := store.ParsePosition(value); err != nil || got != want {
			t.Errorf("ParsePosition(%+v) = %+v, %v", want, got, err)
		}
	}
}

func TestPositionOfNoEventIsEmpty(t *testing.T) {
	if got := (store.Position{Source: "a", Shard: 3}).String(); got != "" {
		t.Errorf("a position without a key = %q", got)
	}
	if got, err := store.ParsePosition(""); err != nil || got != (store.Position{}) {
		t.Errorf("ParsePosition of nothing = %+v, %v", got, err)
	}
}

// A store with keys of one length would notice a missing byte itself. The
// others need the position to tell.
func TestPositionRefusesDamage(t *testing.T) {
	value := store.Position{Source: "shop", Shard: 300, Key: "abcdefghijkl"}.String()
	other := store.Position{Source: "store", Shard: 300, Key: "abcdefghijkl"}.String()
	refuse := func(name, bad string) {
		t.Helper()
		if got, err := store.ParsePosition(bad); err == nil {
			t.Errorf("%s: accepted %q as %+v", name, bad, got)
		}
	}
	for n := 1; n < len(value); n++ {
		refuse("cut", value[:n])
	}
	for i := range value {
		for _, c := range "Aa0_." {
			if bad := value[:i] + string(c) + value[i+1:]; bad != value {
				refuse("changed", bad)
			}
		}
	}
	refuse("longer", value+"A")
	refuse("longer", value+"\n")
	refuse("part added", value+".AA")
	refuse("another source", other[:strings.LastIndexByte(other, '.')]+value[strings.LastIndexByte(value, '.'):])
	refuse("no source", store.Position{Shard: 1, Key: "a"}.String())
	refuse("no shard", store.Position{Source: "shop", Shard: -1, Key: "a"}.String())
	refuse("shard too large", store.Position{Source: "shop", Shard: store.MaxShards, Key: "a"}.String())
	refuse("shard beyond any number", store.Position{Source: "shop", Shard: math.MaxInt, Key: "a"}.String())
	refuse("key too long", store.Position{Source: "shop", Key: strings.Repeat("k", store.MaxKey+1)}.String())
	refuse("source too long", store.Position{Source: strings.Repeat("s", store.MaxSource+1), Key: "a"}.String())
	refuse("former format", "s1."+base64.RawURLEncoding.EncodeToString([]byte("shop"))+"."+base64.RawURLEncoding.EncodeToString([]byte("3:42")))
	refuse("text", "3:42")
}

// A position is a part of keys that have limits of their own: a receipt is one
// entry of a PostgreSQL index, and the state key of a step also holds the names
// of the reactor and of the step, here of the longest in ASCII.
func TestTheLongestPositionFitsTheKeysThatHoldOne(t *testing.T) {
	const indexEntry = 2704 - 16 // PostgreSQL allows so much, with a tuple header.
	longest := store.Position{Source: strings.Repeat("s", store.MaxSource), Shard: store.MaxShards - 1, Key: strings.Repeat("k", store.MaxKey)}.String()
	if step := len("step///") + 512 + len(longest) + store.MaxStepName; step > indexEntry {
		t.Errorf("the state key of a step has up to %d bytes, and an index entry %d", step, indexEntry)
	}
}

// Text from a client is refused before it is decoded.
func TestParsePositionDoesNotDecodeLongText(t *testing.T) {
	long := store.Position{Source: "shop", Key: strings.Repeat("k", 1<<20)}.String()
	if n := testing.AllocsPerRun(10, func() {
		if _, err := store.ParsePosition(long); err == nil {
			t.Error("accepted a key of 1 MiB")
		}
	}); n > 2 {
		t.Errorf("refusing long text allocates %v times", n)
	}
}
