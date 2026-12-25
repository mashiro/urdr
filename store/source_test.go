package store_test

import (
	"encoding/base64"
	"math"
	"strings"
	"testing"

	"github.com/mashiro/urdr/internal/scoped"
	"github.com/mashiro/urdr/store"
)

func TestPositionKeepsAnyOrderKey(t *testing.T) {
	seen := map[string]bool{}
	for _, want := range []store.Position{
		{Source: "orders/eu", Epoch: "first", Shard: 0, Key: "\x00"},
		{Source: "orders/eu", Epoch: "second", Shard: 0, Key: "\x00"},
		{Source: "orders/eu", Epoch: "first", Shard: 0, Key: "\x00\x00"},
		{Source: "orders/eu", Epoch: "first", Shard: 1, Key: "\x00"},
		{Source: "orders", Epoch: "first", Shard: 0, Key: "\x00"},
		{Source: "日本", Epoch: "first", Shard: 255, Key: strings.Repeat("\xff", 12)},
		{Source: "a", Epoch: "first", Shard: 256, Key: "7:19"},
		{Source: strings.Repeat("s", store.MaxSource), Epoch: strings.Repeat("e", store.MaxEpoch), Shard: store.MaxShards - 1, Key: strings.Repeat("k", store.MaxKey)},
		{Source: "a", Epoch: "first", Shard: store.MaxShards - 1, Key: "/%.\n"},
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
	if got := (store.Position{Source: "a", Epoch: "first", Shard: 3}).String(); got != "" {
		t.Errorf("a position without a key = %q", got)
	}
	if got, err := store.ParsePosition(""); err != nil || got != (store.Position{}) {
		t.Errorf("ParsePosition of nothing = %+v, %v", got, err)
	}
}

// A store with keys of one length would notice a missing byte itself. The
// others need the position to tell.
func TestPositionRefusesDamage(t *testing.T) {
	value := store.Position{Source: "shop", Epoch: "first", Shard: 300, Key: "abcdefghijkl"}.String()
	other := store.Position{Source: "store", Epoch: "first", Shard: 300, Key: "abcdefghijkl"}.String()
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
	refuse("no source", store.Position{Epoch: "first", Shard: 1, Key: "a"}.String())
	refuse("no epoch", store.Position{Source: "shop", Shard: 1, Key: "a"}.String())
	refuse("no shard", store.Position{Source: "shop", Epoch: "first", Shard: -1, Key: "a"}.String())
	refuse("shard too large", store.Position{Source: "shop", Epoch: "first", Shard: store.MaxShards, Key: "a"}.String())
	refuse("shard beyond any number", store.Position{Source: "shop", Epoch: "first", Shard: math.MaxInt, Key: "a"}.String())
	refuse("key too long", store.Position{Source: "shop", Epoch: "first", Key: strings.Repeat("k", store.MaxKey+1)}.String())
	refuse("epoch too long", store.Position{Source: "shop", Epoch: strings.Repeat("e", store.MaxEpoch+1), Key: "a"}.String())
	refuse("source too long", store.Position{Source: strings.Repeat("s", store.MaxSource+1), Epoch: "first", Key: "a"}.String())
	encoded := base64.RawURLEncoding.EncodeToString
	refuse("former format", "s1."+encoded([]byte("shop"))+"."+encoded([]byte("3:42")))
	refuse("former format", scoped.Encode("p1", "shop", []byte("\x03a")))
	refuse("epoch without an end", scoped.Encode("p2", "shop", []byte("\x09first\x03a")))
	refuse("epoch with a longer number", scoped.Encode("p2", "shop", []byte("\x85\x00first\x03a")))
	refuse("text", "3:42")
}

func TestEpochNames(t *testing.T) {
	a, b := store.NewEpoch(), store.NewEpoch()
	if a == b || !store.ValidEpoch(a) || !store.ValidEpoch(b) {
		t.Fatal(a, b)
	}
	for _, bad := range []string{"", "2", "2026-12-24", a[1:], a + "A", "ABCDEFGHIJKL1"} {
		if store.ValidEpoch(bad) {
			t.Errorf("accepted the epoch %q", bad)
		}
	}
}

// Text from a client is refused before it is decoded.
func TestParsePositionDoesNotDecodeLongText(t *testing.T) {
	long := store.Position{Source: "shop", Epoch: "first", Key: strings.Repeat("k", 1<<20)}.String()
	if n := testing.AllocsPerRun(10, func() {
		if _, err := store.ParsePosition(long); err == nil {
			t.Error("accepted a key of 1 MiB")
		}
	}); n > 2 {
		t.Errorf("refusing long text allocates %v times", n)
	}
}
