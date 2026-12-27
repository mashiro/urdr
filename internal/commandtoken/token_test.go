package commandtoken_test

import (
	"encoding/base64"
	"encoding/binary"
	"reflect"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/store"
)

func position(source, epoch string, shard int, key string) string {
	return store.Position{Source: source, Epoch: epoch, Shard: shard, Key: key}.String()
}

func ranges(source, epoch string) []commandtoken.Range {
	return []commandtoken.Range{
		commandtoken.Appended(store.StreamRef{Type: "cart", ID: "a"}, 3, 2, position(source, epoch, 0, "0:7")),
		commandtoken.Appended(store.StreamRef{Type: "stock", ID: "日本"}, 1, 1, position(source, epoch, store.MaxShards-1, strings.Repeat("\xff", store.MaxKey))),
	}
}

func TestRangesReturnsEveryRange(t *testing.T) {
	t.Parallel()
	i := commandtoken.NewIssuer("shop", "epoch")
	want := ranges("shop", "epoch")
	token := i.Issue(i.Epoch(), want...)
	got, err := i.Ranges(token)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal(got, err)
	}
	if again := i.Issue(i.Epoch(), want...); again != token {
		t.Fatalf("issued %q and then %q", token, again)
	}
	// One stream without events does not appear.
	want[0].First = want[0].Last + 1
	if got, err := i.Ranges(i.Issue(i.Epoch(), want...)); err != nil || !reflect.DeepEqual(got, want[1:]) {
		t.Fatal(got, err)
	}
	if got, err := i.Ranges(i.Issue(i.Epoch())); err != nil || len(got) != 0 {
		t.Fatal(got, err)
	}
}

func TestParseStopsAfterTwoRanges(t *testing.T) {
	issuer := commandtoken.NewIssuer("shop", "epoch")
	first := ranges("shop", "epoch")[0]
	allocations := func(n int) float64 {
		t.Helper()
		extra := make([]commandtoken.Range, n)
		for i := range extra {
			extra[i] = first
		}
		token := issuer.Issue(issuer.Epoch(), extra...)
		if _, err := commandtoken.Parse(token); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("Parse with %d ranges returned %v", n, err)
		}
		return testing.AllocsPerRun(5, func() { _, _ = commandtoken.Parse(token) })
	}
	// Decoding the body takes one allocation regardless of its length.
	// No extra range should cause the parser to build another position.
	if short, long := allocations(3), allocations(32); long > short {
		t.Fatalf("extra ranges increased allocations from %g to %g", short, long)
	}
}

func TestRangesRefusesOtherText(t *testing.T) {
	t.Parallel()
	i := commandtoken.NewIssuer("shop", "epoch")
	token := i.Issue(i.Epoch(), ranges("shop", "epoch")...)
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(token, "c4."))
	if err != nil {
		t.Fatal(err)
	}
	encode := func(raw []byte) string { return "c4." + base64.RawURLEncoding.EncodeToString(raw) }
	for name, bad := range map[string]string{
		"empty":          "",
		"event position": position("shop", "epoch", 0, "0:7"),
		"another format": "c3." + token[3:],
		"cut":            token[:len(token)-1],
		"another source": commandtoken.NewIssuer("other", "epoch").Issue("epoch", ranges("other", "epoch")...),
		"three ranges":   i.Issue("epoch", append(ranges("shop", "epoch"), ranges("shop", "epoch")...)...),
		"trailing byte":  encode(append(raw[:len(raw):len(raw)], 0)),
		"cut key":        encode(raw[:len(raw)-1]),
	} {
		if got, err := i.Ranges(bad); connect.CodeOf(err) != connect.CodeInvalidArgument || cellatomic.IsTokenRestored(err) {
			t.Errorf("%s: %v, %v", name, got, err)
		}
	}
	for name, old := range map[string]string{"events": i.Issue("earlier", ranges("shop", "earlier")...), "no events": i.Issue("earlier")} {
		if got, err := i.Ranges(old); !cellatomic.IsTokenRestored(err) {
			t.Errorf("%s of an earlier epoch: %v, %v", name, got, err)
		}
	}
}

// Anybody can write a token, so the limits of positions hold for its text, and its length must not decide how many ranges are made of it.
func TestParseRefusesWhatNoLogHas(t *testing.T) {
	text := func(b []byte, s string) []byte { return append(binary.AppendUvarint(b, uint64(len(s))), s...) }
	token := func(source, epoch string, shard uint64, key string, ranges int) string {
		body := text(text(nil, source), epoch)
		for range ranges {
			body = append(text(text(body, "cart"), "a"), 1, 1)
			body = text(binary.AppendUvarint(body, shard), key)
		}
		return "c4." + base64.RawURLEncoding.EncodeToString(body)
	}
	longest := token(strings.Repeat("s", store.MaxSource), strings.Repeat("e", store.MaxEpoch), store.MaxShards-1, strings.Repeat("k", store.MaxKey), 2)
	if got, err := commandtoken.Parse(longest); err != nil || len(got.Ranges) != 2 {
		t.Fatal(got, err)
	}
	for name, bad := range map[string]string{
		"a shard beyond any log": token("shop", "epoch", store.MaxShards, "a", 1),
		"no key":                 token("shop", "epoch", 0, "", 1),
		"a long key":             token("shop", "epoch", 0, strings.Repeat("k", store.MaxKey+1), 1),
		"a long epoch":           token("shop", strings.Repeat("e", store.MaxEpoch+1), 0, "a", 1),
		"a long source":          token(strings.Repeat("s", store.MaxSource+1), "epoch", 0, "a", 1),
		"three streams":          token("shop", "epoch", 0, "a", 3),
	} {
		if got, err := commandtoken.Parse(bad); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v, %v", name, got, err)
		}
	}
	allocs := func(token string) float64 {
		return testing.AllocsPerRun(5, func() { _, _ = commandtoken.Parse(token) })
	}
	if few, many := allocs(token("shop", "epoch", 0, "a", 3)), allocs(token("shop", "epoch", 0, "a", 20_000)); many > few+10 {
		t.Errorf("%v allocations for 20,000 ranges and %v for 3", many, few)
	}
}
