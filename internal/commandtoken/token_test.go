package commandtoken_test

import (
	"encoding/base64"
	"encoding/binary"
	"reflect"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/store"
)

var (
	now     = time.UnixMicro(1_750_000_000_000_000)
	expires = commandtoken.Expiry(now, time.Minute)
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

func TestVerifyReturnsEveryRange(t *testing.T) {
	t.Parallel()
	i := commandtoken.NewIssuer("shop", "epoch", make([]byte, 16))
	want := ranges("shop", "epoch")
	token := i.Issue(i.Epoch(), expires, want...)
	got, err := i.Verify(token, now)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal(got, err)
	}
	if again := i.Issue(i.Epoch(), expires, want...); again != token {
		t.Fatalf("issued %q and then %q", token, again)
	}
	// One stream without events does not appear.
	want[0].First = want[0].Last + 1
	if got, err := i.Verify(i.Issue(i.Epoch(), expires, want...), now); err != nil || !reflect.DeepEqual(got, want[1:]) {
		t.Fatal(got, err)
	}
	if got, err := i.Verify(i.Issue(i.Epoch(), expires), now); err != nil || len(got) != 0 {
		t.Fatal(got, err)
	}
}

func TestParseStopsAfterTwoRanges(t *testing.T) {
	issuer := commandtoken.NewIssuer("shop", "epoch", make([]byte, 16))
	first := ranges("shop", "epoch")[0]
	allocations := func(n int) float64 {
		t.Helper()
		extra := make([]commandtoken.Range, n)
		for i := range extra {
			extra[i] = first
		}
		token := issuer.Issue(issuer.Epoch(), expires, extra...)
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

func TestVerifyRefusesWhatItDidNotIssue(t *testing.T) {
	t.Parallel()
	key := make([]byte, 16)
	i := commandtoken.NewIssuer("shop", "epoch", key)
	token := i.Issue(i.Epoch(), expires, ranges("shop", "epoch")...)
	body, mac, _ := strings.Cut(strings.TrimPrefix(token, "c3."), ".")
	raw, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil {
		t.Fatal(err)
	}
	encode := func(raw []byte) string { return "c3." + base64.RawURLEncoding.EncodeToString(raw) + "." + mac }
	alone := i.Issue("epoch", expires, ranges("shop", "epoch")[0])
	bad := map[string]string{
		"empty":            "",
		"event position":   position("shop", "epoch", 0, "0:7"),
		"no signature":     strings.TrimSuffix(token, "."+mac),
		"short signature":  token[:len(token)-1],
		"line break":       token + "\n",
		"inner line break": "c3.\n" + token[3:],
		"another source":   commandtoken.NewIssuer("other", "epoch", key).Issue("epoch", expires, ranges("other", "epoch")...),
		"another key":      commandtoken.NewIssuer("shop", "epoch", []byte("0123456789abcdef")).Issue("epoch", expires, ranges("shop", "epoch")...),
		"earlier epoch":    i.Issue("earlier", expires, ranges("shop", "earlier")...),
		"earlier empty":    i.Issue("earlier", expires),
		"three ranges":     i.Issue("epoch", expires, append(ranges("shop", "epoch"), ranges("shop", "epoch")...)...),
		"one side missing": alone[:strings.LastIndexByte(alone, '.')+1] + mac,
		"trailing byte":    encode(append(raw[:len(raw):len(raw)], 0)),
	}
	for n := range raw {
		changed := append([]byte(nil), raw...)
		changed[n] ^= 1
		bad["changed byte "+string(rune('0'+n))] = encode(changed)
		bad["cut at "+string(rune('0'+n))] = encode(raw[:n])
	}
	for name, token := range bad {
		if got, err := i.Verify(token, now); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v, %v", name, got, err)
		}
	}
	// Parse must reject a partial final key even without checking the signature.
	if _, err := commandtoken.Parse(encode(raw[:len(raw)-1])); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("Parse with a truncated final key returned %v", err)
	}
	// The part without the second stream is well formed. Only the signature
	// shows that something is missing.
	if got, err := commandtoken.Parse(bad["one side missing"]); err != nil || len(got.Ranges) != 1 {
		t.Fatal(got, err)
	}
}

// Parse also reads text that no database signed, so the limits of positions
// hold for it, and its length must not decide how many ranges are made of it.
func TestParseRefusesWhatNoLogHas(t *testing.T) {
	text := func(b []byte, s string) []byte { return append(binary.AppendUvarint(b, uint64(len(s))), s...) }
	token := func(source, epoch string, shard uint64, key string, ranges int) string {
		body := binary.AppendUvarint(text(text(nil, source), epoch), uint64(expires.UnixMicro()))
		for range ranges {
			body = append(text(text(body, "cart"), "a"), 1, 1)
			body = text(binary.AppendUvarint(body, shard), key)
		}
		return "c3." + base64.RawURLEncoding.EncodeToString(body) + ".x"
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

func TestVerifyRefusesAfterTheQueryPeriod(t *testing.T) {
	t.Parallel()
	i := commandtoken.NewIssuer("shop", "epoch", make([]byte, 16))
	for name, token := range map[string]string{"events": i.Issue("epoch", expires, ranges("shop", "epoch")...), "no events": i.Issue("epoch", expires)} {
		if _, err := i.Verify(token, expires.Add(-time.Microsecond)); err != nil {
			t.Errorf("%s: before the end: %v", name, err)
		}
		_, err := i.Verify(token, expires)
		if connect.CodeOf(err) != connect.CodeFailedPrecondition || !cellatomic.IsTokenExpired(err) || cellatomic.IsTokenRestored(err) {
			t.Errorf("%s: at the end: %v", name, err)
		}
	}
	old := i.Issue("earlier", expires, ranges("shop", "earlier")...)
	if _, err := i.Verify(old, expires); !cellatomic.IsTokenRestored(err) || cellatomic.IsTokenExpired(err) {
		t.Fatal("an old epoch:", err)
	}
	// A forged token does not learn whether it would have expired.
	forged := commandtoken.NewIssuer("shop", "epoch", []byte("0123456789abcdef")).Issue("epoch", expires)
	if _, err := i.Verify(forged, expires); cellatomic.IsTokenExpired(err) || connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal("a forged token:", err)
	}
}
