package commandtoken_test

import (
	"encoding/base64"
	"reflect"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/store"
)

func ranges(source string) []commandtoken.Range {
	return []commandtoken.Range{
		commandtoken.Appended(store.StreamRef{Type: "cart", ID: "a"}, 3, 2, store.Position{Source: source, Key: "0:7"}.String()),
		commandtoken.Appended(store.StreamRef{Type: "stock", ID: "日本"}, 1, 1, store.Position{Source: source, Shard: store.MaxShards - 1, Key: strings.Repeat("\xff", store.MaxKey)}.String()),
	}
}

func TestVerifyReturnsEveryRange(t *testing.T) {
	t.Parallel()
	i := commandtoken.NewIssuer("shop", "epoch", make([]byte, 16))
	want := ranges("shop")
	token := i.Issue(i.Epoch(), want...)
	got, err := i.Verify(token)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal(got, err)
	}
	if again := i.Issue(i.Epoch(), want...); again != token {
		t.Fatalf("issued %q and then %q", token, again)
	}
	// One stream without events does not appear.
	want[0].First = want[0].Last + 1
	if got, err := i.Verify(i.Issue(i.Epoch(), want...)); err != nil || !reflect.DeepEqual(got, want[1:]) {
		t.Fatal(got, err)
	}
	if got, err := i.Verify(i.Issue(i.Epoch())); err != nil || len(got) != 0 {
		t.Fatal(got, err)
	}
}

func TestParseStopsAfterTwoRanges(t *testing.T) {
	issuer := commandtoken.NewIssuer("shop", "epoch", make([]byte, 16))
	first := ranges("shop")[0]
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

func TestVerifyRefusesWhatItDidNotIssue(t *testing.T) {
	t.Parallel()
	key := make([]byte, 16)
	i := commandtoken.NewIssuer("shop", "epoch", key)
	token := i.Issue(i.Epoch(), ranges("shop")...)
	body, mac, _ := strings.Cut(strings.TrimPrefix(token, "c1."), ".")
	raw, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil {
		t.Fatal(err)
	}
	encode := func(raw []byte) string { return "c1." + base64.RawURLEncoding.EncodeToString(raw) + "." + mac }
	alone := i.Issue("epoch", ranges("shop")[0])
	bad := map[string]string{
		"empty":            "",
		"event position":   store.Position{Source: "shop", Key: "0:7"}.String(),
		"no signature":     strings.TrimSuffix(token, "."+mac),
		"short signature":  token[:len(token)-1],
		"line break":       token + "\n",
		"inner line break": "c1.\n" + token[3:],
		"another source":   commandtoken.NewIssuer("other", "epoch", key).Issue("epoch", ranges("other")...),
		"another key":      commandtoken.NewIssuer("shop", "epoch", []byte("0123456789abcdef")).Issue("epoch", ranges("shop")...),
		"earlier epoch":    i.Issue("earlier", ranges("shop")...),
		"earlier empty":    i.Issue("earlier"),
		"three ranges":     i.Issue("epoch", append(ranges("shop"), ranges("shop")...)...),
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
		if got, err := i.Verify(token); connect.CodeOf(err) != connect.CodeInvalidArgument {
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
