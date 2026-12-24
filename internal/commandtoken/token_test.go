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
		commandtoken.Appended(store.StreamRef{Type: "cart", ID: "a"}, 3, 2, store.ScopePosition(source, "0:7")),
		commandtoken.Appended(store.StreamRef{Type: "stock", ID: "日本"}, 1, 1, store.ScopePosition(source, "v1\x00\xff")),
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
	bad := map[string]string{
		"empty":            "",
		"event position":   store.ScopePosition("shop", "0:7"),
		"no signature":     strings.TrimSuffix(token, "."+mac),
		"short signature":  token[:len(token)-1],
		"line break":       token + "\n",
		"inner line break": "c1.\n" + token[3:],
		"another source":   commandtoken.NewIssuer("other", "epoch", key).Issue("epoch", ranges("other")...),
		"another key":      commandtoken.NewIssuer("shop", "epoch", []byte("0123456789abcdef")).Issue("epoch", ranges("shop")...),
		"earlier epoch":    i.Issue("earlier", ranges("shop")...),
		"earlier empty":    i.Issue("earlier"),
		"three ranges":     i.Issue("epoch", append(ranges("shop"), ranges("shop")...)...),
		"one side missing": encode(raw[:len(raw)-len("stock")-len("日本")-3-1-1-4]),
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
	// The part without the second stream is well formed. Only the signature
	// shows that something is missing.
	if got, err := commandtoken.Parse(bad["one side missing"]); err != nil || len(got.Ranges) != 1 {
		t.Fatal(got, err)
	}
}
