// Package tokens reads command tokens in tests.
package tokens

import (
	"testing"

	"github.com/mashiro/urdr/internal/commandtoken"
)

// Ends returns the position of the last event on each stream that the
// command wrote, in the order of the command.
func Ends(t testing.TB, token string) []string {
	t.Helper()
	parsed, err := commandtoken.Parse(token)
	if err != nil {
		t.Fatalf("command token %q: %v", token, err)
	}
	var out []string
	for _, r := range parsed.Ranges {
		out = append(out, r.Position)
	}
	return out
}

// End returns the position of the last event of a command on one stream.
func End(t testing.TB, token string) string {
	t.Helper()
	ends := Ends(t, token)
	if len(ends) != 1 {
		t.Fatalf("command token %q names events of %d streams, want 1", token, len(ends))
	}
	return ends[0]
}
