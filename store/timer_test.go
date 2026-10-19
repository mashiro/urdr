package store

import "testing"

func TestParseTimerUndoesTimerName(t *testing.T) {
	for _, reactor := range []string{"mailer", "a/b", "100%", "%2F", "x%/y"} {
		name := TimerName(reactor, "x.v1.Do", "remind/42")
		r, command, id, ok := ParseTimer(name)
		if !ok || r != reactor || command != "x.v1.Do" || id != "remind/42" {
			t.Errorf("%q: ParseTimer(%q) = %q %q %q %v", reactor, name, r, command, id, ok)
		}
		if got := TimerPrefix(reactor); name[:len(got)] != got {
			t.Errorf("%q: %q does not begin with TimerPrefix %q", reactor, name, got)
		}
	}
	if _, _, _, ok := ParseTimer(""); ok {
		t.Error("ParseTimer of no name is ok")
	}
}
