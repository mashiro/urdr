package idempotency

import "testing"

func TestKeysDifferWhereverTheirPartsDo(t *testing.T) {
	base := Key("run", "account", "1", 3, "mail")
	if again := Key("run", "account", "1", 3, "mail"); again != base {
		t.Errorf("the same parts gave %s, then %s", base, again)
	}
	for _, other := range []string{
		Key("run2", "account", "1", 3, "mail"),
		Key("run", "account-1", "", 3, "mail"),
		Key("run", "accoun", "t1", 3, "mail"),
		Key("run", "account", "1", 4, "mail"),
		Key("run", "account", "1", 3, "sms"),
		Key("runaccount", "", "1", 3, "mail"),
	} {
		if other == base {
			t.Errorf("different parts gave the same key %s", base)
		}
	}
	if len(base) != 36 {
		t.Errorf("key %q is not a UUID", base)
	}
}
