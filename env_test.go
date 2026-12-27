package urdr

import "testing"

func TestReadEnvListensOnADDR(t *testing.T) {
	for addr, want := range map[string]string{"": "127.0.0.1:8080", "127.0.0.1:9091": "127.0.0.1:9091"} {
		t.Setenv("ADDR", addr)
		env, _ := readEnv(Config{})
		if env.addr != want {
			t.Errorf("ADDR %q: got %q, want %q", addr, env.addr, want)
		}
	}
}

func TestCheckAddr(t *testing.T) {
	for _, bad := range []string{"", "9090", ":", "127.0.0.1:", ":99999", ":nope"} {
		if checkAddr(bad) == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	for _, good := range []string{":8080", "127.0.0.1:0", "[::1]:http"} {
		if err := checkAddr(good); err != nil {
			t.Errorf("%q: %v", good, err)
		}
	}
}
