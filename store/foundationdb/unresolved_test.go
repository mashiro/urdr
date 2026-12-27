package foundationdb

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

// TestAnUnresolvedOutcomeNamesItsCauseInTheLog fails transactions as an
// unavailable database does. The operator learns why, the caller only that the
// outcome is not known, and a long outage does not flood the log.
func TestAnUnresolvedOutcomeNamesItsCauseInTheLog(t *testing.T) {
	var log bytes.Buffer
	before := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	t.Cleanup(func() { slog.SetDefault(before) })
	fail := func(code int) {
		t.Helper()
		_, err := run(context.Background(), func(func(int) (any, error)) (any, error) { return nil, fdb.Error{Code: code} },
			func(int) (*int, error) { return nil, nil })
		if connect.CodeOf(err) != connect.CodeUnavailable || err.Error() != "unavailable: storage outcome unresolved" {
			t.Fatalf("the caller gets %v", err)
		}
	}
	synctest.Test(t, func(*testing.T) {
		unresolved = failures{}
		for range 100 {
			fail(1031)
		}
		fail(1021)
		if got := strings.Count(log.String(), "\n"); got != 2 || !strings.Contains(log.String(), "code=1031") || !strings.Contains(log.String(), "code=1021") {
			t.Errorf("the log has %d lines, want one for each cause:\n%s", got, &log)
		}
		log.Reset()
		time.Sleep(time.Second)
		fail(1031)
		if !strings.Contains(log.String(), "unlogged=99") {
			t.Errorf("the log does not say how often it happened:\n%s", &log)
		}
	})
}
