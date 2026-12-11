package postgrestest_test

import (
	"flag"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// Tests that each need two databases do not wait for one another's second
// one while they hold their first: as many of them as there are places for
// tests with databases all get both.
func TestTestsWithTwoDatabasesDoNotWaitForOneAnother(t *testing.T) {
	// As many as run in parallel, of the four that would wait for ever.
	tests := 4
	if f := flag.Lookup("test.parallel"); f != nil {
		if n, err := strconv.Atoi(f.Value.String()); err == nil {
			tests = min(tests, n)
		}
	}
	var first sync.WaitGroup
	first.Add(tests)
	stuck := time.AfterFunc(30*time.Second, func() {
		panic("tests that hold a database each wait for a second one that none of them gives up")
	})
	defer stuck.Stop()
	t.Run("pairs", func(t *testing.T) {
		for range tests {
			t.Run("pair", func(t *testing.T) {
				t.Parallel()
				postgrestest.Pool(t)
				// Each holds its first database before any asks for a second.
				first.Done()
				first.Wait()
				postgrestest.Pool(t)
			})
		}
	})
}
