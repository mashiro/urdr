// Package sqlitetest gives each test its own empty SQLite database, for
// testing an application's projections, reactors and queries without a
// database server. The application's SQL must then be SQLite's too.
package sqlitetest

import (
	"path/filepath"
	"testing"

	"github.com/mashiro/urdr/store/sqlite"
)

// Store opens an empty SQLite database in a file in the test's temporary
// directory, and closes it when the test ends.
func Store(t testing.TB) *sqlite.Store {
	t.Helper()
	return Open(t, filepath.Join(t.TempDir(), "urdr.db"))
}

// Open opens the database in the file at path, and closes it when the test
// ends. Opening a Store's file again is how a test plays another process.
func Open(t testing.TB, path string) *sqlite.Store {
	t.Helper()
	s, err := sqlite.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}
