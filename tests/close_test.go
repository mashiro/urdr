package urdr_test

import (
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// An App closes only what was handed to it: the store passed to New stays
// open for its owner.
func TestCloseLeavesTheStoreToTheCaller(t *testing.T) {
	t.Parallel()
	s := postgrestest.Open(t)
	app := urdr.New(s)
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Ping(t.Context()); err != nil {
		t.Fatalf("store closed by an App that did not own it: %v", err)
	}
}
