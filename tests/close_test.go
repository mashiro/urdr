package urdr_test

import (
	"testing"

	"github.com/mashiro/urdr"
)

// An App closes only what was handed to it: the store passed to New stays
// open for its owner.
func TestCloseLeavesTheStoreToTheCaller(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	s := open()
	app := urdr.New(s)
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Check(t.Context()); err != nil {
		t.Fatalf("store closed by an App that did not own it: %v", err)
	}
}
