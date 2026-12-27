package emission

import (
	"testing"

	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/testutil/fill"
)

// TestStoredKeepsEveryField gives a contract without lists and generations a
// request with every field. Only the rows of its lists may go.
func TestStoredKeepsEveryField(t *testing.T) {
	request := fill.Message(&v.CommitAtomicRequest{})
	before, want := proto.CloneOf(request), proto.CloneOf(request)
	want.SetRows(nil)
	if stored, _ := (&Definition{}).Stored(request); !proto.Equal(stored, want) {
		t.Errorf("stored %v, want %v", stored, want)
	}
	if !proto.Equal(request, before) {
		t.Errorf("the request became %v, want %v", request, before)
	}
}
