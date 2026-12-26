package urdr

import (
	"bytes"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/mashiro/urdr/internal/cellatomic"
)

func TestRequestHashExcludesOnlyTheCommandID(t *testing.T) {
	t.Parallel()
	// Any stands for a request: its type URL is the command id.
	c := Command[struct{}, *anypb.Any]{setCommandID: func(req *anypb.Any, id string) { req.TypeUrl = id }}
	hash := func(id, payload string) []byte {
		t.Helper()
		req := &anypb.Any{TypeUrl: id, Value: []byte(payload)}
		got, err := c.requestHash(req, appKey(id))
		if err != nil {
			t.Fatal(err)
		}
		if req.GetTypeUrl() != id {
			t.Fatal("hashing modified the caller's request")
		}
		return got
	}
	first := hash("first", "a")
	if !bytes.Equal(first, hash("second", "a")) || bytes.Equal(first, hash("first", "b")) {
		t.Fatal("hash must ignore the command id and include the rest of the request")
	}
	if got, err := c.requestHash(nil, ""); err != nil || got != nil {
		t.Fatalf("unkeyed command hash = %x, %v", got, err)
	}
}

// During a deployment, a client can find servers of three releases. One that does not
// know the CommandService does not end the search for the one that knows an event.
func TestAClientLooksForTheLaterReleaseAmongOlderOnes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		got, err := served(t.Context(), false, func() (string, error) {
			switch d := time.Since(start); {
			case d > 8*time.Second:
				return "decided", nil
			case d > 3*time.Second:
				return "", connect.NewError(connect.CodeUnimplemented, "")
			default:
				return "", cellatomic.WithReason(connect.NewError(connect.CodeUnavailable, ""), cellatomic.EventUnknownReason)
			}
		})
		if got != "decided" || err != nil {
			t.Errorf("the client gave up after %v: %q, %v", time.Since(start), got, err)
		}
	})
}
