// Package cellatomic checks decisions shared by the cell implementations.
package cellatomic

import (
	"bytes"
	"context"
	"math"
	"strings"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
	"google.golang.org/protobuf/proto"
)

// ValidName checks a name or identifier stored by any Cell.
func ValidName(s string) bool {
	return s != "" && len(s) <= 512 && !strings.ContainsRune(s, 0) && utf8.ValidString(s)
}

func invalid() error { return connect.NewError(connect.CodeInvalidArgument, "invalid atomic command") }

// Ref identifies the stream of a single decision.
func Ref(r interface {
	GetStreamType() string
	GetStreamId() string
}) store.StreamRef {
	return store.StreamRef{Type: r.GetStreamType(), ID: r.GetStreamId()}
}

// Lookup checks the complete ordered pair, with the outcome on the first stream.
func Lookup(req *v.LookupAtomicRequest, accepts func(string, string) bool) ([]store.StreamRef, error) {
	r := req.GetFirst()
	refs := []store.StreamRef{Ref(r)}
	if req.GetSecondStreamType() != "" || req.GetSecondStreamId() != "" {
		refs = append(refs, store.StreamRef{Type: req.GetSecondStreamType(), ID: req.GetSecondStreamId()})
		if refs[0] == refs[1] {
			return nil, invalid()
		}
	}
	for _, ref := range refs {
		if !accepts(ref.Type, ref.ID) {
			return nil, invalid()
		}
	}
	if !ValidName(r.GetCommand()) || !ValidName(r.GetCommandId()) || len(r.GetPayload()) > 64<<10 {
		return nil, invalid()
	}
	return refs, nil
}

func sameCommand(a, b *v.CommitDecisionRequest) bool {
	return a.GetCommand() == b.GetCommand() && a.GetCommandId() == b.GetCommandId() &&
		bytes.Equal(a.GetPayload(), b.GetPayload()) && a.GetEphemeralOutcome() == b.GetEphemeralOutcome() &&
		bytes.Equal(a.GetRejection(), b.GetRejection()) && a.GetRunId() == b.GetRunId() &&
		a.GetActor() == b.GetActor() && a.GetCorrelationId() == b.GetCorrelationId() &&
		a.GetCausedBy() == b.GetCausedBy() && a.GetTraceParent() == b.GetTraceParent()
}

// Validate rejects incomplete or inconsistent requests before staging writes.
func Validate(req *v.CommitAtomicRequest, accepts func(string, string) bool) error {
	ds := req.GetDecisions()
	if len(ds) < 1 || len(ds) > 2 || len(ds) == 2 && Ref(ds[0]) == Ref(ds[1]) {
		return invalid()
	}
	first := ds[0]
	if !ValidName(first.GetCommand()) || !ValidName(first.GetCommandId()) || len(first.GetPayload()) > 64<<10 {
		return invalid()
	}
	if len(first.GetRejection()) > 0 && len(req.GetUniques()) > 0 {
		return invalid()
	}
	if err := CheckEvents(ds...); err != nil {
		return err
	}

	for _, r := range ds {
		if !accepts(r.GetStreamType(), r.GetStreamId()) || !sameCommand(first, r) {
			return invalid()
		}
		n := len(r.GetEvents())

		if r.GetExpectedVersion() > math.MaxInt64-uint64(n) || n > 0 && len(r.GetRejection()) > 0 {
			return invalid()
		}
		if _, _, err := store.PositionSource(r.GetCausedBy()); err != nil {
			return invalid()
		}
		if s := r.GetSnapshot(); s != nil && (!ValidName(s.GetStateVersion()) || n == 0 || s.GetVersion() != r.GetExpectedVersion()+uint64(n)) {
			return invalid()
		}
	}
	operations := 0
	for _, u := range req.GetUniques() {
		if !ValidName(u.GetNamespace()) {
			return invalid()
		}
		before := operations
		for _, values := range [][]string{u.GetClaim(), u.GetRelease()} {
			operations += len(values)
			for _, v := range values {
				if !ValidName(v) {
					return invalid()
				}
			}
		}
		if u.GetReleaseAll() {
			operations++
		}
		if operations == before {
			return invalid()
		}
		if operations > MaxClaims {
			return ClaimLimit()
		}
		if int(u.GetStreamIndex()) >= len(ds) || len(ds[u.GetStreamIndex()].GetEvents()) == 0 {
			return invalid()
		}
	}
	return nil
}

// Single converts the outcome of a claim on one stream.
func Single(out *v.CommitDecisionResponse) *v.CommitAtomicResponse {
	if out == nil {
		return nil
	}
	return v.CommitAtomicResponse_builder{Versions: []uint64{out.GetVersion()}, Replayed: out.GetReplayed(), Token: out.GetToken(), Rejection: out.GetRejection()}.Build()
}

// Join returns the last position written on each affected shard.
// A comma cannot occur inside a base64url scoped position.
func Join(first, second string, same bool) string {
	if second == "" {
		return first
	}
	if same || first == "" {
		return second
	}
	return first + "," + second
}

// Passed validates both positions even if the first one has not been acknowledged.
// Checkpoints never move backwards, so separate checks can only delay a wait.
func Passed(ctx context.Context, r *v.PassedRequest, check func(context.Context, *v.PassedRequest) (*v.PassedResponse, error)) (*v.PassedResponse, error) {
	a, b, pair := strings.Cut(r.GetToken(), ",")
	if !pair {
		return check(ctx, r)
	}
	if a == "" || b == "" || strings.Contains(b, ",") {
		return nil, invalid()
	}
	passed := true
	for _, pos := range []string{a, b} {
		p, err := check(ctx, v.PassedRequest_builder{Subscriber: r.GetSubscriber(), Token: pos}.Build())
		if err != nil {
			return nil, err
		}
		passed = passed && p.GetPassed()
	}
	return v.PassedResponse_builder{Passed: passed}.Build(), nil
}

// CheckDelete validates the stream and the registered reactors of the caller.
func CheckDelete(r *v.DeleteStreamRequest, accepts func(string, string) bool) error {
	if !accepts(r.GetStreamType(), r.GetStreamId()) {
		return invalid()
	}
	for _, name := range r.GetReactors() {
		if !ValidName(name) {
			return invalid()
		}
	}
	return nil
}

// Behind reports a deletion that would lose undelivered events.
func Behind() error {
	return connect.NewError(connect.CodeFailedPrecondition, "a reactor has not passed the stream yet")
}

// Deleted prevents a deleted ID from acquiring a new history.
func Deleted() error { return connect.NewError(connect.CodeFailedPrecondition, "stream deleted") }

// CheckEvents applies the event budget across all streams of one command.
func CheckEvents(ds ...*v.CommitDecisionRequest) error {
	count, size := 0, 0
	for _, r := range ds {
		count += len(r.GetEvents())
		for _, e := range r.GetEvents() {
			if !ValidName(e.GetEventCase()) {
				return invalid()
			}
			n := proto.Size(e)
			if n > 64<<10 {
				return connect.Errorf(connect.CodeInvalidArgument, "event size %d bytes exceeds limit %d", n, 64<<10)
			}
			size += n
		}
	}
	if count > 256 {
		return connect.Errorf(connect.CodeInvalidArgument, "event count %d exceeds limit 256", count)
	}
	if size > 1<<20 {
		return connect.Errorf(connect.CodeInvalidArgument, "total event size %d bytes exceeds limit %d", size, 1<<20)
	}
	return nil
}
