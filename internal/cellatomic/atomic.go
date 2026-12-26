// Package cellatomic checks decisions shared by the cell implementations.
package cellatomic

import (
	"bytes"
	"crypto/sha256"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// ValidName checks a name or identifier stored by any Cell.
func ValidName(s string) bool {
	return s != "" && len(s) <= 512 && !strings.ContainsRune(s, 0) && utf8.ValidString(s)
}

// ValidStream checks the type and ID of a stream.
func ValidStream(typ, id string) bool { return ValidName(typ) && ValidName(id) }

func invalid() error { return connect.NewError(connect.CodeInvalidArgument, "invalid atomic command") }

// Ref identifies the stream of a single decision.
func Ref(r interface {
	GetStreamType() string
	GetStreamId() string
}) store.StreamRef {
	return store.StreamRef{Type: r.GetStreamType(), ID: r.GetStreamId()}
}

// Lookup checks the complete ordered pair, with the outcome on the first stream.
func Lookup(req *v.LookupAtomicRequest) ([]store.StreamRef, error) {
	r := req.GetFirst()
	refs := []store.StreamRef{Ref(r)}
	if req.GetSecondStreamType() != "" || req.GetSecondStreamId() != "" {
		refs = append(refs, store.StreamRef{Type: req.GetSecondStreamType(), ID: req.GetSecondStreamId()})
		if refs[0] == refs[1] {
			return nil, invalid()
		}
	}
	for _, ref := range refs {
		if !ValidStream(ref.Type, ref.ID) {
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
		a.GetFiring() == b.GetFiring() && a.GetMoved() == b.GetMoved() && proto.Equal(a.GetEffect(), b.GetEffect()) &&
		a.GetSource() == b.GetSource() && a.GetEpoch() == b.GetEpoch() &&
		a.GetPrepared() == b.GetPrepared() && proto.Equal(a.GetDecideBefore(), b.GetDecideBefore()) &&
		a.GetCausedBy() == b.GetCausedBy() && a.GetTraceParent() == b.GetTraceParent()
}

// Validate rejects incomplete or inconsistent requests before staging writes.
func Validate(req *v.CommitAtomicRequest) error {
	ds := req.GetDecisions()
	if len(ds) < 1 || len(ds) > 2 || len(ds) == 2 && Ref(ds[0]) == Ref(ds[1]) {
		return invalid()
	}
	first := ds[0]
	if !ValidName(first.GetCommand()) || !ValidName(first.GetCommandId()) || len(first.GetPayload()) > 64<<10 {
		return invalid()
	}
	if len(first.GetRejection()) > 0 && len(req.GetUniques())+len(req.GetRows()) > 0 {
		return invalid()
	}
	if first.GetMoved() && (!first.GetFiring() || len(first.GetRejection()) == 0) {
		return invalid()
	}
	if err := CheckEvents(ds...); err != nil {
		return err
	}

	for _, r := range ds {
		if !ValidStream(r.GetStreamType(), r.GetStreamId()) || !sameCommand(first, r) {
			return invalid()
		}
		n := len(r.GetEvents())

		if r.GetExpectedVersion() > math.MaxInt64-uint64(n) || n > 0 && len(r.GetRejection()) > 0 {
			return invalid()
		}
		if _, err := store.ParsePosition(r.GetCausedBy()); err != nil {
			return invalid()
		}
		if s := r.GetSnapshot(); s != nil && (!ValidName(s.GetStateVersion()) || n == 0 || s.GetVersion() != r.GetExpectedVersion()+uint64(n)) {
			return invalid()
		}
	}
	if len(req.GetReads()) > MaxReads {
		return invalid()
	}
	for _, r := range req.GetReads() {
		if !ValidNamespace(r.GetList()) || !validVersion(r.GetVersion()) || !ValidIndex(r.GetIndex()) || !ValidRowValue(r.GetValue()) || len(r.GetDigest()) != sha256.Size {
			return invalid()
		}
	}
	operations := 0
	for _, u := range req.GetUniques() {
		if !ValidNamespace(u.GetNamespace()) {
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
	type target struct {
		stream        uint32
		list, version string
	}
	seen, copies := map[target]bool{}, 0
	for _, r := range req.GetRows() {
		t := target{r.GetStreamIndex(), r.GetList(), r.GetVersion()}
		if int(t.stream) >= len(ds) || len(ds[t.stream].GetEvents()) == 0 || seen[t] {
			return invalid()
		}
		seen[t] = true
		if err := CheckRow(r); err != nil {
			return err
		}
		if operations += len(r.GetIndexes()); operations > MaxClaims {
			return ClaimLimit()
		}
		if copies += RowCopies(r); copies > MaxRowCopies {
			return RowLimit()
		}
	}
	return nil
}

// Single converts the outcome of a claim on one stream.
func Single(out *v.CommitDecisionResponse) *v.CommitAtomicResponse {
	if out == nil {
		return nil
	}
	return v.CommitAtomicResponse_builder{Versions: []uint64{out.GetVersion()}, Replayed: out.GetReplayed(), Token: out.GetToken(), Rejection: out.GetRejection(), Epoch: out.GetEpoch(), Adopted: out.GetAdopted()}.Build()
}

// One converts the outcome of a request on one stream.
func One(out *v.CommitAtomicResponse) *v.CommitDecisionResponse {
	if out == nil {
		return nil
	}
	return v.CommitDecisionResponse_builder{Version: out.GetVersions()[0], Replayed: out.GetReplayed(), Token: out.GetToken(), Rejection: out.GetRejection(), Epoch: out.GetEpoch(), Adopted: out.GetAdopted()}.Build()
}

// CheckDelete validates the stream and subscriber names.
func CheckDelete(r *v.DeleteStreamRequest) error {
	if !ValidStream(r.GetStreamType(), r.GetStreamId()) {
		return invalid()
	}
	for _, names := range [][]string{r.GetReactors(), r.GetIgnoredSubscribers()} {
		for _, name := range names {
			if !ValidName(name) {
				return invalid()
			}
		}
	}
	return nil
}

// Unread tracks subscribers behind the last event on the stream's shard.
type Unread map[string]bool

// NewUnread starts with the caller's groups, including those without
// any stored progress. The Cell sets each started name to true if behind
// or false if caught up, in the transaction that marks the stream deleted.
func NewUnread(r *v.DeleteStreamRequest) Unread {
	unread := make(Unread, len(r.GetReactors()))
	for _, name := range r.GetReactors() {
		unread[name] = true
	}
	return unread
}

// Check lists unread subscribers in name order after exclusions.
func (u Unread) Check(ignored []string) error {
	for _, name := range ignored {
		delete(u, name)
	}
	var names []string
	for name, behind := range u {
		if behind {
			names = append(names, name)
		}
	}
	switch len(names) {
	case 0:
		return nil
	case 1:
		return connect.Errorf(connect.CodeFailedPrecondition,
			"subscriber %q has unread events. Wait for it to catch up or allow it to miss them with WithIgnoredSubscribers (ignored_subscribers)", names[0])
	}
	const limit = 5
	slices.Sort(names)
	shown := names[:min(len(names), limit)]
	for i, name := range shown {
		shown[i] = strconv.Quote(name)
	}
	list := strings.Join(shown, ", ")
	if extra := len(names) - len(shown); extra > 0 {
		list += " and " + strconv.Itoa(extra) + " more"
	}
	return connect.Errorf(connect.CodeFailedPrecondition,
		"subscribers %s have unread events. Wait for them to catch up or allow them to miss events with WithIgnoredSubscribers (ignored_subscribers)", list)
}

// Deleted prevents a deleted ID from acquiring a new history.
func Deleted() *connect.Error {
	return WithReason(connect.NewError(connect.CodeFailedPrecondition, "stream deleted"), StreamDeletedReason)
}

// Closing tells a caller that the stream takes nothing new for now.
func Closing(ref store.StreamRef) error {
	return WithReason(connect.Errorf(connect.CodeUnavailable, "the stream %s is closed while its erasure is prepared", ref), ClosedReason)
}

// IsDeleted reports whether err is that of Deleted, also from another process.
func IsDeleted(err error) bool { return HasReason(err, StreamDeletedReason) }

// CheckEvents applies the event budget across all streams of one command, and
// refuses an event whose data is of another case than it says.
func CheckEvents(ds ...*v.CommitDecisionRequest) error {
	count, size := 0, 0
	for _, r := range ds {
		count += len(r.GetEvents())
		for _, e := range r.GetEvents() {
			if !ValidName(e.GetEventCase()) {
				return invalid()
			}
			// A client without an emission contract may leave the number out.
			if n := e.GetEventNumber(); n != 0 && !HoldsOnly(e.GetData(), protowire.Number(n)) {
				return connect.Errorf(connect.CodeInvalidArgument, "the data of an event is not of the case %q", e.GetEventCase())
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

// StoredEvent returns what a record keeps of an event.
func StoredEvent(e *v.DecidedEvent) *v.DecidedEvent {
	return v.DecidedEvent_builder{EventCase: e.GetEventCase(), Data: e.GetData()}.Build()
}

// HoldsOnly tells whether an encoded event union has just the message with the
// field number.
func HoldsOnly(data []byte, number protowire.Number) bool {
	if len(data) == 0 {
		return false
	}
	for len(data) > 0 {
		n, typ, size := protowire.ConsumeTag(data)
		if size < 0 || n != number || typ != protowire.BytesType {
			return false
		}
		value := protowire.ConsumeFieldValue(n, typ, data[size:])
		if value < 0 {
			return false
		}
		data = data[size+value:]
	}
	return true
}
