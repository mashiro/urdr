package cellstate

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

// RequestKind is the operator action a Request represents.
type RequestKind string

const (
	RequestViewApplied RequestKind = "view_applied"
	RequestResume      RequestKind = "resume"
	RequestSkipFailed  RequestKind = "skip_failed"
	RequestPause       RequestKind = "pause"
	RequestUnschedule  RequestKind = "unschedule"
	// RequestGiveUpFiring ends the attempts of a committed firing.
	RequestGiveUpFiring RequestKind = "give_up_firing"
	// RequestRebook ends an operation from before a restore.
	RequestRebook RequestKind = "rebook"
	// RequestHandlerVersion moves a reactor to another handler version.
	RequestHandlerVersion RequestKind = "handler_version"
	// RequestReconcileFixedSends records what destinations decided.
	RequestReconcileFixedSends RequestKind = "reconcile_fixed_sends"
	// RequestReconcileSend records what a destination decided about a send.
	RequestReconcileSend RequestKind = "reconcile_send"
)

// Request is what an operator did, as recorded when it was done.
type Request struct {
	ID                uint64
	Kind              RequestKind
	OmissionOperation string `json:",omitempty"`
	Name              string
	Position          string
	// Error is what a skipped event failed with.
	Error string `json:",omitempty"`
	// Evidence is why a RequestRebook is safe, as the operator said, or the
	// command ID and the decision of a RequestReconcileSend.
	Evidence    string `json:",omitempty"`
	Actor       string
	RequestedAt time.Time
	// HandlerVersion is the version a RequestHandlerVersion selected.
	HandlerVersion uint64 `json:",omitempty"`
}

// RequestFilter selects operator requests.
type RequestFilter struct {
	Name   string
	Before uint64
	Limit  int
}

// The low ten bits of the ID of a request hold its shard. More shards need more
// bits, or two requests of one microsecond could have the same ID.
const _ = uint(1<<10 - store.MaxShards)

// stamped dates a request for shard j.
func (r Request) stamped(j int) Request {
	r.RequestedAt = time.Now().UTC()
	r.ID = uint64(r.RequestedAt.UnixNano())&^1023 | uint64(j)
	return r
}

func (r Request) key() string { return fmt.Sprintf("request/%020d/%020d", r.ID>>10, r.ID) }

// record stores a stamped request. Conditional creation rejects a clock
// collision without overwriting another operator's entry.
func (r Request) record() *v.StateChange { return Put(r.key(), r, 0) }

// audit records what an operator did in the transaction that did it.
func audit(j int, r Request) *v.StateChange { return r.stamped(j).record() }

// GenerationKey identifies the sole invalidation marker on shard zero.
func GenerationKey(name string) string { return GenerationPrefix + Component(name) }

// GenerationPrefix groups the invalidation markers of all subscribers.
const GenerationPrefix = "generation/"

// ControlName returns the subscriber of a GenerationKey or a ContractKey.
func ControlName(key string) string {
	_, name, _ := strings.Cut(key, "/")
	return ComponentValue(name)
}

// Marker is what the generation marker holds. Its entry version is the
// generation, so rewriting it invalidates failures recorded before.
//
// A subscriber without one was never paused or resumed. It runs in a Cell that
// was never restored. After a restore it is paused like the subscribers of the
// backup, because it can have sent something that the restored Cell does not
// know. Isolate marks every known subscriber as paused, so after it only a
// resume leaves a marker that is not.
type Marker struct {
	Paused         bool
	HandlerVersion uint64 `json:",omitempty"`
}

// Mark advances the failure generation, with any audit records.
func Mark(name string, m Marker, audits ...*v.StateChange) *v.ApplyStateRequest {
	return v.ApplyStateRequest_builder{Changes: append([]*v.StateChange{Put(GenerationKey(name), m, Any)}, audits...)}.Build()
}

// PauseAudit records who paused or resumed a subscriber.
func PauseAudit(name, actor string, paused bool) *v.StateChange {
	kind := RequestResume
	if paused {
		kind = RequestPause
	}
	return audit(0, Request{Kind: kind, Name: name, Actor: actor})
}

// PauseAudits records one operator action that paused several subscribers.
func PauseAudits(actor string, names ...string) []*v.StateChange {
	r := Request{Kind: RequestPause, Actor: actor}.stamped(0)
	out := make([]*v.StateChange, len(names))
	for i, name := range names {
		r.Name = name
		out[i] = r.record()
		r.ID += 1024
	}
	return out
}

// skipRequest tells who gave up on a failed event of a shard, and why it failed.
func skipRequest(j int, name string, f Failure, actor string) Request {
	return Request{Kind: RequestSkipFailed, Name: name, Position: f.Position, Error: f.Error, Actor: actor}.stamped(j)
}

// VersionAudit records who moved a subscriber to a handler version.
func VersionAudit(name, actor string, version uint64) *v.StateChange {
	return audit(0, Request{Kind: RequestHandlerVersion, Name: name, Actor: actor, HandlerVersion: version})
}

// Snapshot includes a subscriber's control state in a read of its shard.
// restored tells whether the Cell was ever restored from a backup.
func Snapshot(entries []*v.StateEntry, marker *v.StateEntry, restored bool) (*v.GetStateResponse, error) {
	m := Marker{Paused: restored}
	if marker.GetVersion() > 0 {
		m = Marker{}
		if err := Decode(marker, &m); err != nil {
			return nil, err
		}
	}
	return v.GetStateResponse_builder{Entries: entries, Generation: marker.GetVersion(), Paused: m.Paused, HandlerVersion: m.HandlerVersion}.Build(), nil
}

// SubscriberKeys are the entries on shard zero that CheckSubscriber takes, in
// this order.
func SubscriberKeys(name string) []string { return []string{GenerationKey(name), ContractKey(name)} }

// CheckSubscriber refuses a decision about a failure that a pause, a resume or
// a new handler version has overtaken. A fixed group must also authorize it. It reads the
// lanes only for such a decision, which an operator makes.
func CheckSubscriber(marker, contract *v.StateEntry, r *v.ApplyStateRequest, restored bool, owners func() ([]Owner, error), current map[string]*v.StateEntry, changes map[string]DeliveryChange) error {
	if r.HasGeneration() {
		lanes, err := owners()
		if err != nil {
			return err
		}
		if slices.ContainsFunc(lanes, func(o Owner) bool { return o.Frozen }) {
			return connect.Errorf(connect.CodeFailedPrecondition, "subscriber %q changes hands: wait for the change to end, or abort it", r.GetSubscriber())
		}
		if id := r.GetOmissionContract(); id != "" {
			g, err := registered(r.GetSubscriber(), contract, lanes)
			if err != nil {
				return err
			}
			if !g.GetAllowOmission() || !g.GetView() || g.GetGeneration() == "" || ContractID(g) != id {
				return ProtectedGroup()
			}
		} else if contract.GetVersion() != 0 {
			g, err := registered(r.GetSubscriber(), contract, lanes)
			if err != nil {
				return err
			}
			if err := authorizeSkip(g, r, current, changes); err != nil {
				return err
			}
		} else if err := CheckUnfixed(r.GetSubscriber(), contract, lanes); err != nil {
			return err
		}
	}
	res, err := Snapshot(nil, marker, restored)
	if err != nil {
		return err
	}
	if r.HasGeneration() && (res.GetGeneration() != r.GetGeneration() || res.GetPaused()) {
		return connect.NewError(connect.CodeAborted, "subscriber generation changed or paused")
	}
	return nil
}

// authorizeSkip checks the failed event as recorded by the Cell. An Action
// can skip only the complete set of handlers for that event. The lane also
// serializes the skip with the first reservation of an external send.
func authorizeSkip(g *v.GroupContract, r *v.ApplyStateRequest, current map[string]*v.StateEntry, changes map[string]DeliveryChange) error {
	name := r.GetSubscriber()
	count := 2
	if g.GetDurableSkips() {
		count++
	}
	if g == nil || g.GetView() || len(r.GetChanges()) != count {
		return ProtectedGroup()
	}
	change, history := r.GetChanges()[0], r.GetChanges()[1]
	key := change.GetKey()
	old := current[key]
	if old.GetVersion() == 0 || change.GetIfVersion() != int64(old.GetVersion()) {
		return ProtectedGroup()
	}
	var f Failure
	if err := Decode(old, &f); err != nil {
		return err
	}
	if key != Failing(name) && key != ParkedKey(name, f.Stream) || f.Position == "" || f.Case == "" || f.Reserved() || f.skips(f.Position) {
		return ProtectedGroup()
	}
	ids := skippable(g, f)
	if len(ids) == 0 {
		return ProtectedGroup()
	}
	var audit Request
	if err := json.Unmarshal(history.GetValue(), &audit); err != nil ||
		audit.Kind != RequestSkipFailed || audit.Name != name || audit.Position != f.Position ||
		audit.Error != f.Error || history.GetKey() != audit.key() ||
		history.GetIfVersion() != 0 || history.GetDelete() {
		return ProtectedGroup()
	}
	if g.GetDurableSkips() && !validSkipDecision(r, f, audit, ids) {
		return ProtectedGroup()
	}
	f.Generation = r.GetGeneration()
	f.markSkipped()
	if change.GetDelete() || !bytes.Equal(change.GetValue(), Put(key, f, Any).GetValue()) {
		return ProtectedGroup()
	}
	delta, ok := changes[name]
	if !ok {
		return ProtectedGroup()
	}
	delta.Revoke = true
	delta.ActionSkip = f.Position
	settled, err := Settlements(g, f.Stream, []EventRef{{f.Position, f.Case}})
	if err != nil {
		return err
	}
	delta.Settled = settled
	changes[name] = delta
	return nil
}

// ValidateVersion keeps versions within the range every Cell can store.
func ValidateVersion(version uint64) error {
	if version > math.MaxInt64 {
		return connect.NewError(connect.CodeInvalidArgument, "invalid handler version")
	}
	return nil
}

// VersionUnchanged refuses to move a subscriber that has not started, or
// one already at the version.
func VersionUnchanged() error {
	return connect.NewError(connect.CodeFailedPrecondition, "subscriber has not started or is already at this handler version")
}

const sourceNotStartedReason = "SOURCE_NOT_STARTED"

// SourceNotStarted refuses to copy a position that does not exist.
func SourceNotStarted(name string) error {
	return cellatomic.WithReason(connect.Errorf(connect.CodeFailedPrecondition, "subscriber %q has not started, so there is no position to start from", name), sourceNotStartedReason)
}

// ViewNotStarted refuses a group that waits for a View without a position.
func ViewNotStarted(name, view string) error {
	return cellatomic.WithReason(connect.Errorf(connect.CodeFailedPrecondition, "%q waits for the View %q, of which no generation has started", name, view), sourceNotStartedReason)
}

// WaitsForSource reports whether err is that of SourceNotStarted or
// ViewNotStarted. Another process may start what is missing.
func WaitsForSource(err error) bool { return cellatomic.HasReason(err, sourceNotStartedReason) }

// Requests lists matching requests newest first.
func Requests(ctx context.Context, c Storage, f RequestFilter) ([]Request, error) {
	var out []Request
	for j := range c.Shards() {
		err := Walk(ctx, c, j, "request/", func(e *v.StateEntry) error {
			var r Request
			if err := Decode(e, &r); err != nil {
				return err
			}
			if f.Name != "" && f.Name != r.Name || f.Before != 0 && r.ID >= f.Before {
				return nil
			}
			out = append(out, r)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	slices.SortFunc(out, func(a, b Request) int { return cmp.Compare(b.ID, a.ID) })
	if f.Limit > 0 && len(out) > f.Limit {
		out = out[:f.Limit]
	}
	return out, nil
}
