package cellstate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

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
	// The operations of several stages have a request for each stage.
	RequestEmissionChange RequestKind = "emission_change"
	RequestGroupHandover  RequestKind = "group_handover"
	RequestViewSwitch     RequestKind = "view_switch"
	RequestStreamErasure  RequestKind = "stream_erasure"
)

// Request is what an operator did, as recorded when it was done.
type Request struct {
	ID   uint64
	Kind RequestKind
	// Operation is the operation that the request belongs to, if it has an ID.
	Operation string `json:",omitempty"`
	// Stage is the name of the stage that the operation reached.
	Stage    string `json:",omitempty"`
	Name     string
	Position string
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
	Name, Operation string
	// Before is the ID of the request after which to go on, or zero.
	Before uint64
	// Since and Until bound the time of the requests. Until is exclusive.
	Since, Until time.Time
	Limit        uint32
}

// The low ten bits of the ID of a request hold its shard. More shards need more
// bits, or two requests of one microsecond could have the same ID.
const _ = uint(1<<10 - store.MaxShards)

// stamped dates a request for shard j.
func (r Request) stamped(j int) Request {
	r.RequestedAt = time.Now().UTC()
	r.ID = requestID(r.RequestedAt, j)
	return r
}

func requestID(at time.Time, shard int) uint64 { return uint64(at.UnixNano())&^1023 | uint64(shard) }

// Every request has an entry under each of these that applies to it. The entries
// of one prefix are in order, the newest first.
const (
	requestPrefix     = "request/"
	requestOfPrefix   = "request-of/" // and the name
	requestByOpPrefix = "request-op/" // and the operation
)

// targetPrefix keeps the index key bounded even when an erasure names two
// long, escaped components. The page filter still checks the complete name.
func targetPrefix(name string) string {
	part := Component(name)
	if len(part) > 1536 {
		return fmt.Sprintf("request-of-long/%x/", sha256.Sum256([]byte(name)))
	}
	return requestOfPrefix + part + "/"
}

func requestOrder(id uint64) string { return fmt.Sprintf("%020d", math.MaxUint64-id) }

func (r Request) key() string { return requestPrefix + requestOrder(r.ID) }

// records stores a stamped request. Conditional creation rejects a clock
// collision without overwriting another operator's entry.
func (r Request) records() []*v.StateChange {
	order := requestOrder(r.ID)
	out := []*v.StateChange{Put(r.key(), r, 0)}
	if r.Name != "" {
		out = append(out, Put(targetPrefix(r.Name)+order, r, 0))
	}
	if r.Operation != "" {
		out = append(out, Put(requestByOpPrefix+Component(r.Operation)+"/"+order, r, 0))
	}
	return out
}

// audit records what an operator did in the transaction that did it.
func audit(j int, r Request) []*v.StateChange { return r.stamped(j).records() }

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
func PauseAudit(name, actor string, paused bool) []*v.StateChange {
	kind := RequestResume
	if paused {
		kind = RequestPause
	}
	return audit(0, Request{Kind: kind, Name: name, Actor: actor})
}

// PauseAudits records one operator action that paused several subscribers.
func PauseAudits(actor string, names ...string) []*v.StateChange {
	return Request{Kind: RequestPause, Actor: actor}.each(time.Now().UTC(), names)
}

// step is the least time between two requests on one shard.
const step = 1024 * time.Nanosecond

// each records the request on shard zero for every target, one step apart.
func (r Request) each(at time.Time, targets []string) []*v.StateChange {
	var out []*v.StateChange
	for _, name := range targets {
		r.Name, r.RequestedAt, r.ID = name, at, requestID(at, 0)
		out = append(out, r.records()...)
		at = at.Add(step)
	}
	return out
}

// LatestStage is the prefix of the requests of an operation. The first entry is
// the newest one.
func LatestStage(operation string) string { return requestByOpPrefix + Component(operation) + "/" }

// StageAudits records that an operation reached a stage, once for each target.
// They come after the latest request of the operation, whatever the clock says,
// so that the history has the stages in their order.
func StageAudits(latest []*v.StateEntry, r Request, targets ...string) ([]*v.StateChange, error) {
	at := time.Now().UTC()
	if len(latest) > 0 {
		var last Request
		if err := Decode(latest[0], &last); err != nil {
			return nil, err
		}
		if next := last.RequestedAt.Add(step); at.Before(next) {
			at = next
		}
	}
	return r.each(at, targets), nil
}

// skipRequest tells who gave up on a failed event of a shard, and why it failed.
func skipRequest(j int, name string, f Failure, actor string) Request {
	return Request{Kind: RequestSkipFailed, Name: name, Position: f.Position, Error: f.Error, Actor: actor}.stamped(j)
}

// VersionAudit records who moved a subscriber to a handler version.
func VersionAudit(name, actor string, version uint64) []*v.StateChange {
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
			if g.GetSkipLedger() == "" || !g.GetView() || g.GetGeneration() == "" || ContractID(g) != id {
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
	if g == nil || g.GetView() || len(r.GetChanges()) < 2 {
		return ProtectedGroup()
	}
	change, history := r.GetChanges()[0], r.GetChanges()[1:]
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
	if err := json.Unmarshal(history[0].GetValue(), &audit); err != nil ||
		audit.Kind != RequestSkipFailed || audit.Name != name || audit.Position != f.Position || audit.Error != f.Error {
		return ProtectedGroup()
	}
	if g.GetSkipLedger() != "" {
		last := len(history) - 1
		if last == 0 || !validSkipDecision(g, r, history[last], f, audit, ids) {
			return ProtectedGroup()
		}
		history = history[:last]
	} else if audit.Operation != "" {
		return ProtectedGroup()
	}
	if !slices.EqualFunc(history, audit.records(), func(a, b *v.StateChange) bool { return proto.Equal(a, b) }) {
		return ProtectedGroup()
	}
	f.Generation = r.GetGeneration()
	f.markSkipped(audit.Actor)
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

// prefix is where all requests are that the filter can select.
func (f RequestFilter) prefix() string {
	switch {
	case f.Operation != "":
		return requestByOpPrefix + Component(f.Operation) + "/"
	case f.Name != "":
		return targetPrefix(f.Name)
	}
	return requestPrefix
}

func (f RequestFilter) selects(r Request) bool {
	return (f.Name == "" || f.Name == r.Name) && (f.Since.IsZero() || !r.RequestedAt.Before(f.Since)) &&
		(f.Until.IsZero() || r.RequestedAt.Before(f.Until))
}

// requestTail reads the requests of one shard, the newest first.
type requestTail struct {
	shard         int
	prefix, after string
	entries       []*v.StateEntry
	head          Request // The first of entries.
	done          bool
}

// fill reads the next entries when none is left.
func (q *requestTail) fill(ctx context.Context, c Storage, limit int) error {
	if len(q.entries) == 0 && !q.done {
		entries, err := Scan(ctx, c, q.shard, q.prefix, q.after, limit)
		if err != nil {
			return err
		}
		q.entries, q.done = entries, len(entries) < limit
	}
	if len(q.entries) == 0 {
		return nil
	}
	e := q.entries[0]
	q.head = Request{}
	if err := Decode(e, &q.head); err != nil {
		return err
	}
	if e.GetKey() != q.prefix+requestOrder(q.head.ID) || e.GetKey() <= q.after {
		return connect.NewError(connect.CodeDataLoss, "invalid operator request")
	}
	return nil
}

// Requests returns a page of the matching requests, the newest first, and what
// to pass as Before for the next one. That is zero on the last page. A page
// reads every shard, but of each shard little more than the page needs.
func Requests(ctx context.Context, c Storage, f RequestFilter) ([]Request, uint64, error) {
	if f.Limit > 1000 {
		return nil, 0, connect.NewError(connect.CodeInvalidArgument, "request at most 1000 requests")
	}
	page := newPage(f.Limit)
	before := f.Before
	if !f.Until.IsZero() {
		// The ID of a request has its time with less precision.
		if end := requestID(f.Until, 0) + 1024; before == 0 || end < before {
			before = end
		}
	}
	var since uint64
	if !f.Since.IsZero() {
		since = requestID(f.Since, 0)
	}
	limit := min(scanSize, page.left/c.Shards()+2)
	tails := make([]*requestTail, c.Shards())
	for j := range tails {
		tails[j] = &requestTail{shard: j, prefix: f.prefix()}
		if before != 0 {
			tails[j].after = tails[j].prefix + requestOrder(before)
		}
	}
	if err := eachTail(tails, func(q *requestTail) error { return q.fill(ctx, c, limit) }); err != nil {
		return nil, 0, err
	}
	var out []Request
	for {
		var first *requestTail
		for _, q := range tails {
			if len(q.entries) > 0 && q.head.ID >= since && (first == nil || q.head.ID > first.head.ID) {
				first = q
			}
		}
		if first == nil {
			return out, 0, nil
		}
		if f.selects(first.head) {
			if !page.add(first.entries[0]) {
				return out, out[len(out)-1].ID, nil
			}
			out = append(out, first.head)
		}
		first.after, first.entries = first.entries[0].GetKey(), first.entries[1:]
		if err := first.fill(ctx, c, limit); err != nil {
			return nil, 0, err
		}
	}
}

// eachTail starts the reads of a few shards at a time.
func eachTail(tails []*requestTail, fn func(*requestTail) error) error {
	n := min(len(tails), 8)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			for j := i; j < len(tails) && errs[i] == nil; j += n {
				errs[i] = fn(tails[j])
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}
