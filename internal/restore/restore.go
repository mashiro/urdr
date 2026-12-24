// Package restore holds the rules of recovery.Storage that every backend shares.
package restore

import (
	"cmp"
	"encoding/json"
	"reflect"
	"slices"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

func refuse(format string, args ...any) error {
	return connect.Errorf(connect.CodeFailedPrecondition, "recovery: "+format, args...)
}

// Begin checks the epoch of an Isolate call. It reports begun when an earlier
// call already started the epoch.
func Begin(h logposition.History, isolated bool, epoch string) (begun bool, err error) {
	switch {
	case !store.ValidEpoch(epoch):
		return false, connect.NewError(connect.CodeInvalidArgument, "recovery: invalid epoch: use recovery.NewEpoch")
	case h.Current() == epoch && isolated:
		return true, nil
	case h.Has(epoch):
		return false, refuse("the storage had the epoch before: a restore needs a new one")
	}
	return false, nil
}

// Subscriber is a subscriber that a restore pauses. Isolate has to find every
// name that has a marker, also one without a lane: the marker can say that the
// subscriber runs.
type Subscriber struct {
	Name           string
	HandlerVersion uint64
}

// Marked adds the subscriber of a marker unless subs has it. Pause replaces the
// marker, so a damaged one only loses its handler version.
func Marked(subs []Subscriber, marker *v.StateEntry) []Subscriber {
	s := Subscriber{Name: cellstate.MarkedName(marker.GetKey())}
	if slices.ContainsFunc(subs, func(have Subscriber) bool { return have.Name == s.Name }) {
		return subs
	}
	var m cellstate.Marker
	if cellstate.Decode(marker, &m) == nil {
		s.HandlerVersion = m.HandlerVersion
	}
	return append(subs, s)
}

// Pause returns the state change that pauses the subscribers and makes their
// earlier failures outdated.
func Pause(subs ...Subscriber) *v.ApplyStateRequest {
	subs = slices.Clone(subs)
	slices.SortFunc(subs, func(a, b Subscriber) int { return cmp.Compare(a.Name, b.Name) })
	r := &v.ApplyStateRequest{}
	names := make([]string, len(subs))
	for i, s := range subs {
		names[i] = s.Name
		marker := cellstate.Mark(s.Name, cellstate.Marker{Paused: true, HandlerVersion: s.HandlerVersion})
		r.SetChanges(append(r.GetChanges(), marker.GetChanges()...))
	}
	r.SetChanges(append(r.GetChanges(), cellstate.PauseAudits("restore", names...)...))
	return r
}

// NewReport starts the report of an isolated storage.
func NewReport(source string, h logposition.History, isolated bool) (*recovery.Report, error) {
	if !isolated || len(h) < 2 {
		return nil, refuse("the storage is not isolated")
	}
	return &recovery.Report{Source: source, Epoch: h.Current(), Previous: h[len(h)-2].ID, Questions: recovery.Questions()}, nil
}

// Resumed reports whether an earlier call with the same approval already opened
// the storage. stored is the approval of the current epoch, if any.
func Resumed(h logposition.History, isolated bool, stored []byte, a recovery.Approval) (bool, error) {
	if isolated {
		return false, nil
	}
	var earlier recovery.Approval
	if len(stored) > 0 {
		if err := json.Unmarshal(stored, &earlier); err != nil {
			return false, connect.NewError(connect.CodeDataLoss, "recovery: invalid stored approval").WithCause(err)
		}
		if a.Epoch == h.Current() && reflect.DeepEqual(earlier, a) {
			return true, nil
		}
	}
	return false, refuse("the storage is not isolated")
}

// Approve checks the approval against a new report and encodes it for storage.
func Approve(r *recovery.Report, a recovery.Approval) ([]byte, error) {
	if err := a.Check(r); err != nil {
		return nil, err
	}
	return json.Marshal(a)
}
