package cellstate

import (
	"encoding/json"
	"maps"
	"math"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// PendingEffects counts undecided sends at each position of a subscriber
// lane. Multiple sends at one position may finish independently. An empty
// lane needs no index or reads of historical decisions.
type PendingEffects map[string]pendingEvent

type pendingEvent struct {
	Stream  store.StreamRef
	Version uint64
	Sends   uint64
	// Since is when the first send of the event began. It stays while any of
	// them has no decision.
	Since time.Time
}

// After returns the index to commit with a changed effect. Only a first
// reservation and a final decision change the count.
func (p PendingEffects) After(rec *v.ClusterRecord, result *v.RecordEffectResponse) (PendingEffects, error) {
	r := result.GetRecord()
	pos := r.GetSend().GetPosition()
	e, ok := p[pos]
	if ok && (e.Stream != recordStream(rec) || e.Version != rec.GetVersion() || e.Sends == 0) {
		return nil, damagedEffects()
	}
	if !r.HasDecision() && r.GetAttempt() > 1 {
		if !ok {
			return nil, damagedEffects()
		}
		return p, nil
	}
	if r.HasDecision() {
		return p.resolved(pos)
	}
	if e.Sends == math.MaxUint64 {
		return nil, damagedEffects()
	}
	next := maps.Clone(p)
	if next == nil {
		next = PendingEffects{}
	}
	if e.Sends == 0 {
		e.Since = time.Now().UTC()
	}
	e.Stream, e.Version = recordStream(rec), rec.GetVersion()
	e.Sends++
	next[pos] = e
	// Bound the lane even if the destination never recovers. Finishing a
	// send can always free capacity.
	data, err := json.Marshal(next)
	if err != nil {
		return nil, err
	}
	if len(data) > 48<<10 {
		return nil, connect.NewError(connect.CodeResourceExhausted, "resolve pending sends on this shard before starting more")
	}
	return next, nil
}

// resolved returns the index after one send at the position got its decision.
func (p PendingEffects) resolved(pos string) (PendingEffects, error) {
	e, ok := p[pos]
	if !ok || e.Sends == 0 {
		return nil, damagedEffects()
	}
	next := maps.Clone(p)
	if e.Sends--; e.Sends == 0 {
		delete(next, pos)
	} else {
		next[pos] = e
	}
	return next, nil
}

func damagedEffects() error {
	return connect.NewError(connect.CodeDataLoss, "inconsistent pending effect index")
}

func unresolvedEffect() error {
	return connect.NewError(connect.CodeFailedPrecondition, "reconcile the pending send before passing its event")
}

// CanSkip checks the same lane that will lose its outstanding grant.
func (p PendingEffects) CanSkip(pos string) error {
	if _, ok := p[pos]; ok {
		return unresolvedEffect()
	}
	return nil
}

// CanDelete protects even a subscriber the operator has chosen to ignore.
func (p PendingEffects) CanDelete(ref store.StreamRef) error {
	for _, e := range p {
		if e.Stream == ref {
			return unresolvedEffect()
		}
	}
	return nil
}

// Forget returns the index without the sends of a stream, and their positions.
func (p PendingEffects) Forget(ref store.StreamRef) (PendingEffects, []string) {
	var gone []string
	next := PendingEffects{}
	for pos, e := range p {
		if e.Stream == ref {
			gone = append(gone, pos)
		} else {
			next[pos] = e
		}
	}
	return next, gone
}

// checkEffects lets an Ack park an unresolved event, or an earlier event
// of its stream, and still make progress on other streams.
func (s Settlement) checkEffects() error {
	if len(s.Effects) == 0 || !s.Moved && s.CatchUp == nil {
		return nil
	}
	parked := map[store.StreamRef]uint64{}
	for _, f := range s.Request.GetPark() {
		rec, err := s.Read(f.GetPosition())
		if err != nil {
			return err
		}
		if rec != nil {
			parked[recordStream(rec)] = rec.GetVersion()
		}
	}
	through := uint64(math.MaxUint64)
	if s.CatchUp != nil {
		through = s.CatchUp.Through
		// A new park determines where the next grant starts. A shorter
		// acknowledged prefix does not override that boundary.
		if pos := s.Request.GetThroughPosition(); pos != "" && len(parked) == 0 {
			rec, err := s.Read(pos)
			if err != nil {
				return err
			}
			if rec == nil {
				return unresolvedEffect()
			}
			through = rec.GetVersion()
		}
	}
	for pos, e := range s.Effects {
		if e.Sends == 0 || e.Version == 0 {
			return damagedEffects()
		}
		if s.CatchUp != nil {
			if e.Stream != s.CatchUp.Stream || e.Version < s.CatchUp.From || e.Version > through {
				continue
			}
		} else if passed, err := s.passes(pos); err != nil {
			return err
		} else if !passed {
			continue
		}
		if held, ok := parked[e.Stream]; !ok || held > e.Version {
			return unresolvedEffect()
		}
	}
	return nil
}
