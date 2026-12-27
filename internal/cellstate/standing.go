package cellstate

import (
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// Standing is what a subscriber has not resolved, across its shards. It has the
// fields of urdr.Outstanding.
type Standing struct {
	Oldest        string
	OldestAt      time.Time
	FullShards    int
	FullSince     time.Time
	Waiting       int
	WaitingSince  time.Time
	UnknownSends  uint64
	UnknownSince  time.Time
	OperatorSkips uint64
	Frozen        bool
}

// Event takes an unresolved event into account. Only the oldest one stays.
func (s *Standing) Event(position string, at time.Time) {
	if s.Oldest == "" || at.Before(s.OldestAt) {
		s.Oldest, s.OldestAt = position, at.UTC()
	}
}

// Lag is the age of the oldest unresolved event.
func (s Standing) Lag() time.Duration {
	if s.Oldest == "" {
		return 0
	}
	return max(0, time.Since(s.OldestAt))
}

// Lane adds a shard. The caller has set the numbers of its parked streams to those
// of the entries.
func (s *Standing) Lane(l Lane) {
	if l.ParkLimit > 0 && l.Counted() >= int(l.ParkLimit) {
		s.FullShards++
		s.FullSince = Earlier(s.FullSince, l.FullSince.UTC())
	}
	for _, e := range l.Effects {
		s.UnknownSends += e.Sends
		s.UnknownSince = Earlier(s.UnknownSince, e.Since.UTC())
	}
	s.OperatorSkips += l.OperatorSkips
}

// Failure adds the failure entry of a shard, which can be missing.
func (s *Standing) Failure(e *v.StateEntry) error {
	if e.GetVersion() == 0 {
		return nil
	}
	var f Failure
	if err := Decode(e, &f); err != nil {
		return err
	}
	s.wait(f)
	return nil
}

// MaxStanding bounds the parked streams of a shard that a status reads. A subscriber has
// up to 1,000 in all, or 16 for each shard if that is more.
func MaxStanding(shards int) int { return max(16, 1000/shards) }

// Parks adds the parked streams of a shard. p has the first ones of the index, up to
// MaxStanding. Those that are retried at a time come first there, and then the ones that
// have waited longest. It returns how many others there are.
func (s *Standing) Parks(p Parks, l Lane) uint64 {
	for _, f := range p.streams {
		s.wait(f)
	}
	rest := max(0, l.Parked-p.Len())
	s.Waiting += min(rest, l.Parked-l.Counted())
	return uint64(rest)
}

func (s *Standing) wait(f Failure) {
	if f.Waits > 0 && !f.skips(f.Position) {
		s.Waiting++
		s.WaitingSince = Earlier(s.WaitingSince, f.Since.UTC())
	}
}

// Describe writes it to the message of the progress.
func (s Standing) Describe(p *v.Progress) {
	p.SetOldest(s.Oldest)
	p.SetFullShards(uint32(s.FullShards))
	p.SetWaiting(uint32(s.Waiting))
	p.SetUnknownSends(s.UnknownSends)
	p.SetOperatorSkips(s.OperatorSkips)
	p.SetFrozen(s.Frozen)
	for _, f := range []struct {
		at  time.Time
		set func(*timestamppb.Timestamp)
	}{{s.OldestAt, p.SetOldestAt}, {s.FullSince, p.SetFullSince}, {s.WaitingSince, p.SetWaitingSince}, {s.UnknownSince, p.SetUnknownSince}} {
		if !f.at.IsZero() {
			f.set(timestamppb.New(f.at))
		}
	}
}

// StandingOf reads what Describe wrote.
func StandingOf(p *v.Progress) Standing {
	at := func(t *timestamppb.Timestamp) time.Time {
		if t == nil {
			return time.Time{}
		}
		return t.AsTime()
	}
	return Standing{
		Oldest: p.GetOldest(), OldestAt: at(p.GetOldestAt()),
		FullShards: int(p.GetFullShards()), FullSince: at(p.GetFullSince()),
		Waiting: int(p.GetWaiting()), WaitingSince: at(p.GetWaitingSince()),
		UnknownSends: p.GetUnknownSends(), UnknownSince: at(p.GetUnknownSince()),
		OperatorSkips: p.GetOperatorSkips(), Frozen: p.GetFrozen(),
	}
}
