package emission

import (
	"slices"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// plan is how to get from the active contract to one with the declared parts.
type plan struct {
	contract *v.EmissionContract
	closed   []*v.ClosedEvents
	// rebuild lists the namespaces whose claims do not follow from the new
	// rules, and claiming the stream types that have claims there.
	rebuild, claiming []string
	draining          []string
	groups            []*v.GroupMove
}

// written tells whether the Cell has an event of a stream type.
type written func(streamType string) (bool, error)

func conflict(format string, args ...any) error {
	return connect.Errorf(connect.CodeFailedPrecondition, format, args...)
}

// extension adds what no stored event contradicts and no slow writer can miss.
// The rest of declared stays out.
func extension(active, declared *v.EmissionContract, has written) (*v.EmissionContract, error) {
	next := proto.CloneOf(active)
	for _, t := range declared.GetTypes() {
		a := find(active, t.GetStreamType())
		old, err := has(t.GetStreamType())
		if err != nil {
			return nil, err
		}
		same := a != nil && a.GetEventUnion() == t.GetEventUnion() && sameCases(a, t) == nil
		if !old && (!same || Rules(a) != Rules(t)) && keepsWork(active, t) {
			replaceType(next, marked(a, t))
			continue
		}
		if !same {
			continue
		}
		// A new case waits for the processing that this App requires for it.
		var waiting []string
		for _, r := range declared.GetRequired() {
			if r.GetStreamType() == t.GetStreamType() {
				waiting = append(waiting, pending(active, r)...)
			}
		}
		n := find(next, t.GetStreamType())
		for _, c := range t.GetCases() {
			if k := caseOf(n, c.GetNumber()); k != nil {
				k.SetIgnorable(k.GetIgnorable() || c.GetIgnorable())
				continue
			}
			waits := old && slices.ContainsFunc(reaches(t, c), func(name string) bool { return slices.Contains(waiting, name) })
			if !waits {
				added := proto.CloneOf(c)
				added.SetUnused(true)
				n.SetCases(append(n.GetCases(), added))
			}
		}
		if err := checkType(n); err != nil {
			// What a new case becomes is a case that waits.
			n.SetCases(proto.CloneOf(a).GetCases())
		}
	}
	for _, r := range declared.GetRequired() {
		if len(held(active, r)) > 0 {
			continue
		}
		old, err := has(r.GetStreamType())
		if err != nil {
			return nil, err
		}
		if !old {
			next.SetRequired(append(next.GetRequired(), proto.CloneOf(r)))
		}
	}
	normalize(next)
	return next, nil
}

// keepsWork tells whether t has every case that someone is required to handle.
func keepsWork(active *v.EmissionContract, t *v.EmissionType) bool {
	return !slices.ContainsFunc(active.GetRequired(), func(r *v.RequiredProcessing) bool {
		return r.GetStreamType() == t.GetStreamType() && slices.ContainsFunc(r.GetCases(), func(name string) bool {
			return !slices.ContainsFunc(t.GetCases(), func(c *v.EmissionCase) bool { return c.GetName() == name })
		})
	})
}

func replaceType(c *v.EmissionContract, t *v.EmissionType) {
	types := slices.DeleteFunc(slices.Clone(c.GetTypes()), func(o *v.EmissionType) bool { return o.GetStreamType() == t.GetStreamType() })
	c.SetTypes(append(types, proto.CloneOf(t)))
	normalize(c)
}

// change is the operation with the given number. It takes over all of declared
// and the groups that change hands, and says which events to close until then.
func change(active, declared *v.EmissionContract, ended []*v.EndedProcessing, moves handover, has written, number uint64) (*plan, error) {
	p := &plan{contract: proto.CloneOf(active)}
	whole := func(typ string) { p.shut(v.ClosedEvents_builder{StreamType: typ}.Build()) }
	rebuild := map[string]bool{}
	for _, t := range declared.GetTypes() {
		typ := t.GetStreamType()
		a := find(active, typ)
		old, err := has(typ)
		if err != nil {
			return nil, err
		}
		if !old && a == nil {
			replaceType(p.contract, t)
			continue
		}
		if a == nil {
			// Nobody has checked the stored events of this type.
			whole(typ)
			replaceType(p.contract, t)
			for _, c := range t.GetClaims() {
				rebuild[c.GetNamespace()] = true
			}
			continue
		}
		if a.GetEventUnion() != t.GetEventUnion() {
			return nil, conflict("the stream type %q stores %s, which cannot change to %s", typ, a.GetEventUnion(), t.GetEventUnion())
		}
		if err := sameCases(a, t); err != nil {
			return nil, err
		}
		converted := a.GetConversion() != t.GetConversion()
		if converted {
			whole(typ)
			for _, c := range slices.Concat(a.GetClaims(), t.GetClaims()) {
				rebuild[c.GetNamespace()] = true
			}
			p.drain(active, func(r *v.RequiredProcessing) bool { return r.GetStreamType() == typ })
		}
		for _, c := range slices.Concat(a.GetClaims(), t.GetClaims()) {
			before, had := claimVersion(a, c.GetNamespace())
			after, has := claimVersion(t, c.GetNamespace())
			if had != has || before != after {
				whole(typ)
				rebuild[c.GetNamespace()] = true
			}
		}
		// Stored events never lose their case, also when the code no longer
		// has it. Without this release's word on it, such a case may become any.
		n := marked(a, t)
		for _, c := range n.GetCases() {
			if caseOf(a, c.GetNumber()) != nil {
				// The operation takes over at its end what commands do meanwhile.
				c.SetUnused(false)
			}
		}
		for _, c := range a.GetCases() {
			if slices.ContainsFunc(n.GetCases(), func(k *v.EmissionCase) bool { return k.GetNumber() == c.GetNumber() }) {
				continue
			}
			if converted && !c.GetUnused() && !c.GetIgnorable() {
				return nil, conflict("the stream type %q has stored events of the case %q, which this release does not know: keep the case in %s", typ, c.GetName(), t.GetEventUnion())
			}
			kept := proto.CloneOf(c)
			kept.SetUnused(false)
			n.SetCases(append(n.GetCases(), kept))
		}
		replaceType(p.contract, n)
	}
	ended, err := moves.required(p, active, declared, ended, number)
	if err != nil {
		return nil, err
	}
	for _, r := range declared.GetRequired() {
		if moves.changes(r.GetSubscriber()) {
			continue
		}
		if h := held(active, r); len(h) > 0 {
			if !owns(h, r) {
				return nil, conflict("%s is required under another contract, which only a handover can change", work(r))
			}
			continue
		}
		old, err := has(r.GetStreamType())
		if err != nil {
			return nil, err
		}
		n := proto.CloneOf(r)
		if old || find(active, r.GetStreamType()) != nil {
			n.SetSinceOperation(number)
			p.shut(closing(find(p.contract, r.GetStreamType()), r.GetCases()))
		}
		p.contract.SetRequired(append(p.contract.GetRequired(), n))
	}
	for _, e := range ended {
		want := v.RequiredProcessing_builder{Subscriber: e.GetSubscriber(), ProcessingId: e.GetProcessingId(), StreamType: e.GetStreamType()}.Build()
		held := held(p.contract, want)
		if len(held) == 0 || held[0].GetSinceOperation() == number || requires(declared, want) {
			return nil, conflict("%s has no obligation for the stream type %q to end, or this App still requires it", work(want), e.GetStreamType())
		}
		for _, h := range held {
			h.SetUntilOperation(number)
			p.shut(closing(find(p.contract, h.GetStreamType()), h.GetCases()))
		}
		p.drain(active, func(r *v.RequiredProcessing) bool { return sameWork(r, want) })
	}
	p.regenerate(active, rebuild, number, whole)
	for _, typ := range p.claiming {
		if err := readable(find(p.contract, typ), find(declared, typ), find(active, typ)); err != nil {
			return nil, err
		}
	}
	normalize(p.contract)
	for _, c := range p.closed {
		if n := len(find(p.contract, c.GetStreamType()).GetCases()); n == len(c.GetNumbers()) {
			c.SetNumbers(nil)
		}
	}
	slices.SortFunc(p.closed, func(a, b *v.ClosedEvents) int {
		if a.GetStreamType() < b.GetStreamType() {
			return -1
		}
		return 1
	})
	return p, nil
}

// readable tells whether the release that declares mine can find the claims in
// the stored events of a stream type. It runs before anything closes. active says
// which cases nobody has stored. Commands store none while such a change runs.
func readable(t, mine, active *v.EmissionType) error {
	if mine == nil {
		return conflict("this release does not register the stream type %q, which claims unique values in a namespace that the change rebuilds", t.GetStreamType())
	}
	for _, c := range t.GetCases() {
		if !caseOf(active, c.GetNumber()).GetUnused() && !slices.ContainsFunc(mine.GetCases(), func(k *v.EmissionCase) bool { return k.GetNumber() == c.GetNumber() }) {
			return conflict("this release does not know the case %q of the stream type %q, which may claim unique values that the change rebuilds: keep the case in %s", c.GetName(), t.GetStreamType(), t.GetEventUnion())
		}
	}
	return nil
}

// shut adds events to those that nobody may store until the operation ends.
func (p *plan) shut(c *v.ClosedEvents) {
	i := slices.IndexFunc(p.closed, func(o *v.ClosedEvents) bool { return o.GetStreamType() == c.GetStreamType() })
	if i < 0 {
		p.closed = append(p.closed, c)
		return
	}
	if o := p.closed[i]; len(o.GetNumbers()) == 0 || len(c.GetNumbers()) == 0 {
		o.SetNumbers(nil)
	} else {
		o.SetNumbers(slices.Compact(slices.Sorted(slices.Values(append(o.GetNumbers(), c.GetNumbers()...)))))
	}
}

// shutHandler closes the events that a handler takes. Nobody has checked those
// of a stream type that the contract does not have.
func (p *plan) shutHandler(c *v.EmissionContract, h *v.GroupHandler) {
	t := find(c, h.GetStreamType())
	if t == nil {
		p.shut(v.ClosedEvents_builder{StreamType: h.GetStreamType()}.Build())
	} else if becomes(t, h.GetCases()) {
		p.shut(closing(t, h.GetCases()))
	}
}

// owns tells whether the obligations have the cases and the contract of r.
func owns(held []*v.RequiredProcessing, r *v.RequiredProcessing) bool {
	var cases []string
	for _, h := range held {
		if h.GetContractId() != r.GetContractId() {
			return false
		}
		cases = append(cases, h.GetCases()...)
	}
	return len(cases) == len(r.GetCases()) && len(without(cases, r.GetCases())) == 0
}

func requires(c *v.EmissionContract, r *v.RequiredProcessing) bool { return len(held(c, r)) > 0 }

// wait makes the change wait for everything that a group has to handle.
func (p *plan) wait(name string) {
	if !slices.Contains(p.draining, name) {
		p.draining = append(p.draining, name)
	}
}

func (p *plan) drain(active *v.EmissionContract, of func(*v.RequiredProcessing) bool) {
	for _, r := range active.GetRequired() {
		if r.GetUntilOperation() == 0 && r.GetContractId() != "" && of(r) {
			p.wait(r.GetSubscriber())
		}
	}
}

// regenerate numbers the claims to rebuild and closes every stream type that
// has some in the same namespaces, before or after the change.
func (p *plan) regenerate(active *v.EmissionContract, namespaces map[string]bool, number uint64, whole func(string)) {
	generations := slices.DeleteFunc(slices.Clone(p.contract.GetGenerations()), func(g *v.ClaimGeneration) bool { return namespaces[g.GetNamespace()] })
	for ns := range namespaces {
		p.rebuild = append(p.rebuild, ns)
		generations = append(generations, v.ClaimGeneration_builder{Namespace: ns, Generation: number}.Build())
	}
	p.contract.SetGenerations(generations)
	slices.Sort(p.rebuild)
	for _, t := range p.contract.GetTypes() {
		claims := slices.ContainsFunc(t.GetClaims(), func(c *v.ClaimRule) bool { return namespaces[c.GetNamespace()] })
		if claims {
			p.claiming = append(p.claiming, t.GetStreamType())
		}
		before := slices.ContainsFunc(find(active, t.GetStreamType()).GetClaims(), func(c *v.ClaimRule) bool { return namespaces[c.GetNamespace()] })
		if claims || before {
			whole(t.GetStreamType())
		}
	}
}
