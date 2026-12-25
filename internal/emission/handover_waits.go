package emission

import (
	"slices"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// waits checks the Views that the new contracts wait for. A condition that the
// former handler did not have holds only for the events after the change,
// because the handler can have run without it before. So these events are
// closed until the former owner is done.
//
// Until the activation the View knows the former group as its dependent. That
// one has every event left for which a new owner of the handler will wait.
func (h handover) waits(tx planned, p *plan) error {
	for _, m := range h {
		if err := m.stillCovers(tx); err != nil {
			return err
		}
		for _, g := range m.groups {
			for _, view := range waitsOf(g.contract) {
				state, err := readView(tx.Get, view)
				if err != nil {
					return err
				}
				if state == nil {
					return cellstate.ViewNotStarted(g.name, view)
				}
				if err := covers(tx, state.GetServing(), g.name, view, g.contract); err != nil {
					return err
				}
			}
			for _, now := range g.contract.GetHandlers() {
				if !m.waited(now) {
					p.shutHandler(p.contract, now)
					p.wait(m.name())
				}
			}
		}
	}
	return nil
}

// stillCovers checks the dependents of a View whose serving generation gets
// another contract.
func (m *move) stillCovers(tx planned) error {
	view, _, ok := cellstate.TrackedView(m.name())
	if !ok || m.from.GetGeneration() == "" {
		return nil
	}
	state, err := readView(tx.Get, view)
	if err != nil || state.GetServing() != m.name() {
		return err
	}
	for _, name := range state.GetDependents() {
		g, err := tx.Group(name)
		if err != nil {
			return err
		}
		if err := covers(tx, m.name(), name, view, g); err != nil {
			return err
		}
	}
	return nil
}

// waited tells whether the former handler ran only under the conditions of the
// new one. A View that is public has applied the event too.
func (m *move) waited(now *v.GroupHandler) bool {
	if len(now.GetWaits()) == 0 {
		return true
	}
	return slices.ContainsFunc(m.from.GetHandlers(), func(old *v.GroupHandler) bool {
		return old.GetProcessingId() == now.GetProcessingId() && old.GetStreamType() == now.GetStreamType() &&
			len(without(now.GetCases(), old.GetCases())) == 0 &&
			!slices.ContainsFunc(now.GetWaits(), func(w *v.ViewWait) bool {
				return !slices.ContainsFunc(old.GetWaits(), func(o *v.ViewWait) bool {
					return o.GetView() == w.GetView() && (o.GetPublic() || !w.GetPublic())
				})
			})
	})
}

// moveWaits makes the new owners the dependents of the Views, in the transaction
// that gives them the handlers. No omission and no switch can miss both owners.
func (h handover) moveWaits(tx Tx) error {
	for _, m := range h {
		views := waitsOf(m.from)
		for _, g := range m.groups {
			views = append(views, waitsOf(g.contract)...)
		}
		slices.Sort(views)
		for _, view := range slices.Compact(views) {
			state, err := readView(tx.Get, view)
			if err != nil {
				return err
			}
			if state == nil {
				return damaged(viewKey + view)
			}
			names := slices.DeleteFunc(state.GetDependents(), func(name string) bool { return name == m.name() })
			for _, g := range m.groups {
				if slices.Contains(waitsOf(g.contract), view) {
					names = append(names, g.name)
				}
			}
			slices.Sort(names)
			state.SetDependents(slices.Compact(names))
			if err := saveView(tx, state); err != nil {
				return err
			}
		}
	}
	return nil
}
