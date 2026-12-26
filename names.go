package urdr

import (
	"fmt"
	"maps"
	"slices"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

// handlerNames maps the names that the code of an Action's handler has to the
// names that the Cell stores. They are the same without WithStoredName and
// WithStoredEffect.
type handlerNames struct {
	name, stored string
	// effects has the stored names of the renamed effects.
	effects map[string]string
}

// newHandlerNames panics if a stored name cannot be told from another one.
func newHandlerNames(name string, o actionOptions) *handlerNames {
	n := &handlerNames{name: name, stored: name, effects: o.storedEffects}
	if o.renamed {
		if !cellatomic.ValidName(o.storedName) || o.storedName == name {
			panic(fmt.Sprintf("urdr: WithStoredName(%q) needs the name that the handler %q had before", o.storedName, name))
		}
		n.stored = o.storedName
	}
	former := map[string]string{}
	for _, effect := range slices.Sorted(maps.Keys(n.effects)) {
		stored := n.effects[effect]
		if !cellatomic.ValidName(effect) || !cellatomic.ValidName(stored) || stored == effect {
			panic(fmt.Sprintf("urdr: WithStoredEffect(%q, %q) needs a new name and the one that the effect had before", effect, stored))
		}
		if other, ok := former[stored]; ok {
			panic(fmt.Sprintf("urdr: the effects %q and %q of the handler %q have the same stored name %q", other, effect, name, stored))
		}
		if _, ok := n.effects[stored]; ok {
			panic(fmt.Sprintf("urdr: the handler %q cannot use the name %q for another effect, because it is the stored name of %q", name, stored, effect))
		}
		former[stored] = effect
	}
	return n
}

// effect returns the stored name of an effect or a step. It panics if the name is
// the stored one of another: both would be one.
func (n *handlerNames) effect(name string) string {
	if n == nil {
		return name
	}
	if stored, ok := n.effects[name]; ok {
		return stored
	}
	if now := n.current(name); now != name {
		panic(fmt.Sprintf("urdr: the handler %q cannot use the name %q for another effect, because it is the stored name of %q", n.name, name, now))
	}
	return name
}

// current returns the name that the code has for a stored effect.
func (n *handlerNames) current(stored string) string {
	if n != nil {
		for name, s := range n.effects {
			if s == stored {
				return name
			}
		}
	}
	return stored
}

// both describes a stored effect with the names that the code and the Cell have.
func (n *handlerNames) both(stored string) string { return bothNames(n.current(stored), stored) }

func bothNames(name, stored string) string {
	if name == stored {
		return name
	}
	return fmt.Sprintf("%s (stored as %s)", name, stored)
}

// takeNames keeps the names of a handler apart from those of all others. The name
// that a renamed handler had stays taken.
func (a *App) takeNames(n *handlerNames) {
	for _, name := range slices.Compact([]string{n.name, n.stored}) {
		other, ok := a.processors[name]
		if !ok {
			continue
		}
		if other.name == name && n.name == name {
			panic("urdr: duplicate processing ID " + name)
		}
		panic(fmt.Sprintf("urdr: the handlers %q and %q both use the processing ID %q, which one of them stores (WithStoredName)", bothNames(other.name, other.stored), bothNames(n.name, n.stored), name))
	}
	a.processors[n.name], a.processors[n.stored] = n, n
}

// renamed returns the names of the handlers of a group that the Cell stores under
// other ones.
func (a *App) renamed(r *reactor) []*v.RenamedHandler {
	var out []*v.RenamedHandler
	for _, h := range r.contract.GetHandlers() {
		n := a.processors[h.GetProcessingId()]
		if n == nil || n.name == n.stored && len(n.effects) == 0 {
			continue
		}
		var effects []*v.RenamedEffect
		for _, name := range slices.Sorted(maps.Keys(n.effects)) {
			effects = append(effects, v.RenamedEffect_builder{StoredName: n.effects[name], Name: name}.Build())
		}
		out = append(out, v.RenamedHandler_builder{ProcessingId: n.stored, Name: n.name, Effects: effects}.Build())
	}
	return out
}

// effectName describes the effect of a stored send.
func (a *App) effectName(s *v.EffectSend) string {
	return a.processors[s.GetProcessingId()].both(s.GetName())
}
