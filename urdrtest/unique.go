package urdrtest

import (
	"context"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

// Pointer identity is the generation of one stream's namespace.
type claimGroup struct {
	ref    store.StreamRef
	values map[string]bool
}

func (c *Cluster) owner(k cellatomic.Key) store.StreamRef {
	if g := c.claims[k]; g != nil && c.groups[g.ref][k.Namespace] == g {
		return g.ref
	}
	return store.StreamRef{}
}

func (c *Cluster) applyClaims(r *v.CommitAtomicRequest) error {
	keys, reset := cellatomic.Targets(r)
	current := make(map[cellatomic.Key]store.StreamRef)
	for k := range keys {
		if ref := c.owner(k); ref.ID != "" {
			current[k] = ref
		}
	}
	next, err := cellatomic.Changes(current, r)
	if err != nil {
		return err
	}
	for s := range reset {
		if g := c.groups[s.Stream][s.Namespace]; g != nil {
			c.stale = append(c.stale, map[string]*claimGroup{s.Namespace: g})
			delete(c.groups[s.Stream], s.Namespace)
		}
	}
	for k := range keys {
		if prior := c.claims[k]; prior != nil {
			delete(prior.values, k.Value)
			delete(c.claims, k)
		}
		if ref, ok := next[k]; ok {
			if c.groups[ref] == nil {
				c.groups[ref] = make(map[string]*claimGroup)
			}
			g := c.groups[ref][k.Namespace]
			if g == nil {
				g = &claimGroup{ref: ref, values: make(map[string]bool)}
				c.groups[ref][k.Namespace] = g
			}
			g.values[k.Value] = true
			c.claims[k] = g
		}
	}
	return nil
}

// SweepUnique removes one page of detached groups under the commit lock.
func (c *Cluster) SweepUnique(ctx context.Context, _ *v.SweepUniqueRequest) (*v.SweepUniqueResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if len(c.stale) == 0 {
		return &v.SweepUniqueResponse{}, nil
	}
	groups := c.stale[0]
	for ns, g := range groups {
		n := 0
		for value := range g.values {
			k := cellatomic.Key{Namespace: ns, Value: value}
			if c.claims[k] == g {
				delete(c.claims, k)
			}
			delete(g.values, value)
			n++
			if n == cellatomic.SweepSize {
				break
			}
		}
		if len(g.values) == 0 {
			delete(groups, ns)
		}
		break
	}
	if len(groups) == 0 {
		c.stale[0] = nil
		c.stale = c.stale[1:]
	}
	return v.SweepUniqueResponse_builder{Progress: true}.Build(), nil
}
