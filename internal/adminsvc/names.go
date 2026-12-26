package adminsvc

import (
	"context"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
)

// names has the handlers whose code has other names than the Cell, by processing
// ID.
type names map[string]*urdrv1.RenamedHandler

func (s *Service) names(ctx context.Context) (names, error) {
	app, err := s.app.Application(ctx)
	if err != nil {
		return nil, err
	}
	out := names{}
	for _, r := range app.GetReactors() {
		for _, h := range r.GetRenamedHandlers() {
			out[h.GetProcessingId()] = h
		}
	}
	return out, nil
}

// handler returns the name in the code, or nothing if the handler has only one.
func (n names) handler(stored string) string {
	if name := n[stored].GetName(); name != stored {
		return name
	}
	return ""
}

// effect is handler for an effect of it.
func (n names) effect(handler, stored string) string {
	for _, e := range n[handler].GetEffects() {
		if e.GetStoredName() == stored {
			return e.GetName()
		}
	}
	return ""
}

// stored returns the processing ID of a handler by either of its names.
func (n names) stored(handler string) string {
	for id, h := range n {
		if h.GetName() == handler {
			return id
		}
	}
	return handler
}
