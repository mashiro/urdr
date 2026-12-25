package urdr

import (
	"context"
	"encoding/json"
	"log/slog"
	"maps"
	"slices"
	"time"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

// reactorHandlers is what one release takes under a name. The contract of a View
// or an Action keeps other releases out, but a relay has none: releases of it
// that differ at one handler version pass each other's events.
type reactorHandlers struct {
	Version uint64
	// Takes counts the handlers of each event, as "stream type/case".
	Takes map[string]int
}

func (r *reactor) recorded() reactorHandlers {
	takes := map[string]int{}
	for typ, handlers := range r.handlers {
		for i := range handlers {
			var cases []string
			if i < len(r.takes[typ]) { // A relay names no cases.
				cases = r.takes[typ][i]()
			}
			if cases == nil {
				cases = slices.Collect(maps.Keys(casesOf(r.app.streams[typ])))
			}
			for _, c := range cases {
				takes[typ+"/"+c]++
			}
		}
	}
	return reactorHandlers{Version: r.version, Takes: takes}
}

// more returns the events that h has more handlers for than other.
func (h reactorHandlers) more(other reactorHandlers) []string {
	var events []string
	for _, e := range slices.Sorted(maps.Keys(h.Takes)) {
		if h.Takes[e] > other.Takes[e] {
			events = append(events, e)
		}
	}
	return events
}

// warnMixedReleases logs a warning for each release recorded recently that
// runs a relay of this process with other streams at the same handler
// version. A release that has just stopped looks the same, so this only
// warns. warned keeps the registry keys already reported.
func (a *App) warnMixedReleases(ctx context.Context, c *runConfig, warned map[string]bool) error {
	for _, r := range a.reactors {
		if r.relay == nil || !c.has(r) {
			continue
		}
		own := r.recorded()
		err := cellstate.Walk(ctx, a.cell, 0, registryPrefix(store.KindHandlers, r.name), func(row *urdrv1.StateEntry) error {
			var e store.RegistryEntry
			if err := cellstate.Decode(row, &e); err != nil {
				return err
			}
			// A running process records again every RecordEvery.
			if warned[row.GetKey()] || time.Since(e.LastSeenAt) > adminsvc.RecordEvery+time.Minute {
				return nil
			}
			var other reactorHandlers
			if err := json.Unmarshal(e.Data, &other); err != nil {
				return err
			}
			here, there := own.more(other), other.more(own)
			if other.Version != own.Version || len(here)+len(there) == 0 {
				return nil
			}
			warned[row.GetKey()] = true
			slog.WarnContext(ctx, "urdr: another release of this relay publishes different events",
				"reactor", r.name, "handler_version", own.Version,
				"more_events_here", here, "more_events_there", there, "last_recorded", e.LastSeenAt,
				"hint", "while both run, either can pass an event only the other publishes; raise urdr.WithHandlerVersion or use a new relay name")
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}
