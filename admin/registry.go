package admin

import (
	"time"

	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/store"
)

// alive is how long after a version was last recorded it may still be
// running: a running process records it every adminsvc.RecordEvery, and
// this allows for a recording retried for up to as long again.
const alive = 2 * adminsvc.RecordEvery

// inUse returns, by kind and name, the version in use of each kind and
// name the entries (store.Store.Registry's) hold, with LastSeenAt the last
// time any version of it was recorded, and the version of urdr of the
// entry recorded last.
//
// For a union or a command it is the version first seen last, since a newer
// descriptor still reads older events or commands after a rollback, and
// it stays. For the other kinds it is the
// one first seen last of those still running (recorded within alive of
// the last recording of the name), so that while two versions run side by
// side, as in a rolling deploy, it is usually the newer (a descriptor
// first seen in an older release keeps its time), and after a rollback the
// older once the newer stops. A stream type, projection or reactor last
// recorded more than adminsvc.ForgetAfter before the latest recording is
// left out: no process runs it any more. While the application is down
// nothing is recorded, so what it last ran stays.
func inUse(entries []store.RegistryEntry) ([]store.RegistryEntry, string) {
	var latest store.RegistryEntry
	for _, e := range entries {
		if e.LastSeenAt.After(latest.LastSeenAt) {
			latest = e
		}
	}
	var in []store.RegistryEntry
	for start := 0; start < len(entries); {
		end := start + 1
		for end < len(entries) && entries[end].Kind == entries[start].Kind && entries[end].Name == entries[start].Name {
			end++
		}
		if e, ok := pick(entries[start:end], latest.LastSeenAt); ok {
			in = append(in, e)
		}
		start = end
	}
	return in, latest.Version
}

// pick returns the version in use of one kind and name, if any.
func pick(versions []store.RegistryEntry, latest time.Time) (store.RegistryEntry, bool) {
	var seen time.Time
	for _, v := range versions {
		if v.LastSeenAt.After(seen) {
			seen = v.LastSeenAt
		}
	}
	// A command decodes the commands scheduled before too, and those
	// scheduled before it was removed.
	descriptor := versions[0].Kind == store.KindUnion || versions[0].Kind == store.KindCommand
	if !descriptor && latest.Sub(seen) > adminsvc.ForgetAfter {
		return store.RegistryEntry{}, false
	}
	var in store.RegistryEntry
	for _, v := range versions {
		if !descriptor && seen.Sub(v.LastSeenAt) > alive {
			continue
		}
		if in.Digest == "" || v.FirstSeenAt.After(in.FirstSeenAt) {
			in = v
		}
	}
	in.LastSeenAt = seen
	return in, true
}
