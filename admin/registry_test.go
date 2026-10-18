package admin

import (
	"slices"
	"testing"
	"time"

	"github.com/mashiro/urdr/store"
)

func TestInUse(t *testing.T) {
	t.Parallel()
	now := time.Now()
	ago := func(d time.Duration) time.Time { return now.Add(-d) }
	entry := func(kind store.Kind, name, digest string, first, last time.Time) store.RegistryEntry {
		return store.RegistryEntry{Kind: kind, Name: name, Digest: digest, Version: digest, FirstSeenAt: first, LastSeenAt: last}
	}
	for _, tc := range []struct {
		name    string
		entries []store.RegistryEntry
		want    []string
		version string
	}{
		{"one version", []store.RegistryEntry{
			entry(store.KindProjection, "p", "a", ago(time.Hour), now),
		}, []string{"projection p a"}, "a"},
		{"two versions running side by side: the newer", []store.RegistryEntry{
			entry(store.KindProjection, "p", "a", ago(48*time.Hour), now),
			entry(store.KindProjection, "p", "b", ago(time.Hour), ago(5*time.Minute)),
		}, []string{"projection p b"}, "a"},
		{"after a rollback: the older once the newer stopped, and the newer union", []store.RegistryEntry{
			entry(store.KindProjection, "p", "a", ago(48*time.Hour), now),
			entry(store.KindProjection, "p", "b", ago(time.Hour), ago(30*time.Minute)),
			entry(store.KindUnion, "u", "a", ago(48*time.Hour), now),
			entry(store.KindUnion, "u", "b", ago(time.Hour), ago(30*time.Minute)),
		}, []string{"projection p a", "union u b"}, "a"},
		{"what no process runs any more is gone, and a union stays", []store.RegistryEntry{
			entry(store.KindProjection, "old", "a", ago(48*time.Hour), ago(2*time.Hour)),
			entry(store.KindProjection, "p", "a", ago(48*time.Hour), now),
			entry(store.KindReactor, "r", "a", ago(48*time.Hour), ago(2*time.Hour)),
			entry(store.KindStreamType, "s", "a", ago(48*time.Hour), ago(2*time.Hour)),
			entry(store.KindUnion, "u", "a", ago(48*time.Hour), ago(2*time.Hour)),
		}, []string{"projection p a", "union u a"}, "a"},
		{"while the application is down, what it ran stays", []store.RegistryEntry{
			entry(store.KindProjection, "p", "a", ago(96*time.Hour), ago(72*time.Hour)),
			entry(store.KindReactor, "r", "a", ago(200*time.Hour), ago(72*time.Hour+time.Hour)),
			entry(store.KindReactor, "r", "b", ago(96*time.Hour), ago(72*time.Hour+time.Minute)),
		}, []string{"projection p a", "reactor r b"}, "a"},
		{"a name last recorded within the hour, by itself", []store.RegistryEntry{
			entry(store.KindProjection, "p", "a", ago(48*time.Hour), now),
			entry(store.KindProjection, "q", "a", ago(48*time.Hour), ago(40*time.Minute)),
		}, []string{"projection p a", "projection q a"}, "a"},
	} {
		got, version := inUse(tc.entries)
		var names []string
		for _, e := range got {
			names = append(names, string(e.Kind)+" "+e.Name+" "+e.Digest)
		}
		if !slices.Equal(names, tc.want) || version != tc.version {
			t.Errorf("%s: inUse = %v, version %q; want %v, %q", tc.name, names, version, tc.want, tc.version)
		}
	}
}

func TestInUseReportsWhenAnyVersionWasLastRecorded(t *testing.T) {
	t.Parallel()
	now := time.Now()
	got, _ := inUse([]store.RegistryEntry{
		{Kind: store.KindProjection, Name: "p", Digest: "a", FirstSeenAt: now.Add(-time.Hour), LastSeenAt: now},
		{Kind: store.KindProjection, Name: "p", Digest: "b", FirstSeenAt: now.Add(-time.Minute), LastSeenAt: now.Add(-time.Second)},
	})
	if len(got) != 1 || got[0].Digest != "b" || !got[0].LastSeenAt.Equal(now) {
		t.Errorf("inUse = %+v, want b last seen now", got)
	}
}
