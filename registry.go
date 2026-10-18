package urdr

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"maps"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// application describes what the App registered, each kind by name.
func (a *App) application() *urdrv1.Application {
	var streams []*urdrv1.StreamType
	var unions []*urdrv1.EventUnion
	seen := map[protoreflect.FullName]bool{}
	for _, typ := range slices.Sorted(maps.Keys(a.streams)) {
		oneof := a.streams[typ]
		union := oneof.Parent()
		cases := make([]string, oneof.Fields().Len())
		for i := range cases {
			cases[i] = string(oneof.Fields().Get(i).Name())
		}
		streams = append(streams, urdrv1.StreamType_builder{Name: typ, Union: string(union.FullName()), Cases: cases}.Build())
		if !seen[union.FullName()] {
			seen[union.FullName()] = true
			unions = append(unions, urdrv1.EventUnion_builder{Name: string(union.FullName()), Files: fileSet(union.ParentFile())}.Build())
		}
	}
	slices.SortFunc(unions, func(x, y *urdrv1.EventUnion) int { return cmp.Compare(x.GetName(), y.GetName()) })

	var projections []*urdrv1.Projection
	for _, p := range a.inlines {
		projections = append(projections, urdrv1.Projection_builder{Name: p.name, Rebuildable: p.reset != nil}.Build())
	}
	for _, p := range a.background {
		projections = append(projections, urdrv1.Projection_builder{Name: p.name, Background: true, Rebuildable: p.reset != nil}.Build())
	}
	slices.SortFunc(projections, func(x, y *urdrv1.Projection) int { return cmp.Compare(x.GetName(), y.GetName()) })

	var reactors []*urdrv1.Reactor
	for _, r := range a.reactors {
		reactors = append(reactors, urdrv1.Reactor_builder{Name: r.name, Partitions: uint32(r.partitions)}.Build())
	}
	slices.SortFunc(reactors, func(x, y *urdrv1.Reactor) int { return cmp.Compare(x.GetName(), y.GetName()) })

	return urdrv1.Application_builder{
		StreamTypes: streams, Unions: unions, Projections: projections, Reactors: reactors, Version: urdrVersion(),
	}.Build()
}

// fileSet returns the file and every file it imports, each after the files
// it imports.
func fileSet(file protoreflect.FileDescriptor) *descriptorpb.FileDescriptorSet {
	set := &descriptorpb.FileDescriptorSet{}
	seen := map[string]bool{}
	var add func(protoreflect.FileDescriptor)
	add = func(f protoreflect.FileDescriptor) {
		if seen[f.Path()] || f.IsPlaceholder() {
			return
		}
		seen[f.Path()] = true
		imports := f.Imports()
		for i := range imports.Len() {
			add(imports.Get(i).FileDescriptor)
		}
		set.File = append(set.File, protodesc.ToFileDescriptorProto(f))
	}
	add(file)
	return set
}

// registryEntries are what the App registered, as Run records them.
func (a *App) registryEntries() []store.RegistryEntry {
	app := a.application()
	var entries []store.RegistryEntry
	add := func(kind store.Kind, name string, m proto.Message) {
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
		if err != nil {
			panic("urdr: marshaling what the App registered: " + err.Error())
		}
		sum := sha256.Sum256(data)
		entries = append(entries, store.RegistryEntry{Kind: kind, Name: name, Digest: hex.EncodeToString(sum[:]), Data: data, Version: urdrVersion()})
	}
	for _, s := range app.GetStreamTypes() {
		add(store.KindStreamType, s.GetName(), s)
	}
	for _, u := range app.GetUnions() {
		add(store.KindUnion, u.GetName(), u)
	}
	for _, p := range app.GetProjections() {
		add(store.KindProjection, p.GetName(), p)
	}
	for _, r := range app.GetReactors() {
		add(store.KindReactor, r.GetName(), r)
	}
	return entries
}

// record records what the App registered in the database, and again
// every adminsvc.RecordEvery until ctx ends, so that what no process runs
// any more falls behind and is forgotten. It retries while the database
// fails (it may not be migrated yet).
func (a *App) record(ctx context.Context) {
	entries := a.registryEntries()
	for {
		for backoff := time.Second; ; backoff = min(backoff*2, time.Minute) {
			err := a.engine.Store.Register(ctx, entries)
			if err == nil || ctx.Err() != nil {
				break
			}
			slog.WarnContext(ctx, "urdr: recording what the application registered failed; retrying", "in", backoff, "err", err)
			if !engine.Sleep(ctx, backoff) {
				return
			}
		}
		if !engine.Sleep(ctx, adminsvc.RecordEvery) {
			return
		}
	}
}

// urdrVersion is the version of urdr the application is built with, as
// its build information says.
var urdrVersion = sync.OnceValue(func() string {
	const module = "github.com/mashiro/urdr"
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	if info.Main.Path == module {
		return info.Main.Version
	}
	for _, d := range info.Deps {
		if d.Path == module {
			if d.Replace != nil {
				return d.Replace.Version
			}
			return d.Version
		}
	}
	return ""
})
