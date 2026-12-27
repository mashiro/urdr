package urdr

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"maps"
	"slices"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/internal/cellstate"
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

	var reactors []*urdrv1.Reactor
	for _, r := range a.reactors {
		reactors = append(reactors, urdrv1.Reactor_builder{
			Name: r.name, Workers: uint32(r.workers), StreamTypes: slices.Sorted(maps.Keys(r.handlers)), RenamedHandlers: a.renamed(r),
		}.Build())
	}
	slices.SortFunc(reactors, func(x, y *urdrv1.Reactor) int { return cmp.Compare(x.GetName(), y.GetName()) })

	var commands []*urdrv1.CommandType
	for _, name := range slices.Sorted(maps.Keys(a.commands)) {
		c := a.commands[name]
		commands = append(commands, urdrv1.CommandType_builder{
			Name: name, StreamTypes: c.streamTypes, Files: typeSet(c.msg.Descriptor()),
		}.Build())
	}

	return urdrv1.Application_builder{
		StreamTypes: streams, Unions: unions, Reactors: reactors, Commands: commands,
		Version: adminsvc.Version(),
	}.Build()
}

// typeSet returns the files that declare the message and the types its
// fields use, and the files that those need in turn, each after the files
// it imports and importing only those:
// not, as fileSet's do, files imported for their options alone, such as
// protovalidate's, which outweigh a command's own. It is fileSet when the
// files left do not describe the message (a type used through a public
// import).
func typeSet(msg protoreflect.MessageDescriptor) *descriptorpb.FileDescriptorSet {
	used := map[string]bool{}
	// A file is described whole, so that it needs the types of all its messages.
	var use func(protoreflect.FileDescriptor)
	var visit func(protoreflect.MessageDescriptors)
	visit = func(ms protoreflect.MessageDescriptors) {
		for i := range ms.Len() {
			fields := ms.Get(i).Fields()
			for j := range fields.Len() {
				if f := fields.Get(j); f.Message() != nil {
					use(f.Message().ParentFile())
				} else if f.Enum() != nil {
					use(f.Enum().ParentFile())
				}
			}
			visit(ms.Get(i).Messages())
		}
	}
	use = func(f protoreflect.FileDescriptor) {
		if !used[f.Path()] {
			used[f.Path()] = true
			visit(f.Messages())
		}
	}
	use(msg.ParentFile())
	all := fileSet(msg.ParentFile())
	set := &descriptorpb.FileDescriptorSet{}
	for _, f := range all.GetFile() {
		if !used[f.GetName()] {
			continue
		}
		var deps []string
		for _, d := range f.GetDependency() {
			if used[d] {
				deps = append(deps, d)
			}
		}
		f.Dependency, f.PublicDependency, f.WeakDependency = deps, nil, nil
		set.File = append(set.File, f)
	}
	if files, err := protodesc.NewFiles(set); err == nil {
		if _, err := files.FindDescriptorByName(msg.FullName()); err == nil {
			return set
		}
	}
	return fileSet(msg.ParentFile())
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

// registryEntries are what the App registered, and the handlers of the
// groups c runs, as Run records them.
func (a *App) registryEntries(c *runConfig) []store.RegistryEntry {
	app := a.application()
	var entries []store.RegistryEntry
	addData := func(kind store.Kind, name string, data []byte, err error) {
		if err != nil {
			panic("urdr: marshaling what the App registered: " + err.Error())
		}
		sum := sha256.Sum256(data)
		entries = append(entries, store.RegistryEntry{Kind: kind, Name: name, Digest: hex.EncodeToString(sum[:]), Data: data, Version: adminsvc.Version()})
	}
	add := func(kind store.Kind, name string, m proto.Message) {
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
		addData(kind, name, data, err)
	}
	for _, s := range app.GetStreamTypes() {
		add(store.KindStreamType, s.GetName(), s)
	}
	for _, u := range app.GetUnions() {
		add(store.KindUnion, u.GetName(), u)
	}
	for _, r := range app.GetReactors() {
		add(store.KindReactor, r.GetName(), r)
	}
	for _, c := range app.GetCommands() {
		add(store.KindCommand, c.GetName(), c)
	}
	for _, r := range a.reactors {
		if c.has(r) {
			data, err := json.Marshal(r.recorded())
			addData(store.KindHandlers, r.name, data, err)
		}
	}
	return entries
}

// registryPrefix begins the keys of every release's entry of one name.
func registryPrefix(kind store.Kind, name string) string {
	return "registry/" + string(kind) + "/" + cellstate.Component(name) + "/"
}

// record records what the App registered in the database, and again
// every adminsvc.RecordEvery until ctx ends, so that what no process runs
// any more falls behind and is forgotten. It retries while the database
// fails (it may not be migrated yet). Each time it warns of other releases
// that run the same groups with other handlers.
func (a *App) record(ctx context.Context, c *runConfig) {
	entries := a.registryEntries(c)
	warned := map[string]bool{}
	for {
		for backoff := time.Second; ; backoff = min(backoff*2, time.Minute) {
			rctx, end := a.telemetry.startRoot(ctx, "urdr.register")
			err := recordCell(rctx, a.cell, entries)
			if err == nil {
				err = a.warnMixedReleases(rctx, c, warned)
			}
			end(err)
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

// recordCell preserves a descriptor's first appearance across rolling
// deployments. A concurrent registration retries with the winning timestamps.
func recordCell(ctx context.Context, cell Cell, entries []store.RegistryEntry) error {
	if len(entries) == 0 {
		return nil
	}
	keys := make([]string, len(entries))
	for i, e := range entries {
		keys[i] = registryPrefix(e.Kind, e.Name) + e.Digest
	}
	for {
		res, err := cell.GetState(ctx, urdrv1.GetStateRequest_builder{Keys: keys}.Build())
		if err != nil {
			return err
		}
		if len(res.GetEntries()) != len(keys) {
			return connect.NewError(connect.CodeDataLoss, "incomplete registry")
		}
		now := time.Now().UTC()
		changes := make([]*urdrv1.StateChange, len(keys))
		for i, row := range res.GetEntries() {
			e := entries[i]
			e.FirstSeenAt, e.LastSeenAt = now, now
			if row.GetVersion() != 0 {
				var prev store.RegistryEntry
				if err := cellstate.Decode(row, &prev); err != nil {
					return err
				}
				e.FirstSeenAt = prev.FirstSeenAt
			}
			changes[i] = cellstate.Put(keys[i], e, int64(row.GetVersion()))
		}
		err = cellstate.Apply(ctx, cell, 0, changes...)
		if connect.CodeOf(err) != connect.CodeAborted {
			return err
		}
	}
}
