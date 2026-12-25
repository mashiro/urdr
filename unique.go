package urdr

import (
	"context"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

// Unique enforces cross-stream uniqueness for a namespace (e.g. "user_email",
// "org_slug") atomically inside command transactions, without requiring a
// separate table of claims. Duplicate claims return
// connect.CodeAlreadyExists.
type Unique struct {
	app       *App
	namespace string
}

// StreamRef identifies a stream by its type and ID.
type StreamRef struct {
	Type string
	ID   string
}

// String formats the reference as "<type>-<id>" for display.
func (r StreamRef) String() string { return r.Type + "-" + r.ID }

// UniqueTx collects unique claims and releases for one stream's events inside
// a command transaction.
type UniqueTx struct {
	claim      []string
	release    []string
	releaseAll bool
}

// Claim reserves value for the event's stream. If another stream already owns
// value in this namespace, the command fails with AlreadyExists. An empty value
// claims nothing.
func (u *UniqueTx) Claim(value string) {
	if value != "" {
		u.claim = append(u.claim, value)
	}
}

// Release releases value owned by the event's stream.
func (u *UniqueTx) Release(value string) {
	if value != "" {
		u.release = append(u.release, value)
	}
}

// ReleaseAll releases every value in this namespace owned by the event's stream.
func (u *UniqueTx) ReleaseAll() {
	u.releaseAll = true
}

// NewUnique registers a cross-stream uniqueness namespace on app. Claims are
// stored under the namespace, so never change it: a new one starts empty.
func NewUnique(app *App, namespace string) *Unique {
	app.register("registering unique namespace " + namespace)
	if namespace == "" {
		panic("urdr: NewUnique requires a non-empty namespace")
	}
	if !cellatomic.ValidNamespace(namespace) {
		panic(fmt.Sprintf("urdr: invalid unique namespace %q", namespace))
	}
	if app.uniques[namespace] {
		panic(fmt.Sprintf("urdr: unique namespace %q is already registered", namespace))
	}
	if app.lists[namespace] {
		panic(fmt.Sprintf("urdr: %q is the name of a list: a unique namespace needs a name of its own", namespace))
	}
	app.uniques[namespace] = true
	return &Unique{app: app, namespace: namespace}
}

// ClaimOption configures ClaimUnique.
type ClaimOption func(*claimOptions)

type claimOptions struct{ version string }

// WithClaimVersion names what the function of ClaimUnique claims and releases.
// Change it whenever the function does something else for an event. The Cell
// keeps to one version, because every stream has to claim by the same rules.
func WithClaimVersion(version string) ClaimOption {
	if !cellatomic.ValidName(version) || len(version) > maxVersionName {
		panic(fmt.Sprintf("urdr: WithClaimVersion requires a version (1-%d UTF-8 bytes)", maxVersionName))
	}
	return func(o *claimOptions) { o.version = version }
}

// ClaimUnique has fn say, for each event a command appends to stream, which
// values to claim or release in the same transaction. The event is not stored
// yet: only Type, ID, Version and Event of its Envelope are set. A stream type
// has one function for each namespace.
//
// When stream has events, a new namespace, another version (WithClaimVersion)
// or another version of Upcast takes effect by ops.BeginEmissionChange, which runs
// fn on the stored events and rebuilds the claims.
func ClaimUnique[S State[S, E], E proto.Message](
	u *Unique,
	stream *Stream[S, E],
	fn func(e Envelope[E], tx *UniqueTx),
	opts ...ClaimOption,
) {
	if stream.app != u.app {
		panic("urdr: the unique namespace and stream must belong to the same App")
	}
	u.app.register("binding unique namespace " + u.namespace + " on stream " + stream.typ)
	var o claimOptions
	for _, opt := range opts {
		opt(&o)
	}
	if slices.ContainsFunc(stream.rules.claims, func(r *v.ClaimRule) bool { return r.GetNamespace() == u.namespace }) {
		panic(fmt.Sprintf("urdr: the stream type %q already claims in the unique namespace %q: use one function for all of its events", stream.typ, u.namespace))
	}
	stream.rules.claims = append(stream.rules.claims, v.ClaimRule_builder{Namespace: u.namespace, Version: o.version}.Build())
	stream.uniques = append(stream.uniques, func(ref store.StreamRef, version uint64, ev store.NewEvent) (store.UniqueOp, bool, error) {
		msg, err := stream.decode(store.Record{Stream: ref, Version: version, Case: ev.Case, Data: ev.Data, Decoded: ev.Decoded})
		if err != nil {
			return store.UniqueOp{}, false, err
		}
		var utx UniqueTx
		fn(Envelope[E]{Type: ref.Type, ID: ref.ID, Version: version, Event: msg}, &utx)
		if !utx.releaseAll && len(utx.claim) == 0 && len(utx.release) == 0 {
			return store.UniqueOp{}, false, nil
		}
		return store.UniqueOp{
			Namespace:  u.namespace,
			Stream:     ref,
			Claim:      utx.claim,
			Release:    utx.release,
			ReleaseAll: utx.releaseAll,
		}, true, nil
	})
}

// Lookup resolves a claimed value to the owning stream's ID in O(1).
func (u *Unique) Lookup(ctx context.Context, value string) (string, bool, error) {
	ref, ok, err := u.LookupStream(ctx, value)
	if err != nil || !ok {
		return "", false, err
	}
	return ref.ID, true, nil
}

// LookupStream returns the stream that owns value. If no stream has claimed
// value, it returns a zero StreamRef, false and nil.
func (u *Unique) LookupStream(ctx context.Context, value string) (StreamRef, bool, error) {
	res, err := u.app.cell.LookupUnique(ctx, v.LookupUniqueRequest_builder{Namespace: u.namespace, Value: value}.Build())
	if err != nil || res.GetStreamType() == "" {
		return StreamRef{}, false, undecided(err)
	}
	return StreamRef{Type: res.GetStreamType(), ID: res.GetStreamId()}, true, nil
}
