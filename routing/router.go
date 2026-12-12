// Package routing assigns partition keys to independently writable cells.
// The directory controls placement and handoffs when cells are added.
package routing

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
)

// Directory atomically returns a key's existing owner or persists candidate as
// its first owner. ResolveRoute must never overwrite an existing assignment.
// PostgreSQL's Store implements this contract. Keep one authoritative directory
// per domain; restoring or replacing it independently can misroute data.
type Directory interface {
	ResolveRoute(ctx context.Context, domain, key, candidate string) (string, error)
}

// MutableDirectory validates cached routes against the current owner's
// write fence. A stale route must be resolved again before dispatch.
type MutableDirectory interface {
	Directory
	CurrentRoute(ctx context.Context, domain, key, cell string) (bool, error)
}

// Router resolves partition keys to typed clients (or typed local handlers).
// Cell names identify persistent logical destinations, not process addresses.
type Router[T any] struct {
	lookup    func(context.Context, string) (string, T, error)
	directory Directory
	domain    string
	clients   map[string]T
	names     []string
	mu        sync.Mutex
	cached    map[string]string
	ring      []string
	next      int
}

const cacheSize = 4096

// ErrCrossCell means an atomic operation addresses different database owners.
// The application must use a business process instead of retrying it unchanged.
var ErrCrossCell = errors.New("routing: atomic operation spans independent cells; use an event-driven process")

// New constructs a router from a durable directory and configured cell clients.
// A cell may have multiple stateless servers behind its endpoint. Removing a
// cell from configuration makes its partitions unavailable, never reassigned.
func New[T any](directory Directory, domain string, clients map[string]T) *Router[T] {
	if directory == nil || domain == "" || len(clients) == 0 {
		panic("routing: directory, domain and cells are required")
	}
	for name := range clients {
		if name == "" {
			panic("routing: cell names must not be empty")
		}
	}
	return &Router[T]{directory: directory, domain: domain, clients: maps.Clone(clients), names: slices.Sorted(maps.Keys(clients)), cached: map[string]string{}}
}

// Resolve returns the cell client for key, durably assigning a new key if needed.
func (r *Router[T]) Resolve(ctx context.Context, key string) (T, error) {
	_, client, err := r.resolveClient(ctx, key)
	return client, err
}

func (r *Router[T]) resolveClient(ctx context.Context, key string) (string, T, error) {
	if r.lookup != nil {
		return r.lookup(ctx, key)
	}
	name, err := r.owner(ctx, key)
	return name, r.clients[name], err
}

// Discovery returns the current owner and its advertised service URL.
type Discovery interface {
	ResolveEndpoint(ctx context.Context, key string) (name, endpoint string, err error)
}

// Discover creates clients on demand and replaces a client's cached address
// when its owner advertises a new one. Share transports across clients.
func Discover[T any](directory Discovery, client func(endpoint string) T) *Router[T] {
	if directory == nil || client == nil {
		panic("routing: discovery and client factory required")
	}
	type entry struct {
		endpoint string
		client   T
	}
	clients := map[string]entry{}
	var mu sync.Mutex
	return &Router[T]{lookup: func(ctx context.Context, key string) (string, T, error) {
		name, endpoint, err := directory.ResolveEndpoint(ctx, key)
		if err != nil {
			var zero T
			return "", zero, err
		}
		mu.Lock()
		defer mu.Unlock()
		e, ok := clients[name]
		if !ok || e.endpoint != endpoint {
			e = entry{endpoint, client(endpoint)}
			clients[name] = e
		}
		return name, e.client, nil
	}}
}

func (r *Router[T]) owner(ctx context.Context, key string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if key == "" {
		return "", errors.New("routing: partition key is empty")
	}
	r.mu.Lock()
	owner, ok := r.cached[key]
	r.mu.Unlock()
	if ok {
		if d, movable := r.directory.(MutableDirectory); movable {
			current, err := d.CurrentRoute(ctx, r.domain, key, owner)
			// A cached owner may have gone offline after handing off the key.
			if err == nil && current {
				return owner, nil
			}
		} else {
			return owner, nil
		}
	}
	hash := sha256.Sum256([]byte(key))
	candidate := r.names[binary.BigEndian.Uint64(hash[:8])%uint64(len(r.names))]
	owner, err := r.directory.ResolveRoute(ctx, r.domain, key, candidate)
	if err != nil {
		return "", fmt.Errorf("routing %s: %w", r.domain, err)
	}
	if _, ok := r.clients[owner]; !ok {
		return "", fmt.Errorf("routing %s: owner %q is not configured", r.domain, owner)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.cached[key]; !ok {
		if len(r.ring) < cacheSize {
			r.ring = append(r.ring, key)
		} else {
			delete(r.cached, r.ring[r.next])
			r.ring[r.next] = key
			r.next = (r.next + 1) % cacheSize
		}
	}
	r.cached[key] = owner
	return owner, nil
}

// Bind routes a typed method using its request's partition key. The method may
// be a generated Connect client method expression; business handlers stay unchanged.
func Bind[T, C, R any](router *Router[T], key func(C) string, call func(T, context.Context, C) (R, error)) func(context.Context, C) (R, error) {
	return func(ctx context.Context, req C) (R, error) {
		client, err := router.Resolve(ctx, key(req))
		if err != nil {
			var zero R
			return zero, err
		}
		return call(client, ctx, req)
	}
}

// BindAtomic routes an atomic two-partition operation only when both keys have
// the same owner. It fails before calling either cell when they differ.
func BindAtomic[T, C, R any](router *Router[T], first, second func(C) string, call func(T, context.Context, C) (R, error)) func(context.Context, C) (R, error) {
	return func(ctx context.Context, req C) (R, error) {
		var zero R
		a, client, err := router.resolveClient(ctx, first(req))
		if err != nil {
			return zero, err
		}
		b, _, err := router.resolveClient(ctx, second(req))
		if err != nil {
			return zero, err
		}
		if a != b {
			return zero, ErrCrossCell
		}
		return call(client, ctx, req)
	}
}
