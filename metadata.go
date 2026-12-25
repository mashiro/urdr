package urdr

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/mashiro/urdr/store"
)

// Metadata is where an event came from: the command that appended it, what
// caused that command, and who acted.
type Metadata struct {
	// Command is the full name of the command's message, e.g.
	// "cart.v1.AddItemRequest".
	Command string
	// RunID is shared by the events that one run of the command appended.
	RunID string
	// CausedBy is the opaque position of the event whose handler
	// sent or scheduled the command, or empty when a request ran it.
	CausedBy string
	// CorrelationID is shared by everything that follows from one request:
	// WithCorrelationID's, or the first command's RunID.
	CorrelationID string
	// Actor is WithActor's, or empty.
	Actor string
}

func metadataOf(m store.Metadata) Metadata {
	return Metadata{
		Command:       m.Command,
		RunID:         m.RunID,
		CausedBy:      m.CausedBy,
		CorrelationID: m.CorrelationID,
		Actor:         m.Actor,
	}
}

type originKey struct{}

// WithActor returns ctx naming who acts (e.g. "user:42").
func WithActor(ctx context.Context, actor string) context.Context {
	o := originFrom(ctx)
	o.Actor = actor
	return context.WithValue(ctx, originKey{}, o)
}

// WithCorrelationID returns ctx carrying a correlation id.
func WithCorrelationID(ctx context.Context, id string) context.Context {
	o := originFrom(ctx)
	o.CorrelationID = id
	return context.WithValue(ctx, originKey{}, o)
}

// ActorFrom returns who acts in ctx, as WithActor or the handler of an event set it.
func ActorFrom(ctx context.Context) string {
	return originFrom(ctx).Actor
}

func originFrom(ctx context.Context) store.Origin {
	o, _ := ctx.Value(originKey{}).(store.Origin)
	return o
}

func withOrigin(ctx context.Context, o store.Origin) context.Context {
	return context.WithValue(ctx, originKey{}, o)
}

func following(r store.Record) store.Origin {
	return store.Origin{
		CausedBy:      r.Position,
		CorrelationID: r.Metadata.CorrelationID,
		Actor:         r.Metadata.Actor,
	}
}

var chachaPool = sync.Pool{
	New: func() any {
		var seed [32]byte
		_, _ = cryptorand.Read(seed[:])
		return rand.NewChaCha8(seed)
	},
}

// newRunID generates a UUIDv7 string using a pooled ChaCha8 PRNG seeded from
// crypto/rand, avoiding per-call syscall overhead on the command hot path.
func newRunID() string {
	rng := chachaPool.Get().(*rand.ChaCha8)
	var b [16]byte
	_, _ = rng.Read(b[6:])
	chachaPool.Put(rng)

	ms := uint64(time.Now().UnixMilli())
	b[0] = byte(ms >> 40)
	b[1] = byte(ms >> 32)
	b[2] = byte(ms >> 24)
	b[3] = byte(ms >> 16)
	b[4] = byte(ms >> 8)
	b[5] = byte(ms)
	b[6] = (b[6] & 0x0f) | 0x70
	b[8] = (b[8] & 0x3f) | 0x80

	var out [36]byte
	hex.Encode(out[0:8], b[0:4])
	out[8] = '-'
	hex.Encode(out[9:13], b[4:6])
	out[13] = '-'
	hex.Encode(out[14:18], b[6:8])
	out[18] = '-'
	hex.Encode(out[19:23], b[8:10])
	out[23] = '-'
	hex.Encode(out[24:36], b[10:16])
	return string(out[:])
}
