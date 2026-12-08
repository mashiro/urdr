package urdr

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/mashiro/urdr/store"
)

// Metadata is where an event came from: the command that appended it, what
// caused that command, and who acted.
type Metadata struct {
	// Command is the full name of the command message that appended the
	// event, e.g. "cart.v1.AddItemRequest".
	Command string
	// RunID identifies the run of the command that appended the event:
	// events appended together share it. It is urdr's, not the command id
	// an application gives (WithCommandID).
	RunID string
	// CausedBy is the position of the event whose reaction sent or
	// scheduled the command, or 0 when a request ran it.
	CausedBy uint64
	// CorrelationID is shared by everything that follows from one request:
	// its command's events, the reactions to them, the commands those send
	// and their events. It is the one WithCorrelationID gave the request,
	// or else the run id of the request's command.
	CorrelationID string
	// Actor is who acted, as WithActor named them: for a command a reaction
	// sends, whoever acted on the event it reacts to.
	Actor string
}

func metadataOf(m store.Metadata) Metadata {
	return Metadata{Command: m.Command, RunID: m.RunID, CausedBy: m.CausedBy, CorrelationID: m.CorrelationID, Actor: m.Actor}
}

type originKey struct{}

// WithActor returns ctx naming who acts, as the application names them
// (e.g. "user:42"): the events of commands run with ctx record it. An
// interceptor that authenticates the caller usually sets it.
func WithActor(ctx context.Context, actor string) context.Context {
	o := originFrom(ctx)
	o.Actor = actor
	return context.WithValue(ctx, originKey{}, o)
}

// WithCorrelationID returns ctx carrying a correlation id, e.g. one a
// client sent in a header: the events of commands run with ctx, and
// everything that follows from them, record it. Without one, a command's
// run id is its correlation id.
func WithCorrelationID(ctx context.Context, id string) context.Context {
	o := originFrom(ctx)
	o.CorrelationID = id
	return context.WithValue(ctx, originKey{}, o)
}

// ActorFrom returns who acts in ctx, as WithActor or a reaction set it.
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

// following returns the origin of commands that a reaction to the record
// sends.
func following(r store.Record) store.Origin {
	return store.Origin{CausedBy: r.Position, CorrelationID: r.Metadata.CorrelationID, Actor: r.Metadata.Actor}
}

var uuidRNGPool = sync.Pool{
	New: func() any {
		var seed [32]byte
		if _, err := crand.Read(seed[:]); err != nil {
			panic("urdr: crypto/rand failed: " + err.Error())
		}
		return rand.NewChaCha8(seed)
	},
}

// newRunID returns an RFC 9562 UUIDv7 (48-bit Unix millisecond timestamp
// followed by 74 ChaCha8 CSPRNG bits), avoiding per-call syscalls and
// global mutex contention.
func newRunID() string {
	rng := uuidRNGPool.Get().(*rand.ChaCha8)
	var b [16]byte
	ms := uint64(time.Now().UnixMilli())
	b[0] = byte(ms >> 40)
	b[1] = byte(ms >> 32)
	b[2] = byte(ms >> 24)
	b[3] = byte(ms >> 16)
	b[4] = byte(ms >> 8)
	b[5] = byte(ms)
	r1, r2 := rng.Uint64(), rng.Uint64()
	uuidRNGPool.Put(rng)
	binary.BigEndian.PutUint64(b[8:16], r2)
	b[6] = byte(r1>>8)&0x0f | 0x70 // version 7
	b[7] = byte(r1)
	b[8] = b[8]&0x3f | 0x80 // RFC 9562 variant

	var dst [36]byte
	hex.Encode(dst[0:8], b[0:4])
	dst[8] = '-'
	hex.Encode(dst[9:13], b[4:6])
	dst[13] = '-'
	hex.Encode(dst[14:18], b[6:8])
	dst[18] = '-'
	hex.Encode(dst[19:23], b[8:10])
	dst[23] = '-'
	hex.Encode(dst[24:36], b[10:16])
	return string(dst[:])
}
