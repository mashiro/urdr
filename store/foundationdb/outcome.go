package foundationdb

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/store"
)

// savedOutcome is the stored result of a command. The stamp of its last event
// comes first in the value, as zeros when it wrote none, and a tuple of the
// other fields follows.
type savedOutcome struct {
	stamp []byte
	// command is empty for a pair, whose digest covers the name.
	command string
	digest  []byte
	epoch   string
	// counts is how many events the command appended to each stream, in the
	// order of the command. Their ordinals are consecutive.
	counts [2]uint16
	// second is the other stream of a pair. The key has the first one.
	second store.StreamRef
	// response has no token.
	response []byte
	// expires is in Unix seconds, or zero.
	expires int64
	// tokenExpires is the end of the token's query period, in microseconds.
	tokenExpires time.Time
}

// encodeOutcome returns the tuple to store after the stamp. A pair names its
// second stream.
func (g *gateway) encodeOutcome(command string, digest []byte, counts [2]uint16, response proto.Message, expires int64, tokenExpires time.Time, second ...store.StreamRef) ([]byte, error) {
	data, err := proto.Marshal(response)
	if err != nil {
		return nil, err
	}
	fields := tuple.Tuple{command, digest, g.log.Epoch(), int64(counts[0]), int64(counts[1]), data, expires, tokenExpires.UnixMicro()}
	for _, ref := range second {
		fields = append(fields, ref.Type, ref.ID)
	}
	raw := fields.Pack()
	if len(raw)+12 > maxValue {
		return nil, invalid()
	}
	return raw, nil
}

func parseOutcome(raw []byte) (*savedOutcome, error) {
	if len(raw) < 12 {
		return nil, gap()
	}
	f, err := tuple.Unpack(raw[12:])
	if err != nil || len(f) != 8 && len(f) != 10 {
		return nil, gap()
	}
	o := &savedOutcome{stamp: raw[:12]}
	var ok [8]bool
	var first, second int64
	o.command, ok[0] = f[0].(string)
	o.digest, ok[1] = f[1].([]byte)
	o.epoch, ok[2] = f[2].(string)
	first, ok[3] = f[3].(int64)
	second, ok[4] = f[4].(int64)
	o.response, ok[5] = f[5].([]byte)
	o.expires, ok[6] = f[6].(int64)
	micros, last := f[7].(int64)
	ok[7], o.tokenExpires = last && micros > 0, time.UnixMicro(micros).UTC()
	if ok != [8]bool{true, true, true, true, true, true, true, true} || o.epoch == "" || first < 0 || second < 0 || first+second > 256 {
		return nil, gap()
	}
	if len(f) == 10 {
		o.second.Type, _ = f[8].(string)
		o.second.ID, _ = f[9].(string)
	}
	if pair := o.command == ""; pair != validStream(o.second) || pair != (len(f) == 10) || !pair && second > 0 {
		return nil, gap()
	}
	o.counts = [2]uint16{uint16(first), uint16(second)}
	if wrote := !bytes.Equal(o.stamp, make([]byte, 12)); wrote != (first+second > 0) {
		return nil, gap()
	}
	return o, nil
}

// outcomePart is what an outcome says about one stream.
type outcomePart struct {
	ref     store.StreamRef
	version uint64
	// wrote tells whether the command appended events, the last one at stamp.
	wrote bool
	stamp tuple.Versionstamp
}

// parts returns the part of ref, which has the outcome in its key, and of the
// second stream of a pair.
func (o *savedOutcome) parts(ref store.StreamRef) ([]outcomePart, error) {
	versions := make([]uint64, 1, 2)
	refs := []store.StreamRef{ref}
	if o.command == "" {
		out := new(v.CommitAtomicResponse)
		if proto.Unmarshal(o.response, out) != nil || len(out.GetVersions()) != 2 {
			return nil, gap()
		}
		versions, refs = out.GetVersions(), append(refs, o.second)
	} else {
		out := new(v.CommitDecisionResponse)
		if proto.Unmarshal(o.response, out) != nil {
			return nil, gap()
		}
		versions[0] = out.GetVersion()
	}
	parts := make([]outcomePart, len(refs))
	after := o.counts[1] // The events of the second stream come last.
	for i, ref := range refs {
		parts[i] = outcomePart{ref: ref, version: versions[i], wrote: o.counts[i] > 0, stamp: decodeStamp(o.stamp)}
		if i == 0 && parts[i].wrote {
			parts[i].stamp.UserVersion -= after
		}
	}
	return parts, nil
}

func (o *savedOutcome) expired(now time.Time) bool { return o.expires > 0 && now.Unix() >= o.expires }

// decodeOutcome returns nil for a missing or expired outcome.
func (g *gateway) decodeOutcome(raw []byte) (*savedOutcome, error) {
	if raw == nil {
		return nil, nil
	}
	o, err := parseOutcome(raw)
	if err != nil || o.expired(g.clockNow()) {
		return nil, err
	}
	return o, nil
}

// token returns the token that the command was first answered with.
func (o *savedOutcome) token(g *gateway, refs []store.StreamRef, versions []uint64) (string, error) {
	if !g.log.History().Has(o.epoch) {
		return "", cellatomic.Restored()
	}
	written := make([]commandtoken.Range, len(refs))
	// The stamp names the last event of all, and so of the last stream
	// that has any.
	next := int(binary.BigEndian.Uint16(o.stamp[10:])) + 1 - int(o.counts[0]) - int(o.counts[1])
	if o.counts != [2]uint16{} && next < 0 {
		return "", gap()
	}
	for i, ref := range refs {
		if uint64(o.counts[i]) > versions[i] {
			return "", gap()
		}
		next += int(o.counts[i])
		written[i] = g.written(ref, versions[i], o.counts[i], o.stamp[:10], uint16(next-1))
		if o.counts[i] == 0 {
			continue
		}
		if at, err := store.ParsePosition(written[i].Position); err != nil || at.Epoch != o.epoch {
			return "", gap()
		}
	}
	return g.tokens.Issue(o.epoch, o.tokenExpires, written...), nil
}

// written returns the count events of one transaction that end at a version
// and an ordinal.
func (g *gateway) written(ref store.StreamRef, version uint64, count uint16, stamp []byte, ordinal uint16) commandtoken.Range {
	last := binary.BigEndian.AppendUint16(stamp[:10:10], ordinal)
	return commandtoken.Appended(ref, version, uint64(count), g.position(g.shard(ref), last))
}

func (g *gateway) outcome(ref store.StreamRef, raw []byte, command string, payload []byte) (*v.CommitDecisionResponse, error) {
	o, err := g.decodeOutcome(raw)
	if err != nil || o == nil {
		return nil, err
	}
	hash := sha256.Sum256(payload)
	if o.command != command || !bytes.Equal(o.digest, hash[:]) {
		return nil, cellatomic.ReusedID()
	}
	out := new(v.CommitDecisionResponse)
	if proto.Unmarshal(o.response, out) != nil || out.GetToken() != "" || o.counts[1] != 0 {
		return nil, gap()
	}
	token, err := o.token(g, []store.StreamRef{ref}, []uint64{out.GetVersion()})
	if err != nil {
		return nil, err
	}
	out.SetToken(token)
	out.SetReplayed(true)
	return out, nil
}

// replay answers a command again from its saved outcome, or with nothing when
// there is none. The outcome does not outlive the stream.
func (g *gateway) replay(ref store.StreamRef, head, raw []byte, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	out, err := g.outcome(ref, raw, r.GetCommand(), r.GetPayload())
	if err == nil && out != nil && string(head) == deletedHead {
		return nil, cellatomic.Deleted()
	}
	return out, err
}

// outcomeExpired reports whether a raw stored outcome value has a finite expiry
// at or before now.
func outcomeExpired(raw []byte, now time.Time) bool {
	o, err := parseOutcome(raw)
	return err == nil && o.expired(now)
}
