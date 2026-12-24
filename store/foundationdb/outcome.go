package foundationdb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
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
	stamp   []byte
	command string
	digest  []byte
	epoch   string
	// counts is how many events the command appended to each stream, in the
	// order of the command. Their ordinals are consecutive.
	counts [2]uint16
	// response has no token.
	response []byte
	// expires is in Unix seconds, or zero.
	expires int64
}

// encodeOutcome returns the tuple to store after the stamp.
func (g *gateway) encodeOutcome(command string, digest []byte, counts [2]uint16, response proto.Message, expires int64) ([]byte, error) {
	data, err := proto.Marshal(response)
	if err != nil {
		return nil, err
	}
	raw := tuple.Tuple{command, digest, g.tokens.Epoch(), int64(counts[0]), int64(counts[1]), data, expires}.Pack()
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
	if err != nil || len(f) != 7 {
		return nil, gap()
	}
	o := &savedOutcome{stamp: raw[:12]}
	var ok [7]bool
	var first, second int64
	o.command, ok[0] = f[0].(string)
	o.digest, ok[1] = f[1].([]byte)
	o.epoch, ok[2] = f[2].(string)
	first, ok[3] = f[3].(int64)
	second, ok[4] = f[4].(int64)
	o.response, ok[5] = f[5].([]byte)
	o.expires, ok[6] = f[6].(int64)
	if ok != [7]bool{true, true, true, true, true, true, true} || o.epoch == "" || first < 0 || second < 0 || first+second > 256 {
		return nil, gap()
	}
	o.counts = [2]uint16{uint16(first), uint16(second)}
	if wrote := !bytes.Equal(o.stamp, make([]byte, 12)); wrote != (first+second > 0) {
		return nil, gap()
	}
	return o, nil
}

func (o *savedOutcome) expired(now time.Time) bool { return o.expires > 0 && now.Unix() >= o.expires }

// decodeOutcome returns the outcome that raw holds under a command ID, or nil
// for none. It must be of the command, or the ID was reused. An expired one
// counts only for the prepared request that it is of, which gets it for as
// long as it is there.
func (g *gateway) decodeOutcome(raw []byte, command string, digest []byte, prepared bool) (*savedOutcome, error) {
	if raw == nil {
		return nil, nil
	}
	o, err := parseOutcome(raw)
	if err != nil {
		return nil, err
	}
	same := o.command == command && bytes.Equal(o.digest, digest)
	if (!same || !prepared) && o.expired(g.clockNow()) {
		return nil, nil
	}
	if !same {
		return nil, cellatomic.ReusedID()
	}
	return o, nil
}

// settled returns the outcome of a prepared request whose time is over, or nil
// when no attempt commits one from now on.
//
// Its transaction counts as a write of the stream's head, which every attempt
// reads. An attempt that read it earlier conflicts, and one that reads it later
// reads the clock after that, when the time is over by every clock within
// cellatomic.ClockSkew.
func (g *gateway) settled(ctx context.Context, refs []store.StreamRef, r *v.LookupDecisionRequest) (*v.CommitAtomicResponse, error) {
	type result struct{ out *v.CommitAtomicResponse }
	res, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*result, error) {
		raw := tx.Get(g.streamKey("outcome", refs[0], r.GetCommandId())).MustGet()
		out, err := g.atomicOutcome(refs, raw, r.GetCommand(), r.GetPayload(), true)
		if err != nil || out != nil {
			return &result{out}, err
		}
		return &result{}, tx.AddWriteConflictKey(g.streamKey("head", refs[0]))
	})
	if err != nil {
		return nil, err
	}
	return res.out, nil
}

// refused ends a commit that failed with err. One that came too late gets the
// outcome of an earlier attempt, or the error once there can be none.
func (g *gateway) refused(ctx context.Context, refs []store.StreamRef, f *v.CommitDecisionRequest, err error) (*v.CommitAtomicResponse, error) {
	if cellatomic.ReasonOf(err) != cellatomic.ResendExpiredReason {
		return nil, err
	}
	out, unsettled := g.settled(ctx, refs, v.LookupDecisionRequest_builder{Command: f.GetCommand(), CommandId: f.GetCommandId(), Payload: f.GetPayload()}.Build())
	if out != nil || unsettled != nil {
		return out, unsettled
	}
	return nil, err
}

// token returns the token that the command was first answered with, or "" when
// the outcome does not describe one.
func (o *savedOutcome) token(g *gateway, refs []store.StreamRef, versions []uint64) string {
	written := make([]commandtoken.Range, len(refs))
	// The stamp names the last event of all, and so of the last stream
	// that has any.
	next := int(binary.BigEndian.Uint16(o.stamp[10:])) + 1 - int(o.counts[0]) - int(o.counts[1])
	if o.counts != [2]uint16{} && next < 0 {
		return ""
	}
	for i, ref := range refs {
		if uint64(o.counts[i]) > versions[i] {
			return ""
		}
		next += int(o.counts[i])
		written[i] = g.written(ref, versions[i], o.counts[i], o.stamp[:10], uint16(next-1))
	}
	return g.tokens.Issue(o.epoch, written...)
}

// written returns the count events of one transaction that end at a version
// and an ordinal.
func (g *gateway) written(ref store.StreamRef, version uint64, count uint16, stamp []byte, ordinal uint16) commandtoken.Range {
	last := binary.BigEndian.AppendUint16(stamp[:10:10], ordinal)
	return commandtoken.Appended(ref, version, uint64(count), g.position(g.shard(ref), last))
}

func (g *gateway) outcome(ref store.StreamRef, raw []byte, command string, payload []byte, prepared bool) (*v.CommitDecisionResponse, error) {
	hash := sha256.Sum256(payload)
	o, err := g.decodeOutcome(raw, command, hash[:], prepared)
	if err != nil || o == nil {
		return nil, err
	}
	out := new(v.CommitDecisionResponse)
	if proto.Unmarshal(o.response, out) != nil || out.GetToken() != "" || o.counts[1] != 0 {
		return nil, gap()
	}
	if out.SetToken(o.token(g, []store.StreamRef{ref}, []uint64{out.GetVersion()})); out.GetToken() == "" {
		return nil, gap()
	}
	out.SetReplayed(true)
	out.SetEpoch(o.epoch)
	return out, nil
}

// outcomeExpired reports whether a raw stored outcome value has a finite expiry
// at or before now.
func outcomeExpired(raw []byte, now time.Time) bool {
	o, err := parseOutcome(raw)
	return err == nil && o.expired(now)
}
