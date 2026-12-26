package foundationdb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"slices"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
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
	// decided is set for an effect only, whose key names no stream. It has the
	// streams of the command, and command is always set.
	decided []store.StreamRef
	// source is the event of an effect, and processingID the handler of it. Without
	// decided, the effect began as a request to another application
	// (cellatomic.SentEffect), and command is that of the request.
	source       eventPlace
	processingID string
	// response has no token. It is a CommitDecisionResponse, or a
	// CommitAtomicResponse for a pair and for an effect.
	response []byte
	// expires is in Unix seconds, or zero.
	expires int64
	// tokenExpires is the end of the token's query period, in microseconds.
	tokenExpires time.Time
}

func (o *savedOutcome) effect() bool { return o.processingID != "" }

// eventPlace is where an event is in the log.
type eventPlace struct {
	shard int
	stamp tuple.Versionstamp
}

// encodeOutcome returns the tuple to store after the stamp. A pair names its
// second stream.
func (g *gateway) encodeOutcome(command string, digest []byte, counts [2]uint16, response proto.Message, expires int64, tokenExpires time.Time, second ...store.StreamRef) ([]byte, error) {
	var names tuple.Tuple
	for _, ref := range second {
		names = append(names, ref.Type, ref.ID)
	}
	return g.packOutcome(command, digest, counts, response, expires, tokenExpires, names)
}

func (g *gateway) packOutcome(command string, digest []byte, counts [2]uint16, response proto.Message, expires int64, tokenExpires time.Time, more tuple.Tuple) ([]byte, error) {
	data, err := proto.Marshal(response)
	if err != nil {
		return nil, err
	}
	fields := append(tuple.Tuple{command, digest, g.log.Epoch(), int64(counts[0]), int64(counts[1]), data, expires, tokenExpires.UnixMicro()}, more...)
	raw := fields.Pack()
	if len(raw)+12 > maxValue {
		return nil, invalid()
	}
	return raw, nil
}

// encodeEffect is encodeOutcome for an effect. Another command can find it, so
// the value names both the command and its streams. The purge needs the event and
// the handler.
func (g *gateway) encodeEffect(r *v.CommitDecisionRequest, counts [2]uint16, versions []uint64, expires int64, tokenExpires time.Time, refs []store.StreamRef) ([]byte, error) {
	shard, stamp, err := g.place(r.GetEffect().GetPosition())
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(r.GetPayload())
	response := v.CommitAtomicResponse_builder{Versions: versions, Rejection: r.GetRejection()}.Build()
	var streams [2]store.StreamRef
	copy(streams[:], refs)
	return g.packOutcome(r.GetCommand(), hash[:], counts, response, expires, tokenExpires,
		tuple.Tuple{streams[0].Type, streams[0].ID, streams[1].Type, streams[1].ID, shard, stamp.Bytes(), r.GetEffect().GetProcessingId()})
}

// begin records that a send begins (cellstate.Begins). If a command was decided for
// the effect, it returns that one, and the send must not happen. The send has the
// end in Unix seconds, or none for 0.
func (g *gateway) begin(tx fdb.Transaction, r *v.CommitDecisionRequest, expires int64) (*v.CommitAtomicResponse, error) {
	home := cellatomic.Home(r, store.StreamRef{})
	key := g.streamKey("outcome", home, r.GetCommandId())
	if raw := tx.Get(key).MustGet(); raw != nil {
		out, err := g.effect(tx, raw, nil, "", nil)
		if cellatomic.HasReason(err, cellatomic.EffectSentReason) {
			err = cellatomic.SendLost()
		}
		return out, err
	}
	value, err := g.encodeEffect(r, [2]uint16{}, nil, expires, g.tokenExpiry(), nil)
	if err != nil {
		return nil, err
	}
	tx.Set(key, append(make([]byte, 12), value...))
	if expires > 0 {
		tx.Set(g.outcomeExpiryKey(g.shard(home), expires, home, r.GetCommandId()), nil)
	}
	return nil, nil
}

// restoreSend puts a send back. With waits, its end counts only after another owner
// than the holders has come (cellstate.WorkRepair).
func (g *gateway) restoreSend(tx fdb.Transaction, r *v.CommitDecisionRequest, waits bool, holders []string) (*v.CommitAtomicResponse, error) {
	end := unixCeil(g.clockNow())
	if decided, err := g.begin(tx, r, end); err != nil || decided != nil {
		return decided, err
	}
	home, id := cellatomic.Home(r, store.StreamRef{}), r.GetEffect().GetProcessingId()
	j := g.shard(home)
	index := g.outcomeExpiryKey(j, end, home, r.GetCommandId())
	if !waits {
		tx.Set(index, sendRestored)
		return nil, nil
	}
	tx.Clear(index)
	tx.Set(g.waitKey(id, g.log.Epoch()), encode(append([]string{}, holders...)))
	tx.Set(g.waitingKey(j, id, g.log.Epoch(), home.Type, home.ID, r.GetCommandId()), nil)
	return nil, nil
}

func parseOutcome(raw []byte) (*savedOutcome, error) {
	if len(raw) < 12 {
		return nil, gap()
	}
	f, err := tuple.Unpack(raw[12:])
	if err != nil || len(f) != 8 && len(f) != 10 && len(f) != 15 {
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
	if len(f) == 15 {
		if sent := first+second == 0 && !slices.ContainsFunc(f[8:12], func(name tuple.TupleElement) bool { return name != "" }); !sent {
			if err := o.parseDecided(f[8:12]); err != nil {
				return nil, err
			}
		}
		shard, placed := f[12].(int64)
		stamp, stamped := f[13].([]byte)
		handler, named := f[14].(string)
		if !placed || !stamped || !named || shard < 0 || !committedStamp(string(stamp)) || !valid(handler) {
			return nil, gap()
		}
		o.source, o.processingID = eventPlace{int(shard), decodeStamp(stamp)}, handler
	}
	if len(f) == 10 {
		o.second.Type, _ = f[8].(string)
		o.second.ID, _ = f[9].(string)
	}
	if pair := o.command == ""; pair != validStream(o.second) || pair != (len(f) == 10) || !pair && second > 0 && len(o.decided) < 2 {
		return nil, gap()
	}
	o.counts = [2]uint16{uint16(first), uint16(second)}
	if wrote := !bytes.Equal(o.stamp, make([]byte, 12)); wrote != (first+second > 0) {
		return nil, gap()
	}
	return o, nil
}

// parseDecided reads the streams of an effect. The second one is empty for a
// command on one stream.
func (o *savedOutcome) parseDecided(f tuple.Tuple) error {
	for i := 0; i < len(f); i += 2 {
		typ, named := f[i].(string)
		id, known := f[i+1].(string)
		ref := store.StreamRef{Type: typ, ID: id}
		if i > 0 && named && known && ref == (store.StreamRef{}) {
			continue
		}
		if !validStream(ref) {
			return gap()
		}
		o.decided = append(o.decided, ref)
	}
	return nil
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
// second stream of a pair. For an effect, ref does not matter.
func (o *savedOutcome) parts(ref store.StreamRef) ([]outcomePart, error) {
	versions := make([]uint64, 1, 2)
	refs := []store.StreamRef{ref}
	if o.command == "" || o.effect() {
		if refs = append(refs, o.second); o.effect() {
			refs = o.decided
		}
		out := new(v.CommitAtomicResponse)
		if proto.Unmarshal(o.response, out) != nil || len(out.GetVersions()) != len(refs) {
			return nil, gap()
		}
		versions = out.GetVersions()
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
// Only an attempt for this outcome must restart. Every attempt checks the
// outcome key for conflicts before it decides. An attempt with a later
// read version checks the clock after the deadline on every server within
// cellatomic.ClockSkew.
func (g *gateway) settled(ctx context.Context, refs []store.StreamRef, r *v.LookupDecisionRequest) (*v.CommitAtomicResponse, error) {
	type result struct{ out *v.CommitAtomicResponse }
	res, err := mutate(ctx, g, func(tx fdb.Transaction) (*result, error) {
		key := g.streamKey("outcome", refs[0], r.GetCommandId())
		raw := tx.Get(key).MustGet()
		out, err := g.atomicOutcome(refs, raw, r.GetCommand(), r.GetPayload(), true)
		if err == nil && out != nil {
			for _, ref := range refs {
				if gone(tx.Get(g.streamKey("head", ref)).MustGet()) {
					return nil, cellatomic.Erased(r, out.GetEpoch(), out.GetVersions(), len(out.GetRejection()) > 0)
				}
			}
		}
		if err != nil || out != nil {
			return &result{out}, err
		}
		return &result{}, tx.AddWriteConflictKey(key)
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

// effect returns the outcome in raw for a request with effect on the streams, or
// nil for none. It can be of another command on other streams, which must still
// be there. It counts for as long as it is there, since its event can wait for
// longer than the retention (PurgeExpiredOutcomes).
func (g *gateway) effect(tx fdb.ReadTransaction, raw []byte, refs []store.StreamRef, command string, payload []byte) (*v.CommitAtomicResponse, error) {
	if raw == nil {
		return nil, nil
	}
	o, err := parseOutcome(raw)
	if err != nil {
		return nil, err
	}
	if !o.effect() {
		return nil, gap()
	}
	if o.decided == nil {
		return nil, cellatomic.EffectSent()
	}
	heads := make([]fdb.FutureByteSlice, len(o.decided))
	for i, ref := range o.decided {
		heads[i] = tx.Get(g.streamKey("head", ref))
	}
	for _, head := range heads {
		if gone(head.MustGet()) {
			return nil, cellatomic.Deleted()
		}
	}
	out := new(v.CommitAtomicResponse)
	if proto.Unmarshal(o.response, out) != nil || len(out.GetVersions()) != len(o.decided) || out.GetToken() != "" {
		return nil, gap()
	}
	token, err := o.token(g, o.decided, out.GetVersions())
	if err != nil {
		return nil, err
	}
	out.SetToken(token)
	out.SetReplayed(true)
	out.SetEpoch(o.epoch)
	if hash := sha256.Sum256(payload); o.command != command || !bytes.Equal(o.digest, hash[:]) || !slices.Equal(o.decided, refs) {
		out.SetAdopted(cellatomic.Adopted(o.command, o.decided, out.GetVersions()))
	}
	return out, nil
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
	token, err := o.token(g, []store.StreamRef{ref}, []uint64{out.GetVersion()})
	if err != nil {
		return nil, err
	}
	out.SetToken(token)
	out.SetReplayed(true)
	out.SetEpoch(o.epoch)
	return out, nil
}

// replay answers a command again from its saved outcome, or with nothing when
// there is none. The outcome does not outlive the stream.
func (g *gateway) replay(tx fdb.Transaction, ref store.StreamRef, head, raw []byte, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	if r.HasEffect() {
		out, err := g.effect(tx, raw, []store.StreamRef{ref}, r.GetCommand(), r.GetPayload())
		return cellatomic.One(out), err
	}
	out, err := g.outcome(ref, raw, r.GetCommand(), r.GetPayload(), r.GetPrepared())
	if err == nil && out != nil && gone(head) {
		return nil, cellatomic.Deleted()
	}
	if err == nil && out != nil {
		_, err = g.hold(tx, ref, raw, r.GetCommandId(), r)
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

// heldUntil returns when the outcome in raw expires once the request r has found
// it, in Unix seconds or 0 for never, and whether that is later than now
// (cellatomic.Held).
func heldUntil(raw []byte, r cellatomic.PreparedWindow) (until int64, later bool, err error) {
	o, err := parseOutcome(raw)
	if err != nil || o.expires == 0 {
		return 0, false, err
	}
	end, later := cellatomic.Held(r, time.Unix(o.expires, 0))
	return unixCeil(end), later, nil
}

// hold keeps the outcome in raw, which the prepared request r has found, and
// tells whether it had to write. ref is the stream of the outcome.
func (g *gateway) hold(tx fdb.Transaction, ref store.StreamRef, raw []byte, commandID string, r cellatomic.PreparedWindow) (bool, error) {
	until, later, err := heldUntil(raw, r)
	if err != nil || !later {
		return false, err
	}
	fields, err := tuple.Unpack(raw[12:])
	if err != nil {
		return false, gap()
	}
	j := g.shard(ref)
	tx.Clear(g.outcomeExpiryKey(j, fields[6].(int64), ref, commandID))
	fields[6] = until
	tx.Set(g.streamKeyAt(j, "outcome", ref, commandID), append(raw[:12:12], fields.Pack()...))
	if until > 0 {
		tx.Set(g.outcomeExpiryKey(j, until, ref, commandID), nil)
	}
	return true, nil
}

// found returns the outcome that a lookup of a prepared request has read, once
// the Cell keeps it. A lookup writes only for that.
func (g *gateway) found(ctx context.Context, refs []store.StreamRef, r *v.LookupDecisionRequest) (*v.CommitAtomicResponse, error) {
	return mutate(ctx, g, func(tx fdb.Transaction) (*v.CommitAtomicResponse, error) {
		raw := tx.Get(g.streamKey("outcome", refs[0], r.GetCommandId())).MustGet()
		out, err := g.atomicOutcome(refs, raw, r.GetCommand(), r.GetPayload(), true)
		if err != nil {
			return nil, err
		}
		if out == nil {
			return nil, cellatomic.NotHeld()
		}
		for _, ref := range refs {
			if gone(tx.Get(g.streamKey("head", ref)).MustGet()) {
				return nil, cellatomic.Erased(r, out.GetEpoch(), out.GetVersions(), len(out.GetRejection()) > 0)
			}
		}
		if _, err := g.hold(tx, refs[0], raw, r.GetCommandId(), r); err != nil {
			return nil, err
		}
		return out, nil
	})
}

// saveProof belongs to the transaction that writes the outcome. The proof
// has neither a purge index nor a key that contains a stream ID.
func (g *gateway) saveProof(tx fdb.Transaction, r *v.CommitDecisionRequest, refs []store.StreamRef, versions []uint64) {
	if !r.GetPrepared() {
		return
	}
	k := cellatomic.ProofKey(r, g.log.Epoch(), refs)
	tx.Set(g.key(g.shard(refs[0]), "proof", k[:]), cellatomic.Proof(k, versions, len(r.GetRejection()) > 0))
}

func (g *gateway) confirmErased(tx fdb.ReadTransaction, r *v.LookupDecisionRequest, refs []store.StreamRef) error {
	k := cellatomic.ProofKey(r, r.GetEpoch(), refs)
	data := tx.Get(g.key(g.shard(refs[0]), "proof", k[:])).MustGet()
	if data == nil {
		return nil
	}
	return cellatomic.ConfirmErased(r, refs, data)
}

// clearSends removes the records of requests to other applications that the
// effects with these command IDs were, and reports for each effect whether it has
// none now. It leaves a record without a decision, and a damaged one, which an
// operator needs. It asks for all of them together.
func (g *gateway) clearSends(tx fdb.Transaction, effects []*savedOutcome, commandIDs []string) ([]bool, error) {
	stored := make([]fdb.FutureByteSlice, len(effects))
	for i, o := range effects {
		if len(o.decided) == 0 {
			stored[i] = tx.Get(g.key(o.source.shard, "state", cellstate.SentRecordKey(commandIDs[i])))
		}
	}
	cleared := make([]bool, len(effects))
	for i, o := range effects {
		if stored[i] == nil {
			cleared[i] = true
			continue
		}
		key := cellstate.SentRecordKey(commandIDs[i])
		entry, err := g.stateEntry(tx, o.source.shard, key, stored[i].MustGet())
		if err != nil {
			continue
		}
		if record, err := cellstate.ReadEffect(entry); err != nil || record != nil && !record.HasDecision() {
			continue
		}
		if err := g.writeState(tx, o.source.shard, key, entry, nil); err != nil {
			return nil, err
		}
		cleared[i] = true
	}
	return cleared, nil
}

// effectsDone reports for each effect whether nobody handles its event again. That
// is so once it is done for the subscriber that has the handler, and for each that
// had it when a release left it out, because it can come back. It takes a few round
// trips however many effects there are, because the transaction must end in time.
// An effect whose event or lane cannot be read is not done.
func (g *gateway) effectsDone(tx fdb.ReadTransaction, effects []*savedOutcome) []bool {
	reads := map[string]func() ([]string, error){}
	for _, o := range effects {
		if id := o.processingID; reads[id] == nil {
			reads[id] = g.holders(tx, id)
		}
	}
	holders := map[string][]string{}
	started := map[string]fdb.FutureByteSlice{}
	unreadable := map[string]bool{}
	for id, read := range reads {
		names, err := read()
		holders[id], unreadable[id] = names, err != nil
		for _, name := range names {
			if started[name] == nil {
				started[name] = tx.Get(g.key(0, "started", name))
			}
		}
	}
	done := make([]bool, len(effects))
	var visits []visit
	var of []int
	for i, o := range effects {
		done[i] = !unreadable[o.processingID]
		for _, name := range holders[o.processingID] {
			if started[name].MustGet() == nil && tx.Get(g.key(o.source.shard, "lane", name)).MustGet() == nil {
				continue // It is no longer in the Cell, and will not ask.
			}
			visits, of = append(visits, visit{name, o.source}), append(of, i)
		}
	}
	for i, passed := range g.passed(tx, visits) {
		if !passed {
			done[of[i]] = false
		}
	}
	return done
}

// holders reads the subscriber that has a processing ID, and each that had it until
// a release left its handler out.
func (g *gateway) holders(tx fdb.ReadTransaction, id string) func() ([]string, error) {
	owner := tx.Get(g.key(0, "processor", id))
	former := tx.GetRange(tupleChildren(g.key(0, "former", id)), fdb.RangeOptions{Mode: fdb.StreamingModeWantAll})
	return func() (names []string, err error) {
		if name := string(owner.MustGet()); name != "" {
			names = append(names, name)
		}
		for _, kv := range former.GetSliceOrPanic() {
			key, e := tuple.Unpack(kv.Key[len(g.key(0, "former", id)):])
			if e != nil || len(key) != 1 {
				err = gap()
			} else if name, ok := key[0].(string); ok {
				names = append(names, name)
			} else {
				err = gap()
			}
		}
		return names, err
	}
}

// visit is an event on the way of a subscriber.
type visit struct {
	name string
	at   eventPlace
}

// passed reports for each visit whether the subscriber will not get the event any
// more. It has not passed an event that cannot be read, or one of a damaged lane.
func (g *gateway) passed(tx fdb.ReadTransaction, visits []visit) []bool {
	type laneOf struct {
		name  string
		shard int
	}
	reached := map[laneOf]func(tuple.Versionstamp) (lane, bool, error){}
	for _, v := range visits {
		if at := (laneOf{v.name, v.at.shard}); reached[at] == nil {
			reached[at] = g.reachLane(tx, at.shard, at.name)
		}
	}
	out := make([]bool, len(visits))
	// An event at or before the checkpoint can belong to a parked stream.
	events, parks := make([]fdb.FutureByteSlice, len(visits)), make([]fdb.FutureByteSlice, len(visits))
	records := make([]*v.ClusterRecord, len(visits))
	for i, v := range visits {
		l, passed, err := reached[laneOf{v.name, v.at.shard}](v.at.stamp)
		out[i] = err == nil && passed
		if out[i] && l.Parked > 0 {
			events[i] = tx.Get(g.key(v.at.shard, "log", v.at.stamp))
		}
	}
	for i, at := range visits {
		if events[i] == nil {
			continue
		}
		rec := new(v.ClusterRecord)
		row := fdb.KeyValue{Key: g.key(at.at.shard, "log", at.at.stamp), Value: events[i].MustGet()}
		if _, err := g.decodeLogRow(at.at.shard, g.key(at.at.shard, "log"), row, rec); err != nil {
			out[i] = false
		} else if rec.HasEvent() {
			records[i], parks[i] = rec, tx.Get(g.key(at.at.shard, "state", cellstate.ParkedKey(at.name, streamRef(rec))))
		}
	}
	for i, at := range visits {
		if parks[i] == nil {
			continue
		}
		if unread, err := g.unread(tx, at.at.shard, at.name, records[i], parks[i].MustGet()); err != nil || unread {
			out[i] = false
		}
	}
	return out
}

// waitKey has the holders in the backup for the sends of one processing ID that one
// restore put back (cellstate.WorkRepair). Those that wait are below waitingKey.
func (g *gateway) waitKey(id, epoch string) fdb.Key { return g.key(0, "wait", id, epoch) }

func (g *gateway) waitingKey(j int, id, epoch string, rest ...tuple.TupleElement) fdb.Key {
	return g.key(j, "outcome_wait", append([]tuple.TupleElement{id, epoch}, rest...)...)
}

type waitGroup struct{ id, epoch string }

// releasable returns the groups of sends whose processing ID has an owner with lanes
// that the backup did not have. It counts also when its handler is gone again, because
// the purge then still waits for it (effectsDone). This reads no send. Those of a
// damaged group wait on.
func (g *gateway) releasable(tx fdb.ReadTransaction) (out []waitGroup, err error) {
	rows := tx.GetRange(tupleChildren(g.key(0, "wait")), fdb.RangeOptions{Mode: fdb.StreamingModeWantAll}).GetSliceOrPanic()
	type group struct {
		waitGroup
		before []string
		now    func() ([]string, error)
	}
	var groups []group
	for _, kv := range rows {
		var one group
		key, err := tuple.Unpack(kv.Key)
		if err != nil || len(key) != 5 || json.Unmarshal(kv.Value, &one.before) != nil {
			continue
		}
		id, named := key[3].(string)
		epoch, known := key[4].(string)
		if named && known {
			one.waitGroup, one.now = waitGroup{id, epoch}, g.holders(tx, id)
			groups = append(groups, one)
		}
	}
	for _, one := range groups {
		names, err := one.now()
		if err == nil && slices.ContainsFunc(names, func(name string) bool { return !slices.Contains(one.before, name) && g.inCell(tx, name) }) {
			out = append(out, one.waitGroup)
		}
	}
	return out, nil
}

// inCell tells whether a subscriber has a lane, or had one that an operator cleared.
func (g *gateway) inCell(tx fdb.ReadTransaction, name string) bool {
	if tx.Get(g.key(0, "started", name)).MustGet() != nil {
		return true
	}
	return slices.ContainsFunc(g.readLanes(tx, name), func(lane fdb.FutureByteSlice) bool { return lane.MustGet() != nil })
}

// releaseSends gives the releasable sends an end, and they are then like any other
// effect, and returns how many it found. A positive limit bounds them. Those that
// still wait delay nothing, however many there are.
func (g *gateway) releaseSends(ctx context.Context, limit int) (n int, err error) {
	groups, err := read(ctx, g, func(tx fdb.ReadTransaction) (*[]waitGroup, error) {
		out, err := g.releasable(tx)
		return &out, err
	})
	if err != nil {
		return 0, err
	}
	for _, w := range *groups {
		for j := 0; j < g.shards; {
			batch := 256
			if limit > 0 {
				batch = min(batch, limit-n)
			}
			if batch == 0 {
				return n, nil // The next purge goes on.
			}
			moved, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*int, error) {
				running := g.checkRunning(tx, j)
				prefix := g.waitingKey(j, w.id, w.epoch)
				rows := tx.GetRange(tupleChildren(prefix), fdb.RangeOptions{Limit: batch, Mode: fdb.StreamingModeWantAll}).GetSliceOrPanic()
				if err := running(); err != nil {
					return nil, err
				}
				now := unixCeil(g.clockNow())
				for _, kv := range rows {
					tx.Clear(kv.Key)
					rest, err := tuple.Unpack(kv.Key[len(prefix):])
					if err != nil {
						return nil, gap()
					}
					tx.Set(g.key(j, "outcome_exp", append(tuple.Tuple{now}, rest...)...), sendRestored)
				}
				moved := len(rows)
				return &moved, nil
			})
			if err != nil {
				return n, err
			}
			if n += *moved; *moved < batch {
				j++
			}
		}
		if _, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*struct{}, error) {
			running := g.checkRunning(tx, 0)
			tx.Clear(g.waitKey(w.id, w.epoch))
			return &struct{}{}, running()
		}); err != nil {
			return n, err
		}
	}
	return n, nil
}

// unread reports whether the entry of a parked stream holds the event back.
func (g *gateway) unread(tx fdb.ReadTransaction, j int, name string, rec *v.ClusterRecord, raw []byte) (bool, error) {
	e, err := g.stateEntry(tx, j, cellstate.ParkedKey(name, streamRef(rec)), raw)
	if err != nil || e.GetVersion() == 0 {
		return false, err
	}
	parks, err := cellstate.ReadParks([]*v.StateEntry{e})
	return err == nil && parks.Unread(rec), err
}
