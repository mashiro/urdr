package cellstate

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/idempotency"
	"github.com/mashiro/urdr/store"
)

// Timer is what the Cell keeps about one timer name, or about one committed
// firing, which has no name any more.
//
// A name keeps its last change after a cancellation and a firing, without the
// request. A late event or a late call could otherwise bring the timer back.
type Timer struct {
	// Epoch is the one of the event or the call that made the schedule. After
	// a restore, a schedule of an earlier epoch never runs by itself: it could
	// have run, or could have been canceled, already.
	Epoch string `json:",omitempty"`
	// Stream is the only one whose events change the timer, and Version the
	// last of them that did. Position is that event and Digest its change.
	Stream   store.StreamRef `json:",omitzero"`
	Version  uint64          `json:",omitempty"`
	Position string          `json:",omitempty"`
	Digest   string          `json:",omitempty"`
	// Due is when the last change was to run, or zero for a cancellation.
	Due time.Time `json:",omitzero"`
	// Generation counts the changes of the name of a direct reservation.
	Generation uint64 `json:",omitempty"`
	// Schedule is nil for a timer that waits for nothing.
	Schedule *store.Scheduled `json:",omitempty"`
	// Ledger is the one that has the operation of the schedule.
	Ledger string `json:",omitempty"`
	// Attempt is the ID that the process of the last attempt of a firing gave it.
	Attempt string `json:",omitempty"`
}

// Booking is what became of one operation. It stays, so that the ID of a
// reservation is never used again. The timer of a reaction has one only after
// it was rebooked.
type Booking struct {
	State v.TimerBooking_State
	// Request identifies the command. The streams are not compared, because
	// another release can choose others for the same request.
	Request string    `json:",omitempty"`
	Due     time.Time `json:",omitzero"`
	// Scheduled is the generation that the schedule produced, or zero when the
	// cancellation came first. Generation is the one of the last change.
	Scheduled  uint64 `json:",omitempty"`
	Generation uint64 `json:",omitempty"`
	// Reservation is the ID that the caller made. The timer of a reaction has
	// none.
	Reservation string `json:",omitempty"`
	// Successor replaced the operation in Epoch, after a restore.
	Successor string `json:",omitempty"`
	Epoch     string `json:",omitempty"`
	// Ledger is the one that has the operation.
	Ledger string `json:",omitempty"`
}

const (
	// TimerPrefix starts the key of every timer, firing and booking.
	TimerPrefix   = "timer/"
	timerNames    = TimerPrefix + "name/"
	timerFirings  = TimerPrefix + "firing/"
	timerBookings = TimerPrefix + "booking/"
	duePrefix     = "due/"
)

// FiringLease is how long one attempt of a firing keeps others from trying.
// Two attempts at once are safe, because they run under one operation ID.
const FiringLease = time.Minute

// maxEvidence bounds what an operator writes about a rebooking.
const maxEvidence = 4096

// TimerOwnerPrefix starts the keys of the timers of one owner on every shard.
func TimerOwnerPrefix(kind store.TimerKind, owner string) string {
	return timerNames + string(kind) + "/" + Component(owner) + "/"
}

// TimerKey names the entry of a timer.
func TimerKey(n *v.TimerName) string {
	return TimerOwnerPrefix(timerKind(n.GetKind()), n.GetOwner()) + Component(n.GetCommand()) + "/" + n.GetId()
}

// TimerShard keeps a timer, its due index, its firings and its bookings on one
// shard.
func TimerShard(shards int, n *v.TimerName) int {
	return store.Shard(store.StreamRef{Type: "timer", ID: TimerKey(n)}, shards)
}

var timerKinds = map[store.TimerKind]v.TimerName_Kind{
	store.TimerOfReactor: v.TimerName_KIND_REACTOR,
	store.TimerOfAction:  v.TimerName_KIND_ACTION,
	store.TimerDirect:    v.TimerName_KIND_DIRECT,
}

func timerKind(kind v.TimerName_Kind) store.TimerKind {
	for k, message := range timerKinds {
		if message == kind {
			return k
		}
	}
	return ""
}

// NameMessage encodes a timer name for the Cell.
func NameMessage(n store.TimerName) *v.TimerName {
	return v.TimerName_builder{Kind: timerKinds[n.Kind], Owner: n.Owner, Command: n.Command, Id: n.ID}.Build()
}

func nameOf(n *v.TimerName) store.TimerName {
	return store.TimerName{Kind: timerKind(n.GetKind()), Owner: n.GetOwner(), Command: n.GetCommand(), ID: n.GetId()}
}

const operationPrefix = "timer/"

// IsOperation reports whether a command key is one of a timer.
func IsOperation(key string) bool { return strings.HasPrefix(key, operationPrefix) }

// TimerOperation returns the ID under which the command of a reaction's timer
// runs. It depends on the event and the timer, not on the group, the release or
// the other commands of the handler.
func TimerOperation(n *v.TimerName, position string) string {
	return operationPrefix + idempotency.Key(position, string(timerKind(n.GetKind())), n.GetOwner(), 0, idempotency.Key(n.GetCommand(), n.GetId(), "", 0, "timer"))
}

// ReservationOperation is TimerOperation for a direct reservation.
func ReservationOperation(source, epoch string, n *v.TimerName, id string) string {
	return operationPrefix + idempotency.Key(source, epoch, n.GetCommand(), 0, idempotency.Key(n.GetId(), id, "", 0, "reservation"))
}

// DueQueue is the prefix of the timers of an epoch in order of their next
// attempt.
func DueQueue(epoch string) string { return duePrefix + epoch + "/" }

func dueKey(epoch, key string, next time.Time) string {
	return fmt.Sprintf("%s%020d/%s", DueQueue(epoch), max(int64(0), next.UnixMicro()), key)
}

// parseDue splits a due index entry of an epoch.
func parseDue(epoch, due string) (stamp, key string, ok bool) {
	rest, ours := strings.CutPrefix(due, DueQueue(epoch))
	stamp, key, ok = strings.Cut(rest, "/")
	return stamp, key, ours && ok
}

// NextAttempt returns the first time a due index entry can be claimed.
// A malformed deadline forces a read instead of suppressing work.
func NextAttempt(epoch, due string) time.Time {
	stamp, _, ok := parseDue(epoch, due)
	micros, err := strconv.ParseInt(stamp, 10, 64)
	if !ok || err != nil {
		return time.Time{}
	}
	return time.UnixMicro(micros)
}

// CheckTimer validates a change before the adapter opens a transaction.
func CheckTimer(r *v.ChangeTimerRequest) error {
	invalid := func(what string) error {
		return connect.NewError(connect.CodeInvalidArgument, "invalid timer change: "+what)
	}
	n := r.GetTimer()
	direct := n.GetKind() == v.TimerName_KIND_DIRECT
	if timerKind(n.GetKind()) == "" || direct != (n.GetOwner() == "") || !direct && !cellatomic.ValidName(n.GetOwner()) ||
		!cellatomic.ValidName(n.GetCommand()) || !cellatomic.ValidName(n.GetId()) {
		return invalid("name")
	}
	schedule := func(s *v.ScheduledRequest) bool {
		return s.HasDue() && s.GetDue().CheckValid() == nil && len(s.GetTargets()) > 0 && len(s.GetTargets()) <= 2 &&
			!slices.ContainsFunc(s.GetTargets(), func(t *v.StreamName) bool { return !cellatomic.ValidStream(t.GetType(), t.GetId()) })
	}
	reservation := func(t *v.TimerReservation) bool {
		return direct && t.GetEpoch() != "" && cellatomic.ValidName(t.GetReservationId())
	}
	switch r.WhichChange() {
	case v.ChangeTimerRequest_Reaction_case:
		c := r.GetReaction()
		if direct || !cellatomic.ValidName(c.GetSubscriber()) || c.GetGrantId() == "" || len(c.GetGrantId()) > 8192 || c.GetPosition() == "" ||
			(n.GetKind() == v.TimerName_KIND_ACTION) != cellatomic.ValidName(c.GetProcessingId()) {
			return invalid("reaction")
		}
		if c.HasSchedule() && !schedule(c.GetSchedule()) {
			return invalid("schedule")
		}
	case v.ChangeTimerRequest_Reserve_case:
		if !reservation(r.GetReserve()) || !schedule(r.GetReserve().GetSchedule()) {
			return invalid("reservation")
		}
	case v.ChangeTimerRequest_Cancel_case:
		if !reservation(r.GetCancel()) || !r.GetCancel().HasSchedule() {
			return invalid("cancellation")
		}
	case v.ChangeTimerRequest_Claim_case, v.ChangeTimerRequest_Settle_case:
		f := r.GetClaim()
		if r.HasSettle() {
			f = r.GetSettle()
		}
		if len(f.GetTargets()) > 2 || slices.ContainsFunc(f.GetTargets(), func(t *v.StreamName) bool { return !cellatomic.ValidStream(t.GetType(), t.GetId()) }) {
			return invalid("streams of a firing")
		}
		if !IsOperation(f.GetOperationId()) || r.HasSettle() && f.GetVersion() == 0 || f.HasRetryAt() && f.GetRetryAt().CheckValid() != nil {
			return invalid("firing")
		}
	case v.ChangeTimerRequest_Decide_case:
		d := r.GetDecide()
		if d.GetKind() == v.TimerDecision_KIND_UNSPECIFIED || !IsOperation(d.GetOperationId()) ||
			d.GetKind() == v.TimerDecision_KIND_REBOOK && strings.TrimSpace(d.GetEvidence()) == "" || len(d.GetEvidence()) > maxEvidence ||
			d.HasLost() && (!reservation(d.GetLost()) || !schedule(d.GetLost().GetSchedule())) {
			return invalid("decision")
		}
	default:
		return invalid("no change")
	}
	return nil
}

// TimerCause is the event that a reaction changes a timer for, as the log has
// it and not as the worker says.
type TimerCause struct {
	Stream   store.StreamRef
	Version  uint64
	Position string
}

// TimerTx is the transaction of one change. The entries are on the shard of the
// timer. The caller commits the changes with what it checked about the grant.
type TimerTx struct {
	Source, Epoch string
	Shard, Shards int
	Now           time.Time
	// Cause is set for a reaction.
	Cause *TimerCause
	Read  func(keys ...string) ([]*v.StateEntry, error)
	// Mark reads what a stream allows. The transaction fails or starts over when
	// another one changes that before it commits.
	Mark func(store.StreamRef) (StreamMark, error)
	// loaded keeps the state that the changes start from.
	loaded *timerState
	// notes collects what a change needs in the ledger. It is nil for a read.
	notes *timerNotes
}

// record is one decoded entry of a transaction, with the condition to write it.
type record[T any] struct {
	key     string
	version int64
	value   T
}

func (r record[T]) found() bool     { return r.version != 0 }
func (r record[T]) put() change     { return Put(r.key, r.value, r.version) }
func (r record[T]) gone() change    { return Delete(r.key, r.version) }
func (r record[T]) written() uint64 { return uint64(r.version) + 1 }
func (r *record[T]) decode(e *v.StateEntry) error {
	r.key, r.version = e.GetKey(), int64(e.GetVersion())
	if r.version == 0 {
		return nil
	}
	return Decode(e, &r.value)
}

type change = *v.StateChange

// timerState is what a change of a timer can depend on.
type timerState struct {
	name    record[Timer]
	firing  record[Timer]
	booking record[Booking]
}

func (tx TimerTx) load(n *v.TimerName, operation string) (s timerState, err error) {
	entries, err := tx.Read(TimerKey(n), timerFirings+operation, timerBookings+operation, TimerLedgerKey)
	if err != nil {
		return s, err
	}
	if len(entries) != 4 {
		return s, connect.NewError(connect.CodeDataLoss, "incomplete timer read")
	}
	if err := tx.notes.check(entries[3]); err != nil {
		return s, err
	}
	if err := s.name.decode(entries[0]); err != nil {
		return s, err
	}
	if err := s.firing.decode(entries[1]); err != nil {
		return s, err
	}
	if err := s.booking.decode(entries[2]); err != nil {
		return s, err
	}
	if tx.loaded != nil {
		*tx.loaded = s
	}
	return s, nil
}

// waits reports whether the name still holds the operation.
func (s timerState) waits(operation string) bool {
	return s.name.value.Schedule != nil && s.name.value.Schedule.Key == operation
}

func (s timerState) outcome(generation uint64, epoch string) *v.TimerBooking {
	b := s.booking.value
	out := v.TimerBooking_builder{State: b.State, Generation: generation, CurrentGeneration: s.name.value.Generation, RebookedEpoch: b.Epoch}
	if b.State == v.TimerBooking_STATE_UNSPECIFIED {
		out.State = v.TimerBooking_STATE_UNUSED
	}
	if !b.Due.IsZero() {
		out.Due = timestamppb.New(b.Due)
	}
	if b.State == v.TimerBooking_STATE_SCHEDULED {
		out.Held = s.name.value.Epoch != epoch
	}
	if b.State == v.TimerBooking_STATE_FIRING {
		out.Held = s.firing.value.Epoch != epoch
	}
	return out.Build()
}

// take removes the schedule of the name, and its due entry.
func (s *timerState) take() change {
	t := &s.name.value
	due := Delete(dueKey(t.Epoch, s.name.key, t.Schedule.Next), Any)
	t.Schedule = nil
	return due
}

// next advances the name of a direct reservation.
func (s *timerState) next(n *v.TimerName) error {
	if n.GetKind() != v.TimerName_KIND_DIRECT {
		return nil
	}
	if s.name.value.Generation == math.MaxUint64 {
		return connect.NewError(connect.CodeResourceExhausted, "timer generations exhausted")
	}
	s.name.value.Generation++
	return nil
}

// dueEntry is the value of the due index. It tells a process whether it can run
// the command without reading the request.
type dueEntry struct {
	Due     int64
	Command string
}

func putDue(key string, t Timer) change {
	return Put(dueKey(t.Epoch, key, t.Schedule.Next), dueEntry{t.Schedule.Due.UnixMicro(), t.Schedule.Timer.Command}, Any)
}

// fingerprint identifies the parts.
func fingerprint(parts ...[]byte) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write(binary.AppendUvarint(nil, uint64(len(p))))
		h.Write(p)
	}
	return base64.RawStdEncoding.EncodeToString(h.Sum(nil))
}

func requestDigest(n *v.TimerName, s *v.ScheduledRequest) string {
	return fingerprint([]byte(n.GetCommand()), s.GetRequest())
}

// changeDigest identifies what an event declares. The due time and the streams
// are apart from it. A handler can compute the time from the clock, and another
// release that handles the event again can choose other streams.
func changeDigest(n *v.TimerName, s *v.ScheduledRequest) string {
	if s == nil {
		return "canceled"
	}
	return requestDigest(n, s)
}

func stored(n *v.TimerName, operation string, s *v.ScheduledRequest) *store.Scheduled {
	due := s.GetDue().AsTime().Truncate(time.Microsecond)
	out := &store.Scheduled{
		Key: operation, MadeUnder: operation, Timer: nameOf(n), Data: s.GetRequest(), InputDigest: s.GetInputDigest(),
		Due: due, Next: due, TraceContext: s.GetTraceParent(),
		Origin: store.Origin{CausedBy: s.GetCausedBy(), CorrelationID: s.GetCorrelationId(), Actor: s.GetActor()},
	}
	for _, t := range s.GetTargets() {
		out.Targets = append(out.Targets, store.StreamRef{Type: t.GetType(), ID: t.GetId()})
	}
	return out
}

func refused(format string, args ...any) *connect.Error {
	return connect.Errorf(connect.CodeFailedPrecondition, format, args...)
}

func timerChanged() error { return connect.NewError(connect.CodeAborted, "the timer changed") }

// ready refuses an attempt before its time by the clock of the Cell, also while
// another attempt has its lease.
func (tx TimerTx) ready(t Timer) error {
	if t.Schedule.Next.After(tx.Now) {
		return connect.NewError(connect.CodeAborted, "it is not time for the next attempt")
	}
	return nil
}

func heldOperation() error {
	return refused("the timer is from before the database was restored: an operator has to cancel or rebook it")
}

// Change returns the answer and what to write. Without an error and without
// changes, an earlier call did the same.
func (tx TimerTx) Change(r *v.ChangeTimerRequest) (*v.ChangeTimerResponse, []*v.StateChange, error) {
	tx.notes = &timerNotes{ledger: r.GetEvidence().GetLedger()}
	out, changes, err := tx.change(r)
	if err != nil {
		return nil, nil, err
	}
	if missing := tx.notes.missing(r.GetEvidence().GetRecorded()); len(missing) > 0 {
		return v.ChangeTimerResponse_builder{Missing: missing}.Build(), nil, nil
	}
	return out, changes, nil
}

func (tx TimerTx) change(r *v.ChangeTimerRequest) (*v.ChangeTimerResponse, []*v.StateChange, error) {
	n := r.GetTimer()
	switch r.WhichChange() {
	case v.ChangeTimerRequest_Reaction_case:
		return tx.react(n, r.GetReaction().GetSchedule())
	case v.ChangeTimerRequest_Reserve_case:
		return tx.reserve(n, r.GetReserve())
	case v.ChangeTimerRequest_Cancel_case:
		return tx.cancel(n, r.GetCancel())
	case v.ChangeTimerRequest_Claim_case:
		return tx.claim(n, r.GetClaim())
	case v.ChangeTimerRequest_Settle_case:
		return tx.settle(n, r.GetSettle())
	case v.ChangeTimerRequest_Decide_case:
		return tx.decide(n, r.GetDecide())
	}
	return nil, nil, connect.NewError(connect.CodeInvalidArgument, "invalid timer change")
}

// react adopts the change of a newer event of the stream that owns the timer.
func (tx TimerTx) react(n *v.TimerName, s *v.ScheduledRequest) (*v.ChangeTimerResponse, []*v.StateChange, error) {
	if tx.Cause == nil {
		return nil, nil, connect.NewError(connect.CodeInvalidArgument, "a reaction needs its event")
	}
	pos, err := store.ParsePosition(tx.Cause.Position)
	if err != nil {
		return nil, nil, connect.NewError(connect.CodeInvalidArgument, "invalid event position")
	}
	operation := TimerOperation(n, tx.Cause.Position)
	state, err := tx.load(n, operation)
	if err != nil {
		return nil, nil, err
	}
	old := state.name.value
	content := changeDigest(n, s)
	if state.name.found() {
		switch {
		case old.Stream != tx.Cause.Stream:
			return nil, nil, refused("the timer %q belongs to the stream %s, so an event of %s cannot change it: send a command to the owner instead", n.GetId(), old.Stream, tx.Cause.Stream)
		case old.Version > tx.Cause.Version:
			return &v.ChangeTimerResponse{}, nil, nil
		case old.Version == tx.Cause.Version && (old.Position != tx.Cause.Position || old.Digest != content):
			return nil, nil, refused("the event already changed the timer %q in another way: derive the command from the event", n.GetId())
		case old.Version == tx.Cause.Version:
			out := &v.ChangeTimerResponse{}
			if !old.Due.IsZero() {
				out.SetDue(timestamppb.New(old.Due))
			}
			return out, nil, nil
		}
	}
	var changes []change
	if old.Schedule != nil {
		tx.canceled(old, old.Position)
		changes = append(changes, state.take())
	}
	out := &v.ChangeTimerResponse{}
	next := Timer{Epoch: pos.Epoch, Stream: tx.Cause.Stream, Version: tx.Cause.Version, Position: tx.Cause.Position, Digest: content}
	if s != nil {
		schedule := stored(n, operation, s)
		next.Due = schedule.Due
		out.SetDue(timestamppb.New(next.Due))
		runs, err := tx.admits(append(schedule.Targets, tx.Cause.Stream))
		if err != nil {
			return nil, nil, err
		}
		// A command on an erased stream could never run. The change counts, so
		// that the event is handled.
		if runs {
			next.Schedule, next.Ledger = schedule, tx.notes.reserve(operation, pos.Epoch, tx.Cause.Position)
			changes = append(changes, putDue(state.name.key, next))
		}
	}
	state.name.value = next
	return out, append(changes, state.name.put()), nil
}

// reserve schedules a reservation on a free name.
func (tx TimerTx) reserve(n *v.TimerName, r *v.TimerReservation) (*v.ChangeTimerResponse, []*v.StateChange, error) {
	state, operation, err := tx.reservation(n, r)
	if err != nil {
		return nil, nil, err
	}
	b := state.booking.value
	answer := func() *v.ChangeTimerResponse {
		return v.ChangeTimerResponse_builder{Booking: state.outcome(state.booking.value.Scheduled, tx.Epoch)}.Build()
	}
	schedule := stored(n, operation, r.GetSchedule())
	if state.booking.found() {
		switch {
		case b.Scheduled == 0:
			return nil, nil, refused("the reservation was canceled before it was scheduled: make a new one")
		case !b.Due.Equal(schedule.Due):
			return nil, nil, refused("the reservation has another due time: make a new one to change it")
		}
		return answer(), nil, nil
	}
	if r.GetEpoch() != tx.Epoch {
		return nil, nil, outcomeUnknown()
	}
	if r.GetGeneration() != state.name.value.Generation {
		return nil, nil, connect.Errorf(connect.CodeAborted, "the name %q is at generation %d and not %d", n.GetId(), state.name.value.Generation, r.GetGeneration())
	}
	if state.name.value.Schedule != nil {
		return nil, nil, connect.Errorf(connect.CodeAlreadyExists, "another reservation holds the name %q", n.GetId())
	}
	if err := tx.runs(schedule.Targets); err != nil {
		return nil, nil, err
	}
	if err := state.next(n); err != nil {
		return nil, nil, err
	}
	ledger := tx.notes.reserve(operation, tx.Epoch, r.GetReservationId())
	state.name.value.Epoch, state.name.value.Schedule, state.name.value.Ledger = tx.Epoch, schedule, ledger
	state.booking.value = Booking{
		Ledger: ledger,
		State:  v.TimerBooking_STATE_SCHEDULED, Reservation: r.GetReservationId(), Request: requestDigest(n, r.GetSchedule()), Due: schedule.Due,
		Scheduled: state.name.value.Generation, Generation: state.name.value.Generation,
	}
	return answer(), []change{state.name.put(), putDue(state.name.key, state.name.value), state.booking.put()}, nil
}

// cancel ends one reservation, also one that was not scheduled yet.
func (tx TimerTx) cancel(n *v.TimerName, r *v.TimerReservation) (*v.ChangeTimerResponse, []*v.StateChange, error) {
	state, operation, err := tx.reservation(n, r)
	if err != nil {
		return nil, nil, err
	}
	answer := func() *v.ChangeTimerResponse {
		return v.ChangeTimerResponse_builder{Booking: state.outcome(state.booking.value.Generation, tx.Epoch)}.Build()
	}
	if state.booking.found() && state.booking.value.State != v.TimerBooking_STATE_SCHEDULED {
		return answer(), nil, nil
	}
	if r.GetEpoch() != tx.Epoch {
		if state.booking.found() {
			return nil, nil, heldOperation()
		}
		return nil, nil, outcomeUnknown()
	}
	var changes []change
	if state.booking.found() {
		if !state.waits(operation) {
			return nil, nil, connect.NewError(connect.CodeDataLoss, "the reservation is not on its timer")
		}
		tx.canceled(state.name.value, r.GetReservationId())
		state.booking.value.Ledger = tx.notes.ledger
		changes = append(changes, state.take())
		if err := state.next(n); err != nil {
			return nil, nil, err
		}
		changes = append(changes, state.name.put())
	}
	state.booking.value.State = v.TimerBooking_STATE_CANCELED
	state.booking.value.Reservation = r.GetReservationId()
	state.booking.value.Request = requestDigest(n, r.GetSchedule())
	state.booking.value.Generation = state.name.value.Generation
	return answer(), append(changes, state.booking.put()), nil
}

// reservation reads what is known about a reservation and compares its request.
func (tx TimerTx) reservation(n *v.TimerName, r *v.TimerReservation) (timerState, string, error) {
	operation := ReservationOperation(tx.Source, r.GetEpoch(), n, r.GetReservationId())
	state, err := tx.load(n, operation)
	if err != nil {
		return state, "", err
	}
	return state, operation, state.booking.value.asks(n, r.GetSchedule())
}

func (b Booking) asks(n *v.TimerName, s *v.ScheduledRequest) error {
	if b.Request != "" && b.Request != requestDigest(n, s) {
		return refused("the reservation belongs to another request")
	}
	return nil
}

// LookupReservation returns what the Cell recorded, for a caller that may run
// the request.
func LookupReservation(ctx context.Context, c Storage, source string, n *v.TimerName, r *v.TimerReservation) (*v.TimerBooking, error) {
	j := TimerShard(c.Shards(), n)
	tx := TimerTx{Source: source, Epoch: c.Epoch(), Shard: j, Read: func(keys ...string) ([]*v.StateEntry, error) {
		res, err := c.GetState(ctx, v.GetStateRequest_builder{Shard: int32(j), Keys: keys}.Build())
		return res.GetEntries(), err
	}}
	state, _, err := tx.reservation(n, r)
	if err != nil {
		return nil, err
	}
	if !state.booking.found() && r.GetEpoch() != tx.Epoch {
		return nil, outcomeUnknown()
	}
	return state.outcome(state.booking.value.Generation, tx.Epoch), nil
}

func outcomeUnknown() error {
	return cellatomic.WithReason(refused("the outcome of the reservation is unknown because the database was restored since it was made"), cellatomic.OutcomeUnknownReason)
}

// claim commits the right to fire, or takes a committed firing for an attempt.
// The firing leaves the name, so that a later change neither withdraws nor
// loses it.
func (tx TimerTx) claim(n *v.TimerName, f *v.TimerFiring) (*v.ChangeTimerResponse, []*v.StateChange, error) {
	state, err := tx.load(n, f.GetOperationId())
	if err != nil {
		return nil, nil, err
	}
	var changes []change
	// The process repeats a claim whose answer was lost. It gets no more time.
	if t := state.firing.value; f.GetAttemptId() != "" && t.Attempt == f.GetAttemptId() {
		if t.Epoch != tx.Epoch || !tx.Now.Before(t.Schedule.Next) {
			return nil, nil, timerChanged()
		}
		return v.ChangeTimerResponse_builder{FiringVersion: uint64(state.firing.version)}.Build(), nil, nil
	}
	lease := tx.Now.Add(FiringLease).Truncate(time.Microsecond)
	if f.GetVersion() == 0 {
		if !state.waits(f.GetOperationId()) || state.firing.found() {
			return nil, nil, timerChanged()
		}
		if state.name.value.Epoch != tx.Epoch {
			return nil, nil, heldOperation()
		}
		if err := tx.ready(state.name.value); err != nil {
			return nil, nil, err
		}
		schedule := *state.name.value.Schedule
		state.firing.value = Timer{Epoch: tx.Epoch, Stream: state.name.value.Stream, Position: state.name.value.Position, Schedule: &schedule, Ledger: tx.known(state.name.value, state.origin())}
		changes = append(changes, state.take())
		if err := state.next(n); err != nil {
			return nil, nil, err
		}
		schedule.Next = lease
		changes = append(changes, state.name.put())
		if n.GetKind() == v.TimerName_KIND_DIRECT {
			state.booking.value.State, state.booking.value.Generation = v.TimerBooking_STATE_FIRING, state.name.value.Generation
			state.booking.value.Ledger = state.firing.value.Ledger
			changes = append(changes, state.booking.put())
		}
	} else {
		if uint64(state.firing.version) != f.GetVersion() {
			return nil, nil, timerChanged()
		}
		if state.firing.value.Epoch != tx.Epoch {
			return nil, nil, heldOperation()
		}
		if err := tx.ready(state.firing.value); err != nil {
			return nil, nil, err
		}
		changes = append(changes, Delete(dueKey(tx.Epoch, state.firing.key, state.firing.value.Schedule.Next), Any))
		state.firing.value.Ledger = tx.known(state.firing.value, state.origin())
		state.firing.value.Schedule.Next = lease
	}
	state.firing.value.Attempt = f.GetAttemptId()
	if err := tx.tries(state.firing.value.Schedule, f.GetTargets()); err != nil {
		return nil, nil, err
	}
	changes = append(changes, state.firing.put(), putDue(state.firing.key, state.firing.value))
	return v.ChangeTimerResponse_builder{FiringVersion: state.firing.written()}.Build(), changes, nil
}

// tries adds the streams of an attempt to the ones that wait for the command. A
// stream that is erased already keeps nothing for the attempt to find.
func (tx TimerTx) tries(s *store.Scheduled, targets []*v.StreamName) error {
	for _, t := range targets {
		ref := store.StreamRef{Type: t.GetType(), ID: t.GetId()}
		if slices.Contains(s.Targets, ref) || slices.Contains(s.Tried, ref) {
			continue
		}
		open, err := tx.admits([]store.StreamRef{ref})
		if err != nil {
			return err
		}
		if open {
			s.Tried = append(slices.Clip(s.Tried), ref)
		}
	}
	return nil
}

// settle ends an attempt that still holds its lease.
func (tx TimerTx) settle(n *v.TimerName, f *v.TimerFiring) (*v.ChangeTimerResponse, []*v.StateChange, error) {
	state, err := tx.load(n, f.GetOperationId())
	if err != nil {
		return nil, nil, err
	}
	if uint64(state.firing.version) != f.GetVersion() {
		return nil, nil, timerChanged()
	}
	if state.firing.value.Epoch != tx.Epoch {
		return nil, nil, heldOperation()
	}
	if !f.HasRetryAt() {
		return &v.ChangeTimerResponse{}, state.finish(v.TimerBooking_STATE_FIRED), nil
	}
	t := state.firing.value
	changes := []change{Delete(dueKey(t.Epoch, state.firing.key, t.Schedule.Next), Any)}
	t.Schedule.Next = f.GetRetryAt().AsTime().Truncate(time.Microsecond)
	if !f.GetLaterRelease() {
		t.Schedule.Attempts++
	}
	state.firing.value.Attempt = ""
	changes = append(changes, state.firing.put(), putDue(state.firing.key, t))
	return v.ChangeTimerResponse_builder{FiringVersion: state.firing.written()}.Build(), changes, nil
}

// finish removes a firing and its request.
func (s *timerState) finish(state v.TimerBooking_State) []change {
	t := s.firing.value
	changes := []change{s.firing.gone(), Delete(dueKey(t.Epoch, s.firing.key, t.Schedule.Next), Any)}
	if s.booking.found() {
		s.booking.value.State = state
		changes = append(changes, s.booking.put())
	}
	return changes
}

// decide does what an operator decided, and records it.
func (tx TimerTx) decide(n *v.TimerName, d *v.TimerDecision) (*v.ChangeTimerResponse, []*v.StateChange, error) {
	operation := d.GetOperationId()
	state, err := tx.load(n, operation)
	if err != nil {
		return nil, nil, err
	}
	waits, firing := state.waits(operation), state.firing.found()
	log := func(kind RequestKind) []change {
		return audit(tx.Shard, Request{Kind: kind, Name: operation, Operation: operation, Actor: d.GetActor(), Evidence: d.GetEvidence()})
	}
	if b := state.booking.value; d.GetKind() == v.TimerDecision_KIND_REBOOK && b.State == v.TimerBooking_STATE_REBOOKED {
		return v.ChangeTimerResponse_builder{OperationId: b.Successor}.Build(), nil, nil
	}
	if d.GetKind() == v.TimerDecision_KIND_REBOOK && !tx.notes.on() {
		return nil, nil, refused("only a ledger can show that the command neither ran nor was canceled since the backup: open the Cell with ops.RecordTimers, or cancel the command and schedule it as a new one")
	}
	if !waits && !firing && d.GetKind() == v.TimerDecision_KIND_REBOOK && d.HasLost() {
		changes, successor, err := tx.revive(n, &state, operation, d.GetLost())
		if err != nil {
			return nil, nil, err
		}
		return v.ChangeTimerResponse_builder{OperationId: successor}.Build(), append(changes, log(RequestRebook)...), nil
	}
	if !waits && !firing {
		return nil, nil, connect.Errorf(connect.CodeNotFound, "no command is scheduled with the key %q", operation)
	}
	out := &v.ChangeTimerResponse{}
	held := firing && state.firing.value.Epoch != tx.Epoch || waits && state.name.value.Epoch != tx.Epoch
	switch d.GetKind() {
	case v.TimerDecision_KIND_CANCEL:
		if firing {
			return nil, nil, refused("the firing is committed, so an attempt can have run the command: give up on it to stop the attempts")
		}
		tx.canceled(state.name.value, state.origin())
		changes := []change{state.take()}
		if err := state.next(n); err != nil {
			return nil, nil, err
		}
		changes = append(append(changes, state.name.put()), log(RequestUnschedule)...)
		if state.booking.found() {
			state.booking.value.State, state.booking.value.Generation = v.TimerBooking_STATE_CANCELED, state.name.value.Generation
			state.booking.value.Ledger = tx.notes.ledger
			changes = append(changes, state.booking.put())
		}
		return out, changes, nil
	case v.TimerDecision_KIND_GIVE_UP:
		if !firing {
			return nil, nil, refused("the firing is not committed: cancel the command instead")
		}
		tx.canceled(state.firing.value, state.origin())
		state.booking.value.Ledger = tx.notes.ledger
		return out, append(state.finish(v.TimerBooking_STATE_GIVEN_UP), log(RequestGiveUpFiring)...), nil
	case v.TimerDecision_KIND_LINK:
		if !firing || !held {
			return nil, nil, refused("only a committed firing from before a restore can be closed with its decision")
		}
		return out, append(state.finish(v.TimerBooking_STATE_FIRED), log(RequestRebook)...), nil
	case v.TimerDecision_KIND_REBOOK:
		if !held {
			return nil, nil, refused("the command is not from before a restore")
		}
		changes, successor, err := tx.rebook(n, &state, operation)
		if err != nil {
			return nil, nil, err
		}
		out.SetOperationId(successor)
		return out, append(changes, log(RequestRebook)...), nil
	case v.TimerDecision_KIND_UNSPECIFIED:
	}
	return nil, nil, connect.NewError(connect.CodeInvalidArgument, "invalid timer decision")
}

// rebook ends an operation of an earlier epoch and starts one of this epoch
// with another ID. A committed firing stays one.
func (tx TimerTx) rebook(n *v.TimerName, state *timerState, operation string) ([]change, string, error) {
	successor := operationPrefix + idempotency.Key(operation, tx.Epoch, "", 0, "rebook")
	old, origin := state.booking, state.origin()
	if old.found() {
		// The caller keeps the ID and finds the reservation in the new epoch.
		successor = ReservationOperation(tx.Source, tx.Epoch, n, old.value.Reservation)
		if err := tx.unused(successor); err != nil {
			return nil, "", err
		}
	}
	held := state.firing.value
	if !state.firing.found() {
		held = state.name.value
	}
	if err := tx.runs(held.streams()); err != nil {
		return nil, "", err
	}
	tx.notes.replace(operation, held.Epoch, origin, successor, tx.Epoch)
	var changes []change
	booked := old.value
	booked.Ledger = tx.notes.ledger
	if old.found() {
		booked.State = v.TimerBooking_STATE_SCHEDULED
	}
	if state.firing.found() {
		t := state.firing.value
		changes = append(changes, state.firing.gone(), Delete(dueKey(t.Epoch, state.firing.key, t.Schedule.Next), Any))
		schedule := *t.Schedule
		schedule.Key, schedule.Next, schedule.Attempts = successor, tx.Now.Truncate(time.Microsecond), 0
		next := record[Timer]{key: timerFirings + successor, value: Timer{Epoch: tx.Epoch, Stream: t.Stream, Position: t.Position, Schedule: &schedule, Ledger: tx.notes.ledger}}
		changes = append(changes, next.put(), putDue(next.key, next.value))
		if old.found() {
			booked.State = v.TimerBooking_STATE_FIRING
		}
	} else {
		schedule := *state.name.value.Schedule
		changes = append(changes, state.take())
		if err := state.next(n); err != nil {
			return nil, "", err
		}
		schedule.Key, schedule.Next, schedule.Attempts = successor, schedule.Due, 0
		state.name.value.Epoch, state.name.value.Schedule, state.name.value.Ledger = tx.Epoch, &schedule, tx.notes.ledger
		booked.Scheduled, booked.Generation = state.name.value.Generation, state.name.value.Generation
		changes = append(changes, state.name.put(), putDue(state.name.key, state.name.value))
	}
	if old.found() {
		next := record[Booking]{key: timerBookings + successor, value: booked}
		changes = append(changes, next.put())
	}
	old.value.State, old.value.Successor, old.value.Epoch, old.value.Ledger = v.TimerBooking_STATE_REBOOKED, successor, tx.Epoch, tx.notes.ledger
	return append(changes, old.put()), successor, nil
}

// unused refuses an operation that has a booking.
func (tx TimerTx) unused(operation string) error {
	entries, err := tx.Read(timerBookings + operation)
	if err != nil {
		return err
	}
	if len(entries) != 1 || entries[0].GetVersion() != 0 {
		return refused("the reservation ID is already used since the restore: cancel or give up on the held command")
	}
	return nil
}

// revive starts a reservation that a restore removed as one of this epoch, with
// what the ledger has about it.
func (tx TimerTx) revive(n *v.TimerName, state *timerState, operation string, lost *v.TimerReservation) ([]change, string, error) {
	if n.GetKind() != v.TimerName_KIND_DIRECT || operation != ReservationOperation(tx.Source, lost.GetEpoch(), n, lost.GetReservationId()) {
		return nil, "", connect.NewError(connect.CodeInvalidArgument, "the lost reservation has another key")
	}
	if state.booking.found() || lost.GetEpoch() == tx.Epoch {
		return nil, "", refused("the Cell has the reservation: only one that a restore removed can be brought back")
	}
	if state.name.value.Schedule != nil {
		return nil, "", connect.Errorf(connect.CodeAlreadyExists, "another reservation holds the name %q", n.GetId())
	}
	successor := ReservationOperation(tx.Source, tx.Epoch, n, lost.GetReservationId())
	if err := tx.unused(successor); err != nil {
		return nil, "", err
	}
	schedule := stored(n, successor, lost.GetSchedule())
	schedule.MadeUnder = operation
	if err := tx.runs(schedule.Targets); err != nil {
		return nil, "", err
	}
	if err := state.next(n); err != nil {
		return nil, "", err
	}
	tx.notes.replace(operation, lost.GetEpoch(), lost.GetReservationId(), successor, tx.Epoch)
	state.name.value.Epoch, state.name.value.Schedule, state.name.value.Ledger = tx.Epoch, schedule, tx.notes.ledger
	booked := Booking{
		State: v.TimerBooking_STATE_SCHEDULED, Reservation: lost.GetReservationId(), Request: requestDigest(n, lost.GetSchedule()), Due: schedule.Due,
		Scheduled: state.name.value.Generation, Generation: state.name.value.Generation, Ledger: tx.notes.ledger,
	}
	next := record[Booking]{key: timerBookings + successor, value: booked}
	booked.State, booked.Successor, booked.Epoch = v.TimerBooking_STATE_REBOOKED, successor, tx.Epoch
	state.booking.value = booked
	return []change{state.name.put(), putDue(state.name.key, state.name.value), next.put(), state.booking.put()}, successor, nil
}

// Schedules lists what waits for its time or for its next attempt, by next
// attempt and key.
func Schedules(ctx context.Context, c Storage, f store.ScheduleFilter) ([]store.Scheduled, error) {
	var out []store.Scheduled
	names := timerNames
	if f.Owner != (store.TimerOwner{}) {
		names = TimerOwnerPrefix(f.Owner.Kind, f.Owner.Name)
	}
	visit := func(firing bool) func(e *v.StateEntry) error {
		return func(e *v.StateEntry) error {
			var timer Timer
			if err := Decode(e, &timer); err != nil {
				return err
			}
			sc := timer.Schedule
			if sc == nil || f.Command != "" && sc.Timer.Command != f.Command || f.Owner != (store.TimerOwner{}) && f.Owner != sc.Timer.Of() {
				return nil
			}
			if f.After.Key != "" && (sc.Next.Before(f.After.Next) || sc.Next.Equal(f.After.Next) && sc.Key <= f.After.Key) {
				return nil
			}
			sc.Held, sc.Firing = timer.Epoch != c.Epoch(), firing
			out = append(out, *sc)
			return nil
		}
	}
	for j := range c.Shards() {
		if err := Walk(ctx, c, j, names, visit(false)); err != nil {
			return nil, err
		}
		if err := Walk(ctx, c, j, timerFirings, visit(true)); err != nil {
			return nil, err
		}
	}
	slices.SortFunc(out, func(a, b store.Scheduled) int {
		if n := a.Next.Compare(b.Next); n != 0 {
			return n
		}
		return strings.Compare(a.Key, b.Key)
	})
	// A timer that fires while its shard is read shows up in both places.
	out = slices.CompactFunc(out, func(a, b store.Scheduled) bool { return a.Key == b.Key })
	if f.Limit > 0 && len(out) > f.Limit {
		out = out[:f.Limit]
	}
	return out, nil
}

// Decide applies an operator's decision to the operation with the key and
// returns the key of the operation that replaces it, if one does. The caller
// chooses the decision from the operation, because only it can look for the
// recorded outcome of a command.
func Decide(ctx context.Context, c Storage, key string, choose func(store.Scheduled) (*v.TimerDecision, error)) (string, error) {
	for {
		sc, err := find(ctx, c, key)
		if err != nil {
			return "", err
		}
		d, err := choose(sc)
		if err != nil {
			return "", err
		}
		d.SetOperationId(key)
		res, err := c.ChangeTimer(ctx, v.ChangeTimerRequest_builder{SourceEpoch: c.Epoch(), Timer: NameMessage(sc.Timer), Decide: d}.Build())
		// A timer that fired meanwhile needs another decision.
		if connect.CodeOf(err) != connect.CodeAborted {
			return res.GetOperationId(), err
		}
	}
}

func find(ctx context.Context, c Storage, key string) (store.Scheduled, error) {
	schedules, err := Schedules(ctx, c, store.ScheduleFilter{})
	if err != nil {
		return store.Scheduled{}, err
	}
	for _, sc := range schedules {
		if sc.Key == key {
			return sc, nil
		}
	}
	return store.Scheduled{}, store.ErrNotScheduled
}

// Rebooked returns the key of the operation that replaced the one with the key
// after a restore, or ErrNotScheduled. The operation has no request any more, so
// Schedules does not list it.
func Rebooked(ctx context.Context, c Storage, key string) (string, error) {
	for j := range c.Shards() {
		var b Booking
		if _, err := Get(ctx, c, j, timerBookings+key, &b); err != nil {
			return "", err
		}
		if b.State == v.TimerBooking_STATE_REBOOKED {
			return b.Successor, nil
		}
	}
	return "", store.ErrNotScheduled
}

// CountSchedules counts what an operator can cancel, rebook or give up on.
func CountSchedules(entries []*v.StateEntry) (int, error) {
	n := 0
	for _, e := range entries {
		if !strings.HasPrefix(e.GetKey(), timerNames) && !strings.HasPrefix(e.GetKey(), timerFirings) {
			continue
		}
		var timer Timer
		if err := Decode(e, &timer); err != nil {
			return 0, err
		}
		if timer.Schedule != nil {
			n++
		}
	}
	return n, nil
}

// Ran is what became of a scheduled command that a worker ran.
type Ran int

const (
	// RanDone: it was decided, or it can never run.
	RanDone Ran = iota
	// RanFailed: it is tried again, later each time.
	RanFailed
	// RanElsewhere: only a process of another release can run it. One can take it at
	// the next try.
	RanElsewhere
)

// pause is the time until the next try.
func (r Ran) pause(attempts int) time.Duration {
	if r == RanElsewhere {
		return maxWait
	}
	return min(time.Second<<min(attempts, 12), time.Hour)
}

// TimerWorker is a process that runs due commands.
type TimerWorker struct {
	// Poller names the process and Group the ones that can run the same
	// commands. See ScanStateRequest.
	Poller, Group string
	// Runs reports whether the process has a command. It decides from the due
	// index.
	Runs func(command string) bool
	// Targets returns the streams that the process runs the command on, or an
	// error if it cannot run it. It has the last word before the firing is
	// committed.
	Targets func(store.Scheduled) ([]store.StreamRef, error)
	// Run reports whether the command was decided.
	Run func(store.Scheduled) Ran
	// Retries repeats what the Cell was unavailable for. Without it, the leases
	// run out.
	Retries *Retries
}

// One round of a worker on a shard reads at most dueScans pages of the due index
// with duePage entries each, so that the next shard has its turn however many
// commands are due.
const (
	duePage  = 100
	dueScans = 10
)

// DueSweep is where a worker is on its way through the due index of one shard.
// Its zero value starts at the first entry.
type DueSweep struct {
	// after is the key of the last entry read, or empty at the start.
	after string
	// until is when the sweep started. What becomes due later is for the next
	// one, so that every sweep comes to its end.
	until time.Time
	// refused reports a command that the worker could not run in this sweep. Another
	// worker of the group may be able to run it, so the next sweep is shared: it
	// does not take the lease of the shard.
	refused, shared bool
}

// due reads on to the entries that Runs allows, until it found about a page of
// them. ready counts all due entries that it read.
func (w TimerWorker) due(ctx context.Context, c Storage, j int, s *DueSweep) (found []string, ready int, err error) {
	if s.after == "" {
		s.until, s.shared, s.refused = time.Now(), s.refused, false
	}
	poller := w.Poller
	if s.shared {
		poller = ""
	}
	var end string
	for range dueScans {
		entries, err := scan(ctx, c, j, DueQueue(c.Epoch()), s.after, duePage, poller, w.Group)
		if err != nil {
			return found, ready, err
		}
		if len(entries) > 0 && end == "" {
			end = dueKey(c.Epoch(), "~", s.until)
		}
		for _, e := range entries {
			if e.GetKey() > end {
				s.after = ""
				return found, ready, nil
			}
			if e.GetKey() <= s.after {
				return found, ready, connect.NewError(connect.CodeDataLoss, "invalid state page")
			}
			s.after = e.GetKey()
			ready++
			var entry dueEntry
			if err := Decode(e, &entry); err != nil {
				return found, ready, err
			}
			if w.Runs(entry.Command) {
				found = append(found, s.after)
			}
		}
		if len(entries) < duePage {
			s.after = ""
			return found, ready, nil
		}
		if len(found) >= duePage {
			return found, ready, nil
		}
	}
	return found, ready, nil
}

// FireDue takes the next due commands that the worker can run under a lease and
// runs them. The first claim commits the firing, which a cancellation cannot
// undo, so a command that the worker cannot run stays as it is. The next call
// goes on behind such commands, and behind one that fails to be read or changed.
func FireDue(ctx context.Context, c Storage, j int, w TimerWorker, s *DueSweep, observe func(int)) error {
	// A damaged row can be at the end of every sweep. Process the
	// verified prefix before reporting the error or it could wait forever.
	found, ready, scanErr := w.due(ctx, c, j, s)
	if scanErr != nil && len(found) == 0 {
		return scanErr
	}
	observe(ready)
	left := ready > len(found)
	for _, due := range found {
		if err := ctx.Err(); err != nil {
			return err
		}
		refused, err := w.fire(ctx, c, j, due)
		if err != nil {
			s.after = due
			return err
		}
		if refused {
			s.refused, left = true, true
		}
	}
	if scanErr != nil {
		return scanErr
	}
	if !left {
		s.after = "" // Nothing is in the way of the first page, which has the lease.
	}
	return nil
}

// fire runs the command of a due entry, unless it changed since the scan or the
// worker refuses it.
func (w TimerWorker) fire(ctx context.Context, c Storage, j int, due string) (refused bool, err error) {
	_, key, ok := parseDue(c.Epoch(), due)
	if !ok {
		return false, connect.NewError(connect.CodeDataLoss, "invalid due index")
	}
	var timer Timer
	n, err := Get(ctx, c, j, key, &timer)
	if err != nil {
		return false, err
	}
	if timer.Schedule == nil || dueKey(timer.Epoch, key, timer.Schedule.Next) != due {
		return false, nil
	}
	targets, err := w.Targets(*timer.Schedule)
	if err != nil {
		return true, nil // Another release can have a use for the request.
	}
	sc := *timer.Schedule
	sc.Firing = true
	change := func(ctx context.Context, r v.ChangeTimerRequest_builder) (*v.ChangeTimerResponse, error) {
		r.SourceEpoch, r.Timer = c.Epoch(), NameMessage(sc.Timer)
		return c.ChangeTimer(ctx, r.Build())
	}
	f := v.TimerFiring_builder{OperationId: sc.Key, AttemptId: rand.Text()}
	for _, ref := range targets {
		f.Targets = append(f.Targets, v.StreamName_builder{Type: ref.Type, Id: ref.ID}.Build())
	}
	if strings.HasPrefix(key, timerFirings) {
		f.Version = uint64(n)
	}
	settle, settled := Settling(ctx)
	defer settled()
	claim := func(ctx context.Context) (*v.ChangeTimerResponse, error) {
		return change(ctx, v.ChangeTimerRequest_builder{Claim: f.Build()})
	}
	res, err := claim(settle)
	if connect.CodeOf(err) == connect.CodeUnavailable && w.Retries != nil {
		// The Cell may have given the attempt all the same. Give it back, because too
		// little of its lease can be left to run the command.
		back := proto.CloneOf(f.Build())
		w.Retries.Go(ctx, FiringLease, func(ctx context.Context) error {
			res, err := claim(ctx)
			if err != nil {
				return err
			}
			back.SetVersion(res.GetFiringVersion())
			back.SetRetryAt(timestamppb.Now())
			_, err = change(ctx, v.ChangeTimerRequest_builder{Settle: back})
			return err
		})
	}
	if connect.CodeOf(err) == connect.CodeAborted {
		return false, nil
	}
	if cellatomic.HasReason(err, cellatomic.ClosedReason) {
		return true, nil // It waits until the erasure of the stream ends.
	}
	if err != nil {
		return false, err
	}
	f.Version = res.GetFiringVersion()
	if ran := w.Run(sc); ran != RanDone {
		pause := ran.pause(sc.Attempts)
		f.LaterRelease = ran == RanElsewhere
		if ctx.Err() != nil {
			pause = 0 // The process stops, and another one can go on.
		}
		f.RetryAt = timestamppb.New(time.Now().Add(pause))
	}
	// The command can have ended long after the process was told to stop.
	settle, settled = Settling(ctx)
	defer settled()
	// Aborted: another worker took the firing after the lease of this one expired.
	end := func(ctx context.Context) error {
		_, err := change(ctx, v.ChangeTimerRequest_builder{Settle: f.Build()})
		return err
	}
	err = end(settle)
	if connect.CodeOf(err) == connect.CodeUnavailable && w.Retries != nil {
		w.Retries.Go(ctx, FiringLease, end)
	}
	if connect.CodeOf(err) == connect.CodeAborted {
		return false, nil
	}
	return false, err
}

// Overdue counts commands past the original due time, including commands
// currently leased or waiting for their next retry. It leaves out those from
// before a restore, which never run by themselves.
func Overdue(ctx context.Context, c Storage, j int, now time.Time) (int, error) {
	count := 0
	err := Walk(ctx, c, j, DueQueue(c.Epoch()), func(e *v.StateEntry) error {
		var entry dueEntry
		if err := Decode(e, &entry); err != nil {
			return err
		}
		if entry.Due <= now.UnixMicro() {
			count++
		}
		return nil
	})
	return count, err
}
