package cellstate

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

// TimerLedgerKey is the entry that holds a TimerLedgerMark. Every shard has
// one, so that a change of a timer reads it in its own transaction.
const TimerLedgerKey = "evidence/timers"

// TimerLedgerMark names the ledger that has to know of every change of a timer
// before the Cell commits it.
type TimerLedgerMark struct {
	Ledger string `json:",omitempty"`
	// Dropped ledgers are never accepted again.
	Dropped []string `json:",omitempty"`
}

// timerNotes is what one change needs in the ledger.
type timerNotes struct {
	// ledger is the one of the caller, and empty without any.
	ledger string
	needed []*v.TimerNote
}

func (t *timerNotes) on() bool { return t.ledger != "" }

// check compares the ledger of the caller with the mark of the Cell.
func (t *timerNotes) check(e *v.StateEntry) error {
	if t == nil {
		return nil
	}
	var mark TimerLedgerMark
	if e.GetVersion() != 0 {
		if err := Decode(e, &mark); err != nil {
			return err
		}
	}
	switch {
	case t.ledger == mark.Ledger:
		return nil
	case mark.Ledger == "":
		return refused("the Cell does not know the timer ledger yet: run App.Migrate")
	case t.ledger == "":
		return refused("the Cell records its timers in the ledger %q: open it with urdr.RecordTimers", mark.Ledger)
	}
	return refused("the Cell records its timers in the ledger %q and not in %q", mark.Ledger, t.ledger)
}

func (t *timerNotes) need(note v.TimerNote_builder) {
	if t.on() {
		t.needed = append(t.needed, note.Build())
	}
}

// reserve notes a new operation, and returns the ledger that has it.
func (t *timerNotes) reserve(operation, epoch, origin string) string {
	t.need(v.TimerNote_builder{Kind: v.TimerNote_KIND_RESERVED, OperationId: operation, Epoch: epoch, Origin: origin})
	return t.ledger
}

// replace notes that an operation of an earlier epoch goes on as another one.
func (t *timerNotes) replace(operation, epoch, origin, successor, now string) {
	t.reserve(successor, now, origin)
	t.need(v.TimerNote_builder{Kind: v.TimerNote_KIND_REBOOKED, OperationId: operation, Epoch: epoch, Origin: origin, Successor: successor})
}

func (t *timerNotes) missing(recorded []*v.TimerNote) []*v.TimerNote {
	return slices.DeleteFunc(t.needed, func(note *v.TimerNote) bool {
		return slices.ContainsFunc(recorded, func(r *v.TimerNote) bool { return proto.Equal(note, r) })
	})
}

// known makes sure that the ledger has the operation of a schedule from before
// the Cell had this one.
func (tx TimerTx) known(t Timer, origin string) string {
	if t.Ledger == tx.notes.ledger {
		return t.Ledger
	}
	return tx.notes.reserve(t.Schedule.Key, t.Epoch, origin)
}

// canceled notes that the operation of a schedule ends.
func (tx TimerTx) canceled(t Timer, origin string) {
	tx.known(t, origin)
	tx.notes.need(v.TimerNote_builder{Kind: v.TimerNote_KIND_CANCELED, OperationId: t.Schedule.Key, Epoch: t.Epoch, Origin: origin})
}

// origin is what the operation of the state was made from.
func (s timerState) origin() string {
	switch {
	case s.booking.value.Reservation != "":
		return s.booking.value.Reservation
	case s.firing.found():
		return s.firing.value.Position
	}
	return s.name.value.Position
}

// Recorder keeps the evidence about the timers of a Cell in a ledger.
type Recorder struct {
	Source string
	Ledger recovery.TimerLedger
}

func timerRecord(source, epoch, operation string, n store.TimerName, origin string) recovery.TimerRecord {
	return recovery.TimerRecord{Source: source, Epoch: epoch, Operation: operation, Kind: string(n.Kind), Owner: n.Owner, Command: n.Command, Name: n.ID, Origin: origin}
}

// unavailable tells a caller that the ledger, and not the Cell, failed.
func unavailable(err error) error {
	if err == nil || connect.CodeOf(err) != connect.CodeUnknown {
		return err
	}
	return connect.NewError(connect.CodeUnavailable, "the timer ledger failed").WithCause(err)
}

// Enroll makes every shard of the Cell require the ledger.
func (r Recorder) Enroll(ctx context.Context, c Storage) error {
	ledger, err := r.Ledger.Identity(ctx)
	if err != nil {
		return unavailable(err)
	}
	for j := range c.Shards() {
		for {
			var mark TimerLedgerMark
			n, err := Get(ctx, c, j, TimerLedgerKey, &mark)
			if err != nil {
				return err
			}
			if mark.Ledger == ledger {
				break
			}
			if mark.Ledger != "" {
				return refused("the Cell records its timers in the ledger %q and not in %q", mark.Ledger, ledger)
			}
			if slices.Contains(mark.Dropped, ledger) {
				return refused("the timer ledger %q was dropped in a recovery: use a new one", ledger)
			}
			mark.Ledger = ledger
			err = Apply(ctx, c, j, Put(TimerLedgerKey, mark, n))
			if err == nil {
				break
			}
			if connect.CodeOf(err) != connect.CodeAborted {
				return err
			}
		}
	}
	return nil
}

// ChangeTimer makes one change. The Cell asks for the evidence that it needs and
// commits the change after the ledger has it. A crash between the two leaves
// evidence of something that may not have happened, which stops a rebooking and
// nothing else.
func (r Recorder) ChangeTimer(ctx context.Context, c Storage, change *v.ChangeTimerRequest) (*v.ChangeTimerResponse, error) {
	ledger, err := r.Ledger.Identity(ctx)
	if err != nil {
		return nil, unavailable(err)
	}
	change = proto.CloneOf(change)
	evidence := v.TimerEvidence_builder{Ledger: ledger}.Build()
	change.SetEvidence(evidence)
	if err := r.decided(ctx, change); err != nil {
		return nil, err
	}
	for {
		out, err := c.ChangeTimer(ctx, change)
		if err != nil {
			return nil, err
		}
		if len(out.GetMissing()) == 0 {
			return out, r.committed(ctx, change, out)
		}
		if err := r.write(ctx, change, out.GetMissing()); err != nil {
			return nil, err
		}
		evidence.SetRecorded(append(evidence.GetRecorded(), out.GetMissing()...))
	}
}

// decided records that a command ended, before the Cell forgets the firing.
func (r Recorder) decided(ctx context.Context, change *v.ChangeTimerRequest) error {
	fact := recovery.TimerFact{Step: recovery.TimerDecided}
	if f := change.GetSettle(); f != nil && !f.HasRetryAt() {
		return r.fact(ctx, f.GetOperationId(), fact)
	}
	if d := change.GetDecide(); d.GetKind() == v.TimerDecision_KIND_LINK {
		err := r.fact(ctx, d.GetOperationId(), fact)
		if connect.CodeOf(err) != connect.CodeFailedPrecondition {
			return err
		}
		// The command was scheduled before the Cell had this ledger.
	}
	return nil
}

func (r Recorder) fact(ctx context.Context, operation string, f recovery.TimerFact) error {
	return unavailable(r.Ledger.RecordTimer(ctx, r.Source, operation, f))
}

func (r Recorder) write(ctx context.Context, change *v.ChangeTimerRequest, notes []*v.TimerNote) error {
	n := nameOf(change.GetTimer())
	// Judge a rebooking before anything is written for it.
	last := map[string]string{}
	for _, note := range notes {
		if note.GetKind() != v.TimerNote_KIND_REBOOKED {
			continue
		}
		f, err := r.unfired(ctx, note.GetOperationId())
		if err != nil {
			return err
		}
		if f.TimerRecord != timerRecord(r.Source, note.GetEpoch(), note.GetOperationId(), n, note.GetOrigin()) {
			return connect.NewError(connect.CodeDataLoss, "the ledger has another command under the key")
		}
		last[note.GetOperationId()] = f.Last
	}
	for _, note := range notes {
		var err error
		switch note.GetKind() {
		case v.TimerNote_KIND_RESERVED:
			err = unavailable(r.Ledger.ReserveTimer(ctx, timerRecord(r.Source, note.GetEpoch(), note.GetOperationId(), n, note.GetOrigin())))
		case v.TimerNote_KIND_CANCELED:
			err = r.cancel(ctx, note, change.GetSourceEpoch())
		case v.TimerNote_KIND_REBOOKED:
			// An earlier call may have come this far.
			if from := last[note.GetOperationId()]; from != note.GetSuccessor() {
				err = r.fact(ctx, from, recovery.TimerFact{Step: recovery.TimerRebooked, Successor: note.GetSuccessor()})
			}
			if err == nil {
				// A cancellation in the former storage looks for the rebooking after
				// it is written, and this looks for the cancellation. One sees the other.
				_, err = r.unfired(ctx, note.GetOperationId())
			}
		case v.TimerNote_KIND_UNSPECIFIED:
			err = connect.NewError(connect.CodeUnimplemented, "the Cell needs evidence that this release does not know")
		}
		if connect.CodeOf(err) == connect.CodeAlreadyExists {
			return refused("the ledger contradicts the change of the timer: %v", err)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// cancel records a cancellation. A storage from before a restore can still be
// open. It must not confirm one of a command that already goes on elsewhere.
func (r Recorder) cancel(ctx context.Context, note *v.TimerNote, epoch string) error {
	elsewhere := func() error {
		h, err := r.Ledger.Timer(ctx, r.Source, note.GetOperationId())
		if err != nil {
			return unavailable(err)
		}
		if note.GetEpoch() == epoch && h != nil && h.Successor != "" {
			return refused("the command goes on under the key %q in a later epoch: cancel it there", h.Successor)
		}
		return nil
	}
	// The first look only avoids a cancellation that nobody confirms. The second
	// one finds a rebooking that did not see it.
	if err := elsewhere(); err != nil {
		return err
	}
	if err := r.fact(ctx, note.GetOperationId(), recovery.TimerFact{Step: recovery.TimerCanceled}); err != nil {
		return err
	}
	return elsewhere()
}

// unfired returns the evidence that an operation can be rebooked.
func (r Recorder) unfired(ctx context.Context, operation string) (recovery.TimerFinding, error) {
	f, err := recovery.JudgeTimer(ctx, r.Ledger, r.Source, operation)
	if err != nil {
		return f, unavailable(err)
	}
	if f.Verdict == recovery.VerdictUnfired {
		return f, nil
	}
	if f.Verdict == recovery.VerdictConflict {
		return f, connect.Errorf(connect.CodeDataLoss, "cannot rebook %q: %s", operation, f.Detail)
	}
	return f, refused("cannot rebook %q: %s", operation, f.Detail)
}

// committed records what follows a change. The caller of a claim must not run
// the command before this returns.
func (r Recorder) committed(ctx context.Context, change *v.ChangeTimerRequest, out *v.ChangeTimerResponse) error {
	if f := change.GetClaim(); f != nil {
		err := r.fact(ctx, f.GetOperationId(), recovery.TimerFact{Step: recovery.TimerFired})
		if connect.CodeOf(err) == connect.CodeAlreadyExists {
			return connect.NewError(connect.CodeAborted, "the operation goes on under another ID in a later epoch")
		}
		return err
	}
	t, b := change.GetReserve(), out.GetBooking()
	if t == nil || b.GetState() != v.TimerBooking_STATE_SCHEDULED || b.GetHeld() {
		return nil
	}
	request, err := proto.MarshalOptions{Deterministic: true}.Marshal(t.GetSchedule())
	if err != nil {
		return err
	}
	operation := ReservationOperation(r.Source, t.GetEpoch(), change.GetTimer(), t.GetReservationId())
	err = r.fact(ctx, operation, recovery.TimerFact{Step: recovery.TimerBooked, Request: request})
	if connect.CodeOf(err) == connect.CodeAlreadyExists {
		return nil // An earlier call recorded the same request with its own trace.
	}
	return err
}

// RebookLost carries over a direct reservation that the Cell does not have any
// more, and returns the key of the new operation.
func (r Recorder) RebookLost(ctx context.Context, c Storage, key, actor, evidence string) (string, error) {
	f, err := recovery.JudgeTimer(ctx, r.Ledger, r.Source, key)
	if err != nil {
		return "", unavailable(err)
	}
	if f.Verdict == recovery.VerdictMissing {
		return "", store.ErrNotScheduled
	}
	if f, err = r.unfired(ctx, key); err != nil {
		return "", err
	}
	if f.Kind != string(store.TimerDirect) {
		return "", refused("cannot rebook %q: the restored Cell does not have it, and only its event can schedule it", key)
	}
	if f.Request == nil {
		return "", refused("cannot rebook %q: nothing tells whether the Cell accepted the reservation before the restore", key)
	}
	schedule := &v.ScheduledRequest{}
	if err := proto.Unmarshal(f.Request, schedule); err != nil {
		return "", connect.NewError(connect.CodeDataLoss, "the ledger has a damaged request").WithCause(err)
	}
	out, err := r.ChangeTimer(ctx, c, v.ChangeTimerRequest_builder{
		SourceEpoch: c.Epoch(), Timer: NameMessage(store.TimerName{Kind: store.TimerDirect, Command: f.Command, ID: f.Name}),
		Decide: v.TimerDecision_builder{
			Kind: v.TimerDecision_KIND_REBOOK, OperationId: key, Actor: actor, Evidence: evidence,
			Lost: v.TimerReservation_builder{Epoch: f.Epoch, ReservationId: f.Origin, Schedule: schedule}.Build(),
		}.Build(),
	}.Build())
	return out.GetOperationId(), err
}

// Review compares the timers of an open Cell with the ledger.
func (r Recorder) Review(ctx context.Context, c Storage) ([]recovery.TimerFinding, error) {
	cell := recovery.Report{Source: r.Source, Epoch: c.Epoch()}
	_, findings, err := recovery.CompareTimers(ctx, r.Ledger, cell, func(visit func(recovery.CellTimer) error) error {
		for j := range c.Shards() {
			scan := TimerScan{Source: r.Source, Visit: visit}
			if err := Walk(ctx, c, j, TimerPrefix, scan.Entry); err != nil {
				return err
			}
		}
		return nil
	})
	return findings, unavailable(err)
}

// TimerScan decodes the timers of one shard for a review. The entries under
// TimerPrefix have to come in the order of their keys.
type TimerScan struct {
	Source string
	Visit  func(recovery.CellTimer) error
	// reserved has the IDs of the reservations that are still open.
	reserved map[string]string
}

var endedStates = map[v.TimerBooking_State]string{
	v.TimerBooking_STATE_CANCELED: "canceled",
	v.TimerBooking_STATE_FIRED:    "fired",
	v.TimerBooking_STATE_GIVEN_UP: "given_up",
	v.TimerBooking_STATE_REBOOKED: "rebooked",
}

// Entry visits what one entry says. Bookings come before what they are about.
func (s *TimerScan) Entry(e *v.StateEntry) error {
	key := e.GetKey()
	if operation, ok := strings.CutPrefix(key, timerBookings); ok {
		var b Booking
		if err := Decode(e, &b); err != nil {
			return err
		}
		if state := endedStates[b.State]; state != "" {
			return s.Visit(recovery.CellTimer{TimerRecord: recovery.TimerRecord{Source: s.Source, Operation: operation}, State: state, Successor: b.Successor, Ledger: b.Ledger})
		}
		if s.reserved == nil {
			s.reserved = map[string]string{}
		}
		s.reserved[operation] = b.Reservation
		return nil
	}
	state := "firing"
	if _, ok := strings.CutPrefix(key, timerNames); ok {
		state = "waiting"
	} else if _, ok := strings.CutPrefix(key, timerFirings); !ok {
		return connect.NewError(connect.CodeDataLoss, fmt.Sprintf("unknown timer entry %q", key))
	}
	var t Timer
	if err := Decode(e, &t); err != nil || t.Schedule == nil {
		return err
	}
	origin := t.Position
	if t.Schedule.Timer.Kind == store.TimerDirect {
		origin = s.reserved[t.Schedule.Key]
	}
	return s.Visit(recovery.CellTimer{TimerRecord: timerRecord(s.Source, t.Epoch, t.Schedule.Key, t.Schedule.Timer, origin), State: state, Ledger: t.Ledger})
}

// ReadTimerLedger returns the ledger that the shards require. Enroll can have
// been interrupted before it reached all of them.
func ReadTimerLedger(marks []*v.StateEntry) (string, error) {
	ledger := ""
	for _, e := range marks {
		if e.GetVersion() == 0 {
			continue
		}
		var mark TimerLedgerMark
		if err := Decode(e, &mark); err != nil {
			return "", err
		}
		if mark.Ledger != "" && ledger != "" && mark.Ledger != ledger {
			return "", connect.NewError(connect.CodeDataLoss, "the shards name different timer ledgers")
		}
		ledger = max(ledger, mark.Ledger)
	}
	return ledger, nil
}

// DropTimerLedger releases a shard from its ledger, for good. It returns nil
// without one.
func DropTimerLedger(e *v.StateEntry) (*v.StateChange, error) {
	var mark TimerLedgerMark
	if e.GetVersion() == 0 {
		return nil, nil
	}
	if err := Decode(e, &mark); err != nil || mark.Ledger == "" {
		return nil, err
	}
	mark = TimerLedgerMark{Dropped: append(mark.Dropped, mark.Ledger)}
	return Put(TimerLedgerKey, mark, int64(e.GetVersion())), nil
}
