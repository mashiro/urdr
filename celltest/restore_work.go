package celltest

import (
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/recovery"
)

// checkRestoredWorkGaps restores a backup that lacks an event, an Action and a
// decision which the ledger has. It does so twice with the same ledger.
func checkRestoredWorkGaps(t *testing.T, s Storage) {
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ledger := recovery.WorkDirectory(t.TempDir())
	id, err := ledger.Identity(ctx)
	must(err)
	group := func(ids ...string) *v.GroupContract {
		g := v.GroupContract_builder{WorkLedger: id}.Build()
		for _, id := range ids {
			g.SetHandlers(append(g.GetHandlers(), v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}, ProcessingId: id}.Build()))
		}
		return g
	}
	begin := func(w *writer, name, processingID, ledger string) *sending {
		t.Helper()
		g := group(processingID)
		g.SetWorkLedger(ledger)
		sub, err := w.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name, Contract: g}.Build())
		must(err)
		return &sending{name: name, contract: sub.GetContractId(), processingID: processingID}
	}

	w := restored{s, t}.open()
	source, epoch := w.PositionInfo().GetSource(), w.Epoch()
	pay := begin(w, "payments", "pay", id)
	audit := begin(w, "audit", "audit", "")
	w.commit(writes{"kept", 1})
	kept := w.records("kept")[0].GetPosition()
	pay.begin(t, w, kept)
	restore := s.Backup(t)
	w = restored{s, t}.open() // The copy can end older connections.
	w.next = 100
	w.commit(writes{"gone", 1})
	gone := w.records("gone")[0].GetPosition()

	record := func(name string, g *v.GroupContract, send *v.EffectSend, attempt uint64, d *v.Decision) recovery.ActionWork {
		t.Helper()
		work := recovery.ActionWork{Group: g, Ledger: id, Source: source, Subscriber: name, Contract: cellstate.ContractID(g), Key: cellstate.EffectKey(send),
			Effect: v.EffectRecord_builder{Send: send, Attempt: attempt, Decision: d}.Build()}
		must(ledger.RecordWork(ctx, work))
		return work
	}
	// The next release copied the last attempt and the decision first.
	next := group("pay", "notes")
	record("payments", group("pay"), pay.send, 1, nil)
	record("credits", next, pay.send, 2, nil)
	record("credits", next, pay.send, 2, decided(pay.send))
	pay.attempt = 2
	// Nobody knows the outcome for the event that the restore removes.
	lost := effectRequestOf("payments", "grant", gone, epoch, "pay").GetSend()
	record("payments", group("pay"), lost, 1, nil)
	// This Action started after the backup.
	points := effectRequestOf("points", "grant", kept, epoch, "points").GetSend()
	unregistered := record("points", group("points"), points, 1, nil)
	// This one was there, but began to record its work after the backup.
	audit.send = effectRequestOf("audit", "grant", kept, epoch, "audit").GetSend()
	record("audit", group("audit"), audit.send, 1, nil)
	record("audit", group("audit"), audit.send, 1, decided(audit.send))

	for round := range 2 {
		r := restored{restore(), t}
		db, epoch := r.recovery(), recovery.NewEpoch()
		must(db.Isolate(ctx, epoch))
		if round == 0 {
			wantCode(t, "restore unexplained work", recovery.RestoreWork(ctx, db, epoch, "op", ledger), connect.CodeFailedPrecondition)
			// review returns the findings by the processing ID.
			review := func() map[string]recovery.WorkFinding {
				t.Helper()
				open, err := recovery.ReviewWork(ctx, db, ledger)
				must(err)
				out := map[string]recovery.WorkFinding{}
				for _, f := range open {
					out[f.Work.Effect.GetSend().GetProcessingId()] = f
				}
				return out
			}
			open := review()
			if len(open) != 3 || open["pay"].Gap != recovery.WorkEventLost || !proto.Equal(open["pay"].Work.Effect.GetSend(), lost) ||
				open["points"].Gap != recovery.WorkUnregistered || open["audit"].Gap != recovery.WorkUnregistered {
				t.Fatalf("findings: %+v", open)
			}
			must(recovery.ReconcileWork(ctx, ledger, open["pay"], "ops", "case 1"))
			must(recovery.ReconcileWork(ctx, ledger, open["audit"], "ops", "case 1"))
			// The backup still has this event, so a later release would send again.
			wantCode(t, "a verdict about an open send", recovery.ReconcileWork(ctx, ledger, open["points"], "ops", "case 2"), connect.CodeFailedPrecondition)
			wantCode(t, "restore an open send", recovery.RestoreWork(ctx, db, epoch, "op", ledger), connect.CodeFailedPrecondition)
			unregistered.Effect = proto.CloneOf(unregistered.Effect)
			unregistered.Effect.SetDecision(decided(points))
			must(ledger.RecordWork(ctx, unregistered))
			wantCode(t, "a verdict from before the decision", recovery.ReconcileWork(ctx, ledger, open["points"], "ops", "case 2"), connect.CodeAborted)
			must(recovery.ReconcileWork(ctx, ledger, review()["points"], "ops", "case 2"))
			if left := review(); len(left) != 0 {
				t.Fatalf("findings after the verdicts: %+v", left)
			}
		}
		for range 2 {
			must(recovery.RestoreWork(ctx, db, epoch, "op", ledger))
		}
		report, err := db.Inspect(ctx)
		must(err)
		if got := report.Work[id]; got.Done != 4 || got.Count != 4 || got.Reconciled != 3 || len(report.Problems) != 0 {
			t.Fatalf("report %+v", report)
		}
		must(db.Resume(ctx, approve(report)))
		w := r.open()
		if open := openSends(t, w); len(open) != 0 {
			t.Errorf("open sends after the restore: %v", open)
		}
		// The backup did not have the send of audit, only the ledger.
		wantSent(t, w, pay.send)
		wantSent(t, w, audit.send)
		// No Action begins another attempt.
		w.resume("payments")
		pay.finish(t, w, decided(pay.send))
		w.resume("audit")
		audit.finish(t, w, decided(audit.send))
		late := begin(w, "points", "points", id)
		w.resume("points")
		late.send = points
		late.finish(t, w, decided(points))
	}
}
