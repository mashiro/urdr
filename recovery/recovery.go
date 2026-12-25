// Package recovery isolates the storage of a Cell after a restore from a
// backup, reports what it holds and opens it again.
//
// A restored database looks like the original at an earlier time. If an
// application simply opens it, a new event can take the ID of one that the
// restore removed, and an old token, cursor or grant can apply to an event it
// never named. The steps here prevent that:
//
//  1. Stop every process of the application and revoke its database access.
//     Restore the backup.
//  2. Isolate ends the epoch of the backup and names a new one. It fences every
//     Cell that was opened before, revokes the grants and pauses the
//     subscribers. No Cell opens until Resume, and a subscriber that the backup
//     does not have starts paused too.
//  3. Reconcile erases again what an ErasureLedger says was erased after the
//     backup. A storage whose application writes no ledger does not need it.
//  4. Inspect checks the storage. It also lists the questions that the storage
//     cannot answer, such as which events were sent to other systems.
//  5. Resume opens the storage, with an answer to each of those questions. The
//     subscribers stay paused, and an operator resumes them one by one.
//
// Nothing here resumes by itself.
package recovery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"slices"
	"strings"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/store"
)

// Storage gives an operator access to the storage of one Cell. It works while
// no Cell can open the storage. Its calls are safe to repeat after a lost
// answer. A registry write can survive a failed storage transaction. If the
// name was consumed without the corresponding change, isolate in a new epoch.
type Storage interface {
	io.Closer
	// Isolate ends the current epoch at the last event of each shard and starts
	// the given one, which comes from NewEpoch. It keeps the source and the IDs
	// of the events. A call with the same epoch completes an earlier one.
	Isolate(ctx context.Context, epoch string) error
	// Reconcile takes in what the ledger knows and the backup does not. It erases
	// the streams whose erasure was decided, and releases those whose erasure was
	// aborted. An operation that was only prepared can have ended either way after
	// the backup, unless the storage still has its decision. Inspect then reports
	// it as a problem: find out how it ended, or decide it now, because nothing
	// was erased yet. Record that with ErasureLedger.FinishErasure, and call
	// Reconcile again. It refuses a storage that is not isolated and a ledger that
	// lacks a decision of the storage.
	Reconcile(ctx context.Context, ledger ErasureLedger) error
	// Inspect reads the whole storage. It refuses one that is not isolated.
	Inspect(ctx context.Context) (*Report, error)
	// Timers visits what an isolated storage holds about scheduled commands, for
	// ReviewTimers.
	Timers(ctx context.Context, visit func(CellTimer) error) error
	// CheckWork finds out whether the isolated storage has a place for an entry
	// of a WorkLedger, and changes nothing. The gap is empty if it has one.
	CheckWork(context.Context, ActionWork) (WorkGap, error)
	// RestorePage applies one page prepared by RestoreWork during isolation.
	RestorePage(context.Context, WorkPage) error
	// Resume lets Cells open the storage again. It inspects the storage once
	// more and refuses an approval of another report.
	Resume(ctx context.Context, a Approval) error
}

// NewEpoch returns a name for the history after a restore. Write it down
// outside the restored storage before Isolate, to repeat the call with the same
// value. Use the same external EpochRegistry on every recovery host so that
// a backup cannot reuse a later name. Give the application's own
// databases the same epoch.
func NewEpoch() string { return store.NewEpoch() }

// Report is what Inspect found.
type Report struct {
	Source string
	// Epoch is the one that Isolate started. Previous ended with the restore.
	Epoch, Previous string
	// Events counts the positions that the log kept, deleted events included.
	Events uint64
	// Subscribers are all paused. They are the names that have progress in the
	// storage or were ever paused or resumed there.
	Subscribers []string
	// Schedules counts the scheduled commands of earlier epochs. They never
	// run. Cancel or rebook them.
	Schedules int
	// TimerLedger is the ledger that has the evidence about them, if the Cell
	// has one. Resume then needs a review of it.
	TimerLedger string `json:",omitempty"`
	// Work lists the ledgers of registered Actions and the progress of recovery.
	Work map[string]WorkReview `json:",omitempty"`
	// Problems stop Resume. Repair the storage or restore another backup.
	Problems []Problem
	// Questions need an answer from outside the storage.
	Questions []Question
}

// Problem is a contradiction in the storage.
type Problem struct{ Check, Detail string }

// Question names a fact that the restored storage cannot prove.
type Question string

const (
	// Deletions: every stream that was deleted after the backup is in the ledger
	// that Reconcile took in. Any other one can be read again as soon as the
	// storage is open. To delete it before, add it to a ledger, prepared and
	// decided, and call Reconcile.
	Deletions Question = "deletions"
	// Decisions: the skips, pauses and other operator decisions made after the
	// backup are made again, or are no longer needed.
	Decisions Question = "decisions"
	// Sends: what was sent to other systems after the backup is known, also
	// for the events that the restore removed.
	Sends Question = "sends"
	// Schedules: it is known which schedules made or run after the backup
	// still matter.
	Schedules Question = "schedules"
	// ReadModels: every read model and other database of the application was
	// restored to the same time, or is rebuilt.
	ReadModels Question = "read-models"
)

// Questions returns the questions that every restore leaves open.
func Questions() []Question { return []Question{Deletions, Decisions, Sends, Schedules, ReadModels} }

// Digest identifies the contents of the report.
func (r *Report) Digest() string {
	raw, err := json.Marshal(r)
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// Approval is an operator's decision to open the storage.
type Approval struct {
	// Epoch and Digest are those of the report that the operator read.
	Epoch, Digest string
	// Operator says who decided.
	Operator string
	// Evidence answers each question of the report, for example with the
	// address of the reconciliation record. The storage keeps the answers, and
	// nothing checks them.
	Evidence map[Question]string
	// Timers is the result of ReviewTimers. It is needed when the report names
	// a ledger.
	Timers *TimerReview `json:",omitempty"`
	// DropTimerLedger opens the storage without the ledger that the report
	// names, because it is lost or contradicts the Cell. The Cell never accepts
	// that ledger again, and nothing scheduled before can be rebooked.
	DropTimerLedger bool `json:",omitempty"`
}

// Check reports why the approval does not open the storage of the report.
func (a Approval) Check(r *Report) error {
	refuse := func(format string, args ...any) error {
		return connect.Errorf(connect.CodeFailedPrecondition, "recovery: "+format, args...)
	}
	if a.Epoch != r.Epoch {
		return refuse("the approval is for another epoch")
	}
	if len(r.Problems) > 0 {
		p := r.Problems[0]
		return refuse("the storage has %d problems, first %s: %s", len(r.Problems), p.Check, p.Detail)
	}
	if a.Digest != r.Digest() {
		return refuse("the storage does not match the approved report: inspect it again")
	}
	if strings.TrimSpace(a.Operator) == "" {
		return refuse("the approval does not name its operator")
	}
	for _, q := range r.Questions {
		if strings.TrimSpace(a.Evidence[q]) == "" {
			return refuse("the approval has no evidence about %s", q)
		}
	}
	for id, work := range r.Work {
		if work.Operation == "" || work.Done != work.Count {
			return refuse("restore the Action work in ledger %q first", id)
		}
	}
	switch {
	case a.DropTimerLedger:
		if r.TimerLedger == "" || a.Timers != nil {
			return refuse("only a ledger that the storage names and nobody reviewed can be dropped")
		}
	case a.Timers == nil:
		if r.TimerLedger != "" {
			return refuse("the timers are recorded in the ledger %q: compare it with ReviewTimers", r.TimerLedger)
		}
	case a.Timers.Epoch != r.Epoch || r.TimerLedger != "" && a.Timers.Ledger != r.TimerLedger:
		return refuse("the review of the timers is for another epoch or ledger")
	case a.Timers.Conflicts > 0:
		return refuse("%d scheduled commands contradict the ledger %q: repair the ledger, or drop it", a.Timers.Conflicts, a.Timers.Ledger)
	}
	for q := range a.Evidence {
		if !slices.Contains(r.Questions, q) {
			return refuse("the report does not ask about %q", q)
		}
	}
	return nil
}
