package ops

import (
	"context"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/recovery"
)

// RecordTimers returns the Cell with evidence of its scheduled commands in the
// ledger, which has to be outside of every backup of the Cell. After a restore
// the evidence tells which commands can be rebooked: the Cell forgot what fired
// or was canceled since the backup. Without a ledger they can only be canceled.
//
// App.Migrate tells the Cell about the ledger. From then on the Cell refuses to
// schedule, cancel or fire a command without it, so pass the same ledger
// wherever the Cell is opened, including admin.Standalone. No command is
// scheduled or fired while the ledger is unavailable.
func RecordTimers(c urdr.Cell, ledger recovery.TimerLedger) urdr.Cell {
	if c == nil || ledger == nil {
		panic("ops: RecordTimers needs a Cell and a ledger")
	}
	if _, ok := c.(*recordedCell); ok {
		panic("ops: the Cell already has a ledger of its timers")
	}
	return &recordedCell{Cell: c, recorder: cellstate.Recorder{Source: c.PositionInfo().GetSource(), Ledger: ledger}}
}

type recordedCell struct {
	urdr.Cell
	recorder cellstate.Recorder
}

func (c *recordedCell) Migrate(ctx context.Context) error {
	if err := c.Cell.Migrate(ctx); err != nil {
		return err
	}
	return c.recorder.Enroll(ctx, c.Cell)
}

func (c *recordedCell) ChangeTimer(ctx context.Context, r *v.ChangeTimerRequest) (*v.ChangeTimerResponse, error) {
	return c.recorder.ChangeTimer(ctx, c.Cell, r)
}

// TimerLedger serves the admin service.
func (c *recordedCell) TimerLedger(ctx context.Context) (string, error) {
	return c.recorder.Ledger.Identity(ctx)
}

// RebookLost serves the admin service.
func (c *recordedCell) RebookLost(ctx context.Context, key, actor, evidence string) (string, error) {
	return c.recorder.RebookLost(ctx, c.Cell, key, actor, evidence)
}

// ReviewTimers serves the admin service.
func (c *recordedCell) ReviewTimers(ctx context.Context) ([]recovery.TimerFinding, error) {
	return c.recorder.Review(ctx, c.Cell)
}
