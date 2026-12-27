package ops

import (
	"context"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/recovery"
)

// RecordSkips keeps operator and automatic skips of an Action outside the Cell
// backup. Register the same ledger on every owner of these processing IDs. The
// contract holds its identity, so the Cell refuses another one.
func RecordSkips(ctx context.Context, action *urdr.Action, ledger recovery.ActionSkipLedger) error {
	return operations(action).RecordSkips(ctx, ledger)
}
