package cellstate

import (
	"testing"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// An operator has resumed the Action after a restore, which lost the step.
func TestAnEventFromBeforeARestoreGoesOn(t *testing.T) {
	pos := store.Position{Source: "shop", Epoch: "old", Key: "1"}.String()
	step := v.RecordEffectRequest_builder{SourceEpoch: "new", Step: v.ActionStep_builder{Position: pos, ProcessingId: "send", Name: "choose"}.Build()}.Build()
	if got, _, err := RecordEffect(nil, step); err != nil || got.HasStepValue() {
		t.Errorf("a step without a record: %v, %v", got, err)
	}
	step.GetStep().SetValue([]byte("one"))
	if got, next, err := RecordEffect(nil, step); err != nil || next == nil || string(got.GetStepValue()) != "one" {
		t.Errorf("the result of the step: %v, %v", got, err)
	}
}
