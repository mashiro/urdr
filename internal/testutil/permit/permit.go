// Package permit lets a test write to a Cell without an App.
package permit

import (
	"testing"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/emission"
)

// Follow makes decisions follow the emission contract of the Cell, as those of
// the App that declared it do.
func Follow(t testing.TB, c urdr.Cell, decisions ...*v.CommitDecisionRequest) {
	t.Helper()
	out, err := c.ReadEmission(t.Context(), &v.ReadEmissionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	permits := emission.Permits(out.GetSourceEpoch(), out.GetState(), out.GetContract())
	for _, d := range decisions {
		d.SetEmission(permits[d.GetStreamType()])
		for _, typ := range out.GetContract().GetTypes() {
			if typ.GetStreamType() != d.GetStreamType() {
				continue
			}
			for _, e := range d.GetEvents() {
				for _, k := range typ.GetCases() {
					if k.GetName() == e.GetEventCase() {
						e.SetEventNumber(k.GetNumber())
					}
				}
			}
		}
	}
}
