package main

import (
	"errors"
	"fmt"

	"github.com/mashiro/urdr/tools/fleet/internal/drive"
	"github.com/mashiro/urdr/tools/fleet/internal/spec"
)

// report is what the FoundationDB workload measured. Stages holds every
// stage the driver reported on, complete or not.
type report struct {
	Stages []drive.Stage
	// Failure says why the run does not count as a whole.
	Failure string `json:",omitempty"`
	Loss    bool   `json:"NodeLossReported"`
}

// verify reads the driver's log and reports what the stages of the
// workload lack: windows, receipts that match the answers, or a warm-up
// that spread the load over every storage process.
func verify(f *spec.FDB, log string) (report, error) {
	stages, err := drive.Parse(log)
	r := report{Stages: stages}
	if err != nil {
		return r, err
	}
	var problems []error
	for i, want := range f.Stages {
		// A failed stage does not keep the driver from the next new cluster.
		if i >= len(stages) || stages[i].Name != want.Name {
			return r, errors.Join(append(problems, fmt.Errorf("stage %s was not measured", want.Name))...)
		}
		s := stages[i]
		if e := s.Complete(want.Rates); e != nil {
			problems = append(problems, e)
			continue
		}
		if s.Gate == nil || !s.Gate.Settled {
			problems = append(problems, fmt.Errorf("stage %s was measured before its storage processes shared the load", s.Name))
		}
		var conflicts, winners int
		for _, w := range s.Windows {
			conflicts += w.Conflicts
			winners += w.OK
		}
		switch {
		case s.Audit == nil:
			problems = append(problems, fmt.Errorf("stage %s left its receipts unconfirmed", s.Name))
		case want.Claimants > 0 && (winners == 0 || s.Audit.ClaimValues != winners || s.Audit.Conflicts != conflicts), want.Claimants == 0 && (conflicts != 0 || s.Audit.ClaimValues != 0 || s.Audit.Conflicts != 0):
			problems = append(problems, fmt.Errorf("stage %s: claims differ from the measured windows", s.Name))
		case s.Audit.Unconfirmed != 0 || s.Audit.Lost != 0 || s.Audit.Invalid != 0 || s.Audit.Confirmed == 0:
			problems = append(problems, fmt.Errorf("stage %s: receipts differ from the answers: %+v", s.Name, *s.Audit))
		}
	}
	return r, errors.Join(problems...)
}
