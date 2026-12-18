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
		if i >= len(stages) || stages[i].Name != want.Name {
			problems = append(problems, fmt.Errorf("stage %s was not measured", want.Name))
			break
		}
		s := stages[i]
		if e := s.Complete(want.Rates); e != nil {
			problems = append(problems, e)
			continue
		}
		if s.Gate == nil || !s.Gate.Settled {
			problems = append(problems, fmt.Errorf("stage %s was measured before its storage processes shared the load", s.Name))
		}
		if s.Audit == nil || s.Audit.Lost != 0 || s.Audit.Invalid != 0 || s.Audit.Confirmed != s.Carts {
			problems = append(problems, fmt.Errorf("stage %s left its receipts unconfirmed", s.Name))
		}
	}
	return r, errors.Join(problems...)
}
