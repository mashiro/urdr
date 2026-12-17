package main

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/mashiro/urdr/tools/fleet/internal/placement"
)

var rates = []int{512, 640, 768, 896, 1024, 1280}

type cohort struct {
	OK, Errors, Late, Busy, Offered, P99US int
	Rate                                   float64
	Limited                                bool
}
type stage struct {
	Rate    int      `json:"rate"`
	Start   int64    `json:"start"`
	Warm    cohort   `json:"warm"`
	Measure cohort   `json:"measure"`
	Ten     []cohort `json:"ten"`
	Backlog struct {
		Complete, Growing bool
		Mean              []float64
		Count             []int
		Peak              int
	} `json:"backlog"`
	Drain   int64 `json:"drain"`
	Pass    bool  `json:"window_pass"`
	samples []placement.Status
}
type report struct {
	Stages    []stage `json:"stages"`
	Audit     string  `json:"audit"`
	Placement string  `json:"placement"`
	Loss      bool    `json:"node_loss_reported"`
}

func windows(log string) ([]stage, error) {
	var rows []stage
	var s stage
	var err error
	for _, line := range strings.Split(log, "\n") {
		key, value, _ := strings.Cut(line, " ")
		switch key {
		case "STAGE":
			if s.Rate != 0 || len(rows) >= len(rates) {
				return rows, fmt.Errorf("unexpected stage")
			}
			_, err = fmt.Sscan(value, &s.Rate, &s.Start)
			if s.Rate != rates[len(rows)] || s.Start <= 0 {
				return rows, fmt.Errorf("wrong stage order")
			}
		case "WARM":
			err = json.Unmarshal([]byte(value), &s.Warm)
		case "MEASURE":
			err = json.Unmarshal([]byte(value), &s.Measure)
		case "BACKLOG":
			err = json.Unmarshal([]byte(value), &s.Backlog)
		case "TEN":
			var c cohort
			err = json.Unmarshal([]byte(value), &c)
			s.Ten = append(s.Ten, c)
		case "STATUS":
			var snap placement.Status
			snap, err = placement.Parse(value)
			s.samples = append(s.samples, snap)
		case "DRAIN":
			if s.Rate == 0 || len(s.Ten) != 4 || s.Warm.Offered != 10*s.Rate || s.Measure.Offered != 40*s.Rate {
				return rows, fmt.Errorf("missing window data")
			}
			s.Drain, err = strconv.ParseInt(value, 10, 64)
			m := s.Measure
			s.Pass = !s.Warm.Limited && s.Warm.Errors == 0 && !m.Limited && m.Errors == 0 && m.Rate >= float64(s.Rate)*.99 && m.P99US < 1000000 && s.Backlog.Complete && !s.Backlog.Growing && s.Drain >= 0 && s.Drain <= 30000000000
			rows = append(rows, s)
			s = stage{}
		}
		if err != nil {
			return rows, err
		}
	}
	return rows, nil
}
func audit(rows []stage, log string) error {
	if len(rows) != len(rates) || strings.Contains(log, "audit mismatch") || strings.Contains(log, "--- FAIL:") {
		return fmt.Errorf("driver failed or incomplete")
	}
	confirmed, failed := 65536, 0
	for _, row := range rows {
		for _, c := range []cohort{row.Warm, row.Measure} {
			if c.OK+c.Errors+c.Late+c.Busy != c.Offered {
				return fmt.Errorf("offered count mismatch")
			}
			confirmed += c.OK
			failed += c.Errors
		}
	}
	// A settled sample during the last stage cannot replace the pre-SQL ACK.
	var proof []string
	for _, line := range strings.Split(log[strings.LastIndex(log, "\nDRAIN "):], "\n") {
		if strings.HasPrefix(line, "PROGRESS ") || strings.HasPrefix(line, "AUDITED ") || strings.HasPrefix(line, "DURABLE ") || strings.HasPrefix(line, "--- PASS:") {
			proof = append(proof, line)
		}
	}
	if len(proof) != 5 || !strings.HasPrefix(proof[2], "DURABLE ") || !strings.HasPrefix(proof[4], "--- PASS: TestCapacityRun") {
		return fmt.Errorf("missing final audit evidence")
	}
	var d struct{ Confirmed, Lost, Invalid, MissingAfterError, Unconfirmed *int }
	if json.Unmarshal([]byte(proof[2][8:]), &d) != nil || d.Confirmed == nil || d.Lost == nil || d.Invalid == nil || d.MissingAfterError == nil || d.Unconfirmed == nil || *d.Confirmed != confirmed || *d.Invalid != 0 || *d.Lost != 0 || *d.MissingAfterError+*d.Unconfirmed != failed {
		return fmt.Errorf("durable counts disagree")
	}
	n := confirmed + *d.Unconfirmed
	if proof[1] != fmt.Sprintf("AUDITED receipts %d units %d", n, n*2) {
		return fmt.Errorf("SQL receipts or units mismatch")
	}
	for _, line := range []string{proof[0], proof[3]} {
		var ms int64
		if _, err := fmt.Sscanf(line, "PROGRESS ms committed/acked/backlog %d", &ms); err != nil || line != fmt.Sprintf("PROGRESS ms committed/acked/backlog %d [%d %d 0] <nil>", ms, n, n) {
			return fmt.Errorf("unsettled final ACK")
		}
	}
	return nil
}
func verify(log, pre, cluster string, stop int64) (report, error) {
	r := report{Audit: "unconfirmed", Placement: "unconfirmed"}
	rows, err := windows(log)
	r.Stages = rows
	if err != nil {
		return r, err
	}
	if err = audit(rows, log); err != nil {
		if strings.Contains(log, "--- PASS:") || strings.Contains(log, "audit mismatch") || strings.Contains(log, "--- FAIL:") {
			r.Audit = "failed"
		}
		return r, err
	}
	r.Audit = "verified"
	base, err := placement.Parse(pre)
	if err != nil {
		return r, err
	}
	if err = base.Check(cluster); err != nil {
		return r, err
	}
	stamp := base.Timestamp
	if stamp < float64(stop-1500) || stamp >= float64(stop) {
		return r, fmt.Errorf("stale placement")
	}
	bounds, owners := 0, 0
	for _, line := range strings.Split(log, "\n") {
		key, v, _ := strings.Cut(line, " ")
		switch key {
		case "BOUNDARIES":
			n, e := strconv.Atoi(v)
			if e != nil || n < 2 {
				return r, fmt.Errorf("missing boundaries")
			}
			bounds++
		case "PLACEMENT":
			if err = base.Owners(v); err != nil {
				return r, err
			}
			owners++
		case "PLACEMENT_REJECTED":
			return r, fmt.Errorf("driver rejected placement")
		}
	}
	if bounds != 2 || owners != 2 {
		return r, fmt.Errorf("missing placement")
	}
	for _, s := range rows {
		if err = base.Window(s.samples, s.Start, &stamp); err != nil {
			return r, err
		}
	}
	r.Placement = "verified"
	return r, nil
}
