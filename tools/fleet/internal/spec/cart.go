// Package spec defines the PostgreSQL cart workload shared by controller and agent.
package spec

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type Role struct {
	Count int
	Type  string
}
type Cart struct {
	DB, App, K6, Otelop Role
	Sample              float64
	Mode, VUs, Duration string
	CommandIDs          bool
}

func (c Cart) Validate() error {
	pattern := regexp.MustCompile(`^[cm][5-9](a|i|i-flex)?\.(large|[0-9]*xlarge)$`)
	for _, r := range []Role{c.DB, c.App, c.K6, c.Otelop} {
		if r.Count < 0 || r.Count > 1000 || !pattern.MatchString(r.Type) {
			return fmt.Errorf("invalid count or x86 instance type %v", r)
		}
	}
	if c.DB.Count != 1 || c.App.Count < 1 || c.K6.Count < 1 || c.Otelop.Count > 1 || c.Sample <= 0 || c.Sample > 1 || c.Mode != "cart" && c.Mode != "aggregate" && c.Mode != "await" {
		return fmt.Errorf("invalid roles, mode or sample ratio")
	}
	seen := map[int]bool{}
	for _, s := range strings.Split(c.VUs, ",") {
		v, err := strconv.Atoi(s)
		if err != nil || v <= 0 || seen[v] {
			return fmt.Errorf("invalid VUs")
		}
		seen[v] = true
	}
	if !regexp.MustCompile(`^[1-9][0-9]*[sm]$`).MatchString(c.Duration) || c.Seconds() <= 0 || c.Seconds() >= 52*60 {
		return fmt.Errorf("invalid duration or workload exceeds deadline")
	}
	return nil
}
func (c Cart) Seconds() int {
	d, err := time.ParseDuration(c.Duration)
	if err != nil {
		return 0
	}
	return (int(d/time.Second)+5)*len(strings.Split(c.VUs, ",")) - 5
}
func (c Cart) Types() []string {
	var result []string
	for _, r := range []Role{c.DB, c.App, c.K6, c.Otelop} {
		for range r.Count {
			result = append(result, r.Type)
		}
	}
	return result
}
func (c Cart) Name(i int) string {
	for j, r := range []Role{c.DB, c.App, c.K6, c.Otelop} {
		if i < r.Count {
			return fmt.Sprintf("%s-%d", []string{"db", "app", "k6", "otelop"}[j], i)
		}
		i -= r.Count
	}
	panic("invalid rank")
}
