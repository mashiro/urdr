package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

type advisor struct {
	Modified time.Time
	Data     map[string]struct {
		Linux map[string]struct {
			Risk *int `json:"r"`
		}
	} `json:"spot_advisor"`
}

func fetchAdvisor(ctx context.Context, out any) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://spot-bid-advisor.s3.amazonaws.com/spot-advisor-data.json", nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("advisor HTTP %d", resp.StatusCode)
	}
	a := out.(*advisor)
	if err = json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(a); err != nil {
		return err
	}
	a.Modified, err = http.ParseTime(resp.Header.Get("Last-Modified"))
	return err
}

func (c *candidate) interruptionBands(a advisor, types []string, err error) {
	c.Breakdown.Advisor = 5
	if err != nil {
		c.AdvisorStatus = err.Error()
		return
	}
	c.AdvisorModified = a.Modified
	c.AdvisorBands = map[string]string{}
	labels := []string{"<5%", "5-10%", "10-15%", "15-20%", ">20%"}
	worst := 0
	for _, typ := range types {
		risk := a.Data[c.Region].Linux[typ].Risk
		if risk == nil || *risk < 0 || *risk >= len(labels) {
			c.AdvisorStatus = "missing band"
			return
		}
		c.AdvisorBands[typ] = labels[*risk]
		worst = max(worst, *risk)
	}
	if age := c.Checked.Sub(a.Modified); age < 0 || age > 30*24*time.Hour {
		c.AdvisorStatus = "stale or invalid date"
		return
	}
	c.AdvisorStatus = "fresh"
	c.Breakdown.Advisor = 10 - 2.5*float64(worst)
}
