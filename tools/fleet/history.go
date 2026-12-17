package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"time"
)

type spotRecord struct {
	SpotInstanceRequestId, LaunchedAvailabilityZone string
	LaunchSpecification                             struct{ InstanceType string }
	Status                                          struct {
		Code       string
		UpdateTime time.Time
	}
}

// history retains only observed terminal outcomes. EC2 stops returning closed
// requests, so a later survey must not treat their disappearance as success.
func (c *candidate) history(dir string, live []spotRecord, types []string) error {
	path := filepath.Join(dir, c.Region+".json")
	records := map[string]spotRecord{}
	b, err := os.ReadFile(path)
	if err == nil {
		if err = json.Unmarshal(b, &records); err != nil {
			return err
		}
		if records == nil {
			return errors.New("empty Spot history")
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	dirty := false
	for _, r := range live {
		switch r.Status.Code {
		case "instance-terminated-by-user", "spot-instance-terminated-by-user", "instance-terminated-no-capacity", "instance-terminated-by-price", "instance-terminated-by-service":
		default:
			continue
		}
		if r.SpotInstanceRequestId == "" || r.Status.UpdateTime.IsZero() || r.LaunchSpecification.InstanceType == "" {
			return errors.New("incomplete Spot outcome")
		}
		if records[r.SpotInstanceRequestId] != r {
			records[r.SpotInstanceRequestId] = r
			dirty = true
		}
	}
	c.HistoryStatus = "unknown"
	for id, r := range records {
		if r.Status.UpdateTime.Before(c.Checked.Add(-30 * 24 * time.Hour)) {
			delete(records, id)
			dirty = true
			continue
		}
		if !slices.Contains(types, r.LaunchSpecification.InstanceType) {
			continue
		}
		z := c.Zones[r.LaunchedAvailabilityZone]
		switch r.Status.Code {
		case "instance-terminated-by-user", "spot-instance-terminated-by-user":
			c.UserTerminated++
			if z != nil {
				z.UserTerminated++
			}
		default:
			c.Interrupted++
			if z != nil {
				z.Interrupted++
			}
		}
		c.HistoryStatus = "observed"
	}
	if !dirty {
		return nil
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".spot-")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if err = errors.Join(json.NewEncoder(tmp).Encode(records), tmp.Close()); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
