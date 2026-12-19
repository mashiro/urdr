package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mashiro/urdr/tools/fleet/internal/spec"
)

type zone struct {
	ID, Subnet                  string
	FreeIPv4                    int
	Prices                      map[string]float64
	Hourly                      float64
	Score                       int
	Interrupted, UserTerminated int
	Excluded                    string `json:",omitempty"`
}
type points struct{ Price, Placement, History, Advisor, Diversity float64 }
type candidate struct {
	pool
	Checked                                  time.Time
	Machines                                 []string
	Configured                               bool
	Zones                                    map[string]*zone
	RequiredVCPU, UsedVCPU, QuotaVCPU        int
	SpotHourlyUSD, BudgetHours, EstimatedUSD float64
	Interrupted, UserTerminated              int
	AdvisorModified                          time.Time
	AdvisorBands                             map[string]string
	HistoryStatus, AdvisorStatus             string
	ScoreError, Excluded                     string `json:",omitempty"`
	Breakdown                                points
	Score                                    float64
}

// survey asks for scores separately per region because a cross-region request
// returns only the top pools. Only configured subnets may reach CreateFleet.
func survey(ctx context.Context, call api, pools []pool, layout spec.Layout, now time.Time) ([]candidate, error) {
	machines := layout.Types()
	var enabled struct{ Regions []struct{ RegionName string } }
	if err := call(ctx, "", "ec2", "describe-regions", object{}, &enabled); err != nil {
		return nil, err
	}
	if len(enabled.Regions) == 0 {
		return nil, errors.New("no enabled regions")
	}
	var identity struct{ Account string }
	if err := call(ctx, "", "sts", "get-caller-identity", object{}, &identity); err != nil {
		return nil, err
	}
	if identity.Account == "" {
		return nil, errors.New("missing AWS account")
	}
	base, err := dataDir()
	if err != nil {
		return nil, err
	}
	dir := filepath.Join(base, "spot-history", identity.Account)
	var a advisor
	advisorErr := call(ctx, "", "public", "advisor", object{}, &a)
	configured := map[string]pool{}
	for _, p := range pools {
		configured[p.Region] = p
	}
	results := make([]candidate, len(enabled.Regions))
	var wg sync.WaitGroup
	sem := make(chan struct{}, 4)
	for i, reg := range enabled.Regions {
		p, ok := configured[reg.RegionName]
		p.Region, p.Types = reg.RegionName, machines
		sem <- struct{}{}
		wg.Go(func() {
			defer func() { <-sem }()
			c := candidate{pool: p, Configured: ok, Checked: now.UTC(), Machines: p.types(), Zones: map[string]*zone{}, BudgetHours: layout.Limit().Hours()}
			c.Subnets = nil
			unique := slices.Clone(c.Machines)
			slices.Sort(unique)
			unique = slices.Compact(unique)
			c.interruptionBands(a, unique, advisorErr)
			if err := c.scan(ctx, call, dir, p.Subnets, unique); err != nil {
				c.Excluded = err.Error()
				c.Breakdown = points{}
			}
			results[i] = c
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rank(results)
	return results, nil
}

func (c *candidate) scan(ctx context.Context, call api, dir string, subnets, types []string) error {
	ec2 := func(action string, in object, out any) error { return call(ctx, c.Region, "ec2", action, in, out) }
	var az struct {
		AvailabilityZones []struct{ ZoneName, ZoneId string }
	}
	if err := ec2("describe-availability-zones", object{"Filters": []object{{"Name": "state", "Values": []string{"available"}}, {"Name": "zone-type", "Values": []string{"availability-zone"}}}}, &az); err != nil {
		return err
	}
	for _, s := range az.AvailabilityZones {
		c.Zones[s.ZoneName] = &zone{ID: s.ZoneId, Prices: map[string]float64{}}
	}
	var network struct {
		Subnets []struct {
			SubnetId, AvailabilityZone, State, VpcId string
			AvailableIpAddressCount                  int
			DefaultForAz, MapPublicIpOnLaunch        bool
		}
	}
	in := object{}
	if c.Configured {
		in["SubnetIds"] = subnets
	}
	if err := ec2("describe-subnets", in, &network); err != nil {
		return err
	}
	for _, s := range network.Subnets {
		z := c.Zones[s.AvailabilityZone]
		if z == nil || s.State != "available" {
			continue
		}
		if c.Configured {
			if !slices.Contains(subnets, s.SubnetId) || c.Vpc != "" && c.Vpc != s.VpcId {
				continue
			}
		} else if !s.DefaultForAz || !s.MapPublicIpOnLaunch {
			continue
		}
		if z.Subnet != "" {
			return errors.New("use one subnet per zone")
		}
		z.Subnet, z.FreeIPv4 = s.SubnetId, s.AvailableIpAddressCount
	}
	var offers struct {
		InstanceTypeOfferings []struct{ Location, InstanceType string }
	}
	if err := ec2("describe-instance-type-offerings", object{"LocationType": "availability-zone", "Filters": []object{{"Name": "instance-type", "Values": types}}}, &offers); err != nil {
		return err
	}
	type quote struct {
		AvailabilityZone, InstanceType, SpotPrice string
		Timestamp                                 time.Time
	}
	var prices struct{ SpotPriceHistory []quote }
	if err := ec2("describe-spot-price-history", object{"InstanceTypes": types, "ProductDescriptions": []string{"Linux/UNIX"}, "StartTime": c.Checked.Format(time.RFC3339)}, &prices); err != nil {
		return err
	}
	slices.SortFunc(prices.SpotPriceHistory, func(a, b quote) int {
		return b.Timestamp.Compare(a.Timestamp)
	})
	for _, row := range prices.SpotPriceHistory {
		z := c.Zones[row.AvailabilityZone]
		if z == nil || z.Prices[row.InstanceType] != 0 {
			continue
		}
		value, err := strconv.ParseFloat(row.SpotPrice, 64)
		if err != nil || !(value > 0) || math.IsInf(value, 0) {
			return errors.New("invalid Spot price")
		}
		z.Prices[row.InstanceType] = value
	}
	var scores struct {
		SpotPlacementScores []struct {
			AvailabilityZoneId string
			Score              int
		}
	}
	if err := ec2("get-spot-placement-scores", object{"InstanceTypes": types, "TargetCapacity": len(c.Machines), "SingleAvailabilityZone": true, "RegionNames": []string{c.Region}}, &scores); err != nil {
		c.ScoreError = err.Error()
	}
	for name, z := range c.Zones {
		for _, row := range scores.SpotPlacementScores {
			if z.ID == row.AvailabilityZoneId && row.Score >= 1 && row.Score <= 10 {
				z.Score = row.Score
			}
		}
		for _, typ := range c.Machines {
			if !slices.ContainsFunc(offers.InstanceTypeOfferings, func(o struct{ Location, InstanceType string }) bool {
				return o.Location == name && o.InstanceType == typ
			}) {
				z.Excluded = "not offered: " + typ
				break
			}
			if z.Prices[typ] == 0 {
				z.Excluded = "missing quote: " + typ
				break
			}
			z.Hourly += z.Prices[typ]
		}
		if z.Excluded != "" {
			continue
		}
		switch {
		case z.Subnet == "":
			z.Excluded = "no eligible subnet"
		case z.FreeIPv4 < len(c.Machines):
			z.Excluded = "insufficient IPv4"
		default:
			c.Subnets = append(c.Subnets, z.Subnet)
			c.EstimatedUSD = max(c.EstimatedUSD, (z.Hourly+.02*float64(len(c.Machines)))*c.BudgetHours)
		}
	}
	slices.Sort(c.Subnets)
	var history struct{ SpotInstanceRequests []spotRecord }
	if err := ec2("describe-spot-instance-requests", object{"Filters": []object{{"Name": "launch.instance-type", "Values": types}}}, &history); err != nil {
		return err
	}
	if err := c.history(dir, history.SpotInstanceRequests, types); err != nil {
		return err
	}
	if err := c.quota(ctx, call); err != nil {
		return err
	}
	if len(c.Subnets) == 0 {
		return errors.New("no eligible AZ")
	}
	return nil
}

func (c *candidate) quota(ctx context.Context, call api) error {
	var q struct{ Quota struct{ Value float64 } }
	if err := call(ctx, c.Region, "service-quotas", "get-service-quota", object{"ServiceCode": "ec2", "QuotaCode": "L-34B43A08"}, &q); err != nil {
		return err
	}
	c.QuotaVCPU = int(q.Quota.Value)
	var usage struct {
		Reservations []struct {
			Instances []struct{ InstanceType string }
		}
	}
	filters := []object{{"Name": "instance-lifecycle", "Values": []string{"spot"}}, {"Name": "instance-state-name", "Values": []string{"pending", "running"}}}
	if err := call(ctx, c.Region, "ec2", "describe-instances", object{"Filters": filters}, &usage); err != nil {
		return err
	}
	all := slices.Clone(c.Machines)
	for _, r := range usage.Reservations {
		for _, v := range r.Instances {
			if v.InstanceType != "" && strings.ContainsAny(v.InstanceType[:1], "acdhimrtz") {
				all = append(all, v.InstanceType)
			}
		}
	}
	names := slices.Clone(all)
	slices.Sort(names)
	cpu := map[string]int{}
	for chunk := range slices.Chunk(slices.Compact(names), 100) {
		var info struct {
			InstanceTypes []struct {
				InstanceType string
				VCpuInfo     struct{ DefaultVCpus int }
			}
		}
		if err := call(ctx, c.Region, "ec2", "describe-instance-types", object{"InstanceTypes": chunk}, &info); err != nil {
			return err
		}
		for _, v := range info.InstanceTypes {
			cpu[v.InstanceType] = v.VCpuInfo.DefaultVCpus
		}
	}
	for i, typ := range all {
		if cpu[typ] <= 0 {
			return fmt.Errorf("missing vCPU count for %s", typ)
		}
		if i < len(c.Machines) {
			c.RequiredVCPU += cpu[typ]
		} else {
			c.UsedVCPU += cpu[typ]
		}
	}
	if c.QuotaVCPU < c.RequiredVCPU+c.UsedVCPU {
		return errors.New("insufficient Standard Spot vCPU quota")
	}
	return nil
}

func roundPoints(v float64) float64 { return math.Round(v*100) / 100 }

func rank(rows []candidate) {
	minCost, best := math.Inf(1), 0
	for i := range rows {
		c := &rows[i]
		if c.Excluded == "" {
			for _, z := range c.Zones {
				if z.Excluded == "" {
					c.SpotHourlyUSD = max(c.SpotHourlyUSD, z.Hourly)
					best = max(best, z.Score)
				}
			}
			minCost = min(minCost, c.SpotHourlyUSD)
		}
	}
	for i := range rows {
		c := &rows[i]
		if c.Excluded != "" {
			continue
		}
		b := &c.Breakdown
		b.Price = roundPoints(40 * minCost / c.SpotHourlyUSD)
		b.Placement = 0
		for _, z := range c.Zones {
			if z.Excluded == "" && best > 0 {
				b.Placement += 30 * float64(z.Score) / float64(best*len(c.Subnets))
			}
		}
		switch {
		case c.Interrupted > 0:
			b.History = 0
		case c.UserTerminated > 0:
			b.History = 10
		default:
			b.History = 5
		}
		b.Diversity = roundPoints(10 * float64(min(3, len(c.Subnets)-1)) / 3)
		b.Placement = roundPoints(b.Placement)
		c.Score = roundPoints(b.Price + b.Placement + b.History + b.Advisor + b.Diversity)
	}
	slices.SortFunc(rows, func(a, b candidate) int {
		return cmp.Or(cmp.Compare(b.Score, a.Score), cmp.Compare(a.Region, b.Region))
	})
}
