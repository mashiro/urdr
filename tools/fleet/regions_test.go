package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

func TestRegionSelection(t *testing.T) {
	now := time.Now()
	for _, test := range []struct{ mode, want string }{
		{"price", "cheap"}, {"interrupted", "other"}, {"score", "other"}, {"quota", "other"}, {"used", "other"}, {"no-offer", "other"}, {"missing", "other"}, {"stale", "cheap"}, {"fresh", "other"}, {"denied", "other"},
	} {
		t.Run(test.mode, func(t *testing.T) {
			t.Setenv("XDG_DATA_HOME", t.TempDir())
			mode := test.mode
			call := func(_ context.Context, region, service, action string, in object, out any) error {
				var reply object
				cheap := region == "cheap"
				switch action {
				case "get-caller-identity":
					reply = object{"Account": "mock"}
				case "describe-regions":
					reply = object{"Regions": []object{{"RegionName": "cheap"}, {"RegionName": "other"}}}
				case "advisor":
					stamp := now
					if mode == "stale" {
						stamp = now.Add(-60 * 24 * time.Hour)
					}
					reply = object{"Modified": stamp, "spot_advisor": object{"cheap": object{"Linux": object{kind: object{"r": 4}}}, "other": object{"Linux": object{kind: object{"r": 0}}}}}
					if mode != "stale" && mode != "fresh" {
						return errors.New("unavailable")
					}
				case "describe-availability-zones":
					reply = object{"AvailabilityZones": []object{{"ZoneName": "a", "ZoneId": "az1"}, {"ZoneName": "b", "ZoneId": "az2"}}}
				case "describe-instance-type-offerings":
					if !cheap || mode != "no-offer" {
						reply = object{"InstanceTypeOfferings": []object{{"Location": "a", "InstanceType": kind}, {"Location": "b", "InstanceType": kind}}}
					}
				case "describe-subnets":
					reply = object{"Subnets": []object{{"SubnetId": "s1", "AvailabilityZone": "a", "DefaultForAz": true, "MapPublicIpOnLaunch": true, "AvailableIpAddressCount": 7, "State": "available"}, {"SubnetId": "s2", "AvailabilityZone": "b", "DefaultForAz": true, "MapPublicIpOnLaunch": true, "AvailableIpAddressCount": 6, "State": "available"}}}
				case "get-service-quota":
					n := 28
					if cheap && mode == "quota" {
						n = 27
					}
					reply = object{"Quota": object{"Value": n}}
				case "describe-instances":
					if cheap && mode == "used" {
						reply = object{"Reservations": []object{{"Instances": []object{{"InstanceType": kind}}}}}
					}
				case "describe-instance-types":
					reply = object{"InstanceTypes": []object{{"InstanceType": kind, "VCpuInfo": object{"DefaultVCpus": 4}}}}
				case "describe-spot-instance-requests":
					if cheap && mode == "denied" {
						return errors.New("denied")
					}
					if cheap && mode == "interrupted" {
						reply = object{"SpotInstanceRequests": []object{{"SpotInstanceRequestId": "sir-1", "LaunchSpecification": object{"InstanceType": kind}, "LaunchedAvailabilityZone": "a", "Status": object{"UpdateTime": now, "Code": "instance-terminated-no-capacity"}}}}
					}
				case "describe-spot-price-history":
					price := "0.09"
					if cheap {
						price = "0.081"
					}
					reply = object{"SpotPriceHistory": []object{{"AvailabilityZone": "a", "InstanceType": kind, "SpotPrice": price}}}
				case "get-spot-placement-scores":
					if fmt.Sprint(in["RegionNames"]) != "["+region+"]" || in["TargetCapacity"] != 7 || in["SingleAvailabilityZone"] != true {
						return errors.New("wrong score request")
					}
					score := 3
					if cheap && mode == "score" {
						score = 1
					}
					if cheap && mode == "missing" {
						return nil
					}
					reply = object{"SpotPlacementScores": []object{{"AvailabilityZoneId": "az1", "Score": score}, {"AvailabilityZoneId": "az2", "Score": 10}}}
				default:
					return fmt.Errorf("unexpected call %s/%s", service, action)
				}
				b, _ := json.Marshal(reply)
				return json.Unmarshal(b, out)
			}
			result, err := survey(t.Context(), call, nil, seven().layout, now)
			if err != nil || len(result) != 2 || result[0].Region != test.want || len(result[0].Subnets) != 1 || result[0].Subnets[0] != "s1" || result[0].RequiredVCPU != 28 || len(result[0].Zones) != 2 {
				t.Fatal(err, result)
			}
		})
	}
}

func TestHistory(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	req := spotRecord{SpotInstanceRequestId: "sir-1", LaunchedAvailabilityZone: "az"}
	req.LaunchSpecification.InstanceType = kind
	req.Status.Code = "instance-terminated-no-capacity"
	req.Status.UpdateTime = now
	c := candidate{}
	c.Checked = now
	c.Region = "eu-west-3"
	for i, input := range [][]spotRecord{{req}, {req}, nil, nil, nil} {
		types := []string{kind}
		if i == 3 {
			types = []string{"m7i.xlarge"}
		}
		if i == 4 {
			c.Checked = now.Add(31 * 24 * time.Hour)
		}
		c.Interrupted = 0
		if err := c.history(dir, input, types); err != nil {
			t.Fatal(err)
		}
		if (i < 3 && c.Interrupted != 1) || (i >= 3 && c.Interrupted != 0) {
			t.Fatal(i, c.Interrupted)
		}
	}
}

func TestWinnerOutsidePools(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	call := withSurvey(func(_ context.Context, region, service, action string, in object, out any) error {
		var data object
		switch action {
		case "describe-subnets":
			data = object{"Subnets": []object{{"AvailabilityZone": "a", "SubnetId": "s1", "AvailableIpAddressCount": 10, "DefaultForAz": true, "MapPublicIpOnLaunch": true, "State": "available"}}}
		case "describe-spot-price-history":
			price := "0.1"
			if region == "winner" {
				price = "0.01"
			}
			data = object{"SpotPriceHistory": []object{{"InstanceType": kind, "AvailabilityZone": "a", "SpotPrice": price}}}
		case "get-spot-placement-scores":
			return nil
		default:
			return fmt.Errorf("unexpected API %s", action)
		}
		b, _ := json.Marshal(data)
		return json.Unmarshal(b, out)
	}, "winner", "configured")
	err := selectRegion(t.Context(), call, "launch", seven(), "test", []pool{{Region: "configured", Subnets: []string{"s1"}}})
	if err == nil || !strings.Contains(err.Error(), "winner") {
		t.Fatalf("did not stop for setup of the highest-scoring region: %v", err)
	}
}

func TestScoreBreakdown(t *testing.T) {
	rows := []candidate{
		{pool: pool{Region: "a", Subnets: []string{"a", "b"}}, Zones: map[string]*zone{"a": {Score: 3, Hourly: .4}, "b": {Score: 1, Hourly: .2}, "c": {Score: 10, Excluded: "no subnet"}}, EstimatedUSD: .4, UserTerminated: 11, Breakdown: points{Advisor: 5}},
		{pool: pool{Region: "b", Subnets: []string{"a"}}, Zones: map[string]*zone{"a": {Score: 3, Hourly: .2}}, EstimatedUSD: .2, Interrupted: 1, Breakdown: points{Advisor: 10}},
		{pool: pool{Region: "excluded"}, EstimatedUSD: .01, Excluded: "quota"},
	}
	rank(rows)
	if rows[0].Region != "b" || rows[0].Score != 80 || rows[1].Breakdown != (points{Price: 20, Placement: 20, History: 10, Advisor: 5, Diversity: 3.33}) || rows[1].Score != 58.33 || rows[2].Score != 0 {
		t.Fatal(rows)
	}
}

func TestThirdPriceWithInterruption(t *testing.T) {
	rows := []candidate{
		{pool: pool{Region: "cheap", Subnets: []string{"a", "b", "c"}}, Zones: map[string]*zone{"a": {Score: 2, Hourly: .21}, "b": {Score: 1, Hourly: .18}, "c": {Score: 1, Hourly: .16}}, EstimatedUSD: .175, Interrupted: 1},
		{pool: pool{Region: "expensive", Subnets: []string{"a", "b", "c"}}, Zones: map[string]*zone{"a": {Score: 3, Hourly: .65}, "b": {Score: 3, Hourly: .63}, "c": {Score: 3, Hourly: .63}}, EstimatedUSD: .385, UserTerminated: 11},
	}
	rank(rows)
	if rows[0].Region != "cheap" || rows[0].Breakdown.Price != 40 || rows[1].Breakdown.Price != 12.92 {
		t.Fatal(rows)
	}
}

// TestRegionalSnapshot replays the 2026-12-15 seven-host Linux quotes and
// placement scores. The public interruption bands were stale for all regions.
func TestRegionalSnapshot(t *testing.T) {
	data, err := os.ReadFile("testdata/regions.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	for _, swap := range []bool{false, true} {
		var rows []candidate
		for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
			var item struct {
				Region                      string
				Prices                      []float64
				Scores                      []int
				Interrupted, UserTerminated int
			}
			if err = json.Unmarshal([]byte(line), &item); err != nil {
				t.Fatal(err)
			}
			c := candidate{pool: pool{Region: item.Region}, Zones: map[string]*zone{}, Interrupted: item.Interrupted, UserTerminated: item.UserTerminated}
			c.interruptionBands(advisor{}, []string{kind}, errors.New("stale"))
			for i, price := range item.Prices {
				if swap && item.Region == "ap-northeast-2" {
					price = .06
				}
				id := fmt.Sprint(i)
				c.Subnets = append(c.Subnets, id)
				c.Zones[id] = &zone{Hourly: price * 7, Score: item.Scores[i]}
				c.EstimatedUSD = max(c.EstimatedUSD, (price+.02)*3.5)
			}
			rows = append(rows, c)
		}
		rank(rows)
		want := "us-west-2"
		if swap {
			want = "ap-northeast-2"
		}
		if len(rows) != 17 || rows[0].Region != want {
			t.Fatalf("want %s, got %s %.2f", want, rows[0].Region, rows[0].Score)
		}
	}
}
