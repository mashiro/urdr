package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPlan(t *testing.T) {
	for _, missing := range []bool{false, true} {
		mock := func(_ context.Context, region, service, action string, in object, out any) error {
			var rows any
			switch action {
			case "describe-subnets":
				rows = object{"Subnets": []object{{"SubnetId": "s1", "AvailabilityZone": "a", "AvailabilityZoneId": "az1", "AvailableIpAddressCount": 15, "State": "available"}, {"SubnetId": "s2", "AvailabilityZone": "b", "AvailabilityZoneId": "az2", "AvailableIpAddressCount": 12, "State": "available"}}}
			case "describe-spot-price-history":
				price := "0.08"
				if region == "east" {
					price = "0.06"
				}
				if missing {
					price = "NaN"
				}
				rows = object{"SpotPriceHistory": []object{{"AvailabilityZone": "a", "InstanceType": kind, "SpotPrice": price}, {"AvailabilityZone": "b", "InstanceType": kind, "SpotPrice": "0.05"}}}
			case "get-spot-placement-scores":
				if in["SingleAvailabilityZone"] != true || in["TargetCapacity"] != 7 {
					t.Fatal(in)
				}
				if region == "west" {
					return errors.New("quota")
				}
				rows = object{"SpotPlacementScores": []object{{"AvailabilityZoneId": "az1", "Score": 1}}}
			default:
				t.Fatal(action)
			}
			b, _ := json.Marshal(rows)
			return json.Unmarshal(b, out)
		}
		plans, err := survey(context.Background(), withSurvey(mock, "west", "east"), []pool{{Region: "west", Subnets: []string{"s1", "s2"}}, {Region: "east", Subnets: []string{"s1", "s2"}}}, seven().layout, time.Now())
		if missing {
			if err != nil || plans[0].Excluded == "" {
				t.Fatal("accepted invalid price")
			}
			continue
		}
		if err != nil || plans[0].Region != "east" || len(plans[0].Zones) != 2 || plans[0].Zones["a"].Score != 1 || plans[0].Zones["b"].Score != 0 {
			t.Fatal(err, plans)
		}
	}
}

func TestSingleSubnetConfig(t *testing.T) {
	dir := t.TempDir()
	free := 7
	mock := func(_ context.Context, region, service, action string, in object, out any) error {
		var reply object
		switch action {
		case "describe-subnets":
			reply = object{"Subnets": []object{{"SubnetId": "s1", "AvailabilityZone": "a", "AvailableIpAddressCount": free, "State": "available"}}}
		case "describe-spot-price-history":
			reply = object{"SpotPriceHistory": []object{{"AvailabilityZone": "a", "InstanceType": kind, "SpotPrice": "0.05"}}}
		case "get-spot-placement-scores":
			return nil
		default:
			t.Fatal(action)
		}
		b, _ := json.Marshal(reply)
		return json.Unmarshal(b, out)
	}
	config := filepath.Join(dir, "pools.json")
	if err := os.WriteFile(config, []byte(`[{"Region":"east","Template":"lt-1","Version":"1","SchedulerRole":"s","AutomationRole":"a","Subnets":["s1"]}]`), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LOAD_POOLS", config)
	planSeven(t)
	args := []string{"plan"}

	if err := driver(context.Background(), args, withSurvey(mock, "east")); err != nil {
		t.Fatal(err)
	}
	free = 6
	if err := driver(context.Background(), args, withSurvey(mock, "east")); err == nil {
		t.Fatal("accepted a single subnet with only six free addresses")
	}
}

func TestEligibleSubnets(t *testing.T) {
	mock := func(_ context.Context, region, service, action string, in object, out any) error {
		var rows any
		switch action {
		case "describe-subnets":
			first, second := 7, 6
			if region == "multi" {
				second = 7
			}
			if region == "short" {
				first = 6
			}
			rows = object{"Subnets": []object{
				{"SubnetId": "a", "AvailabilityZone": "a", "AvailableIpAddressCount": first, "State": "available"},
				{"SubnetId": "b", "AvailabilityZone": "b", "AvailableIpAddressCount": second, "State": "available"},
			}}
		case "describe-spot-price-history":
			rows = object{"SpotPriceHistory": []object{{"AvailabilityZone": "a", "InstanceType": kind, "SpotPrice": "0.04"}, {"AvailabilityZone": "b", "InstanceType": kind, "SpotPrice": "0.041"}}}
		case "get-spot-placement-scores":
			return nil
		default:
			t.Fatal(action)
		}
		b, _ := json.Marshal(rows)
		return json.Unmarshal(b, out)
	}
	one := pool{Region: "one", Subnets: []string{"a", "b"}}
	plans, err := survey(context.Background(), withSurvey(mock, one.Region), []pool{one}, seven().layout, time.Now())
	if err != nil || len(plans) != 1 {
		t.Fatal(err, plans)
	}
	request := (run{pool: plans[0].pool}).order(kind, 7, "")
	overrides := request["LaunchTemplateConfigs"].([]object)[0]["Overrides"].([]object)
	if len(overrides) != 1 || overrides[0]["SubnetId"] != "a" || request["SpotOptions"].(object)["MinTargetCapacity"] != 7 {
		t.Fatal(request)
	}
	multi := pool{Region: "multi", Subnets: one.Subnets}
	plans, err = survey(context.Background(), withSurvey(mock, one.Region, "multi"), []pool{one, multi}, seven().layout, time.Now())
	if err != nil || len(plans) != 2 || plans[0].Region != "multi" {
		t.Fatal(err, plans)
	}
	one.Region = "short"
	if plans, err = survey(context.Background(), withSurvey(mock, one.Region), []pool{one}, seven().layout, time.Now()); err != nil || plans[0].Excluded == "" {
		t.Fatal("accepted subnets with six addresses each")
	}
}

func withSurvey(mock api, regions ...string) api {
	return func(ctx context.Context, region, service, action string, in object, out any) error {
		var data any
		switch action {
		case "get-caller-identity":
			data = object{"Account": "mock"}
		case "describe-regions":
			rows := []object{}
			for _, r := range regions {
				rows = append(rows, object{"RegionName": r})
			}
			data = object{"Regions": rows}
		case "advisor":
			return errors.New("offline")
		case "describe-availability-zones":
			data = object{"AvailabilityZones": []object{{"ZoneName": "a", "ZoneId": "az1"}, {"ZoneName": "b", "ZoneId": "az2"}}}
		case "describe-instance-type-offerings":
			data = object{"InstanceTypeOfferings": []object{{"Location": "a", "InstanceType": kind}, {"Location": "b", "InstanceType": kind}}}
		case "get-service-quota":
			data = object{"Quota": object{"Value": 64}}
		case "describe-instance-types":
			data = object{"InstanceTypes": []object{{"InstanceType": kind, "VCpuInfo": object{"DefaultVCpus": 4}}}}
		case "describe-spot-instance-requests":
			return nil
		case "describe-instances":
			if region != "eu-west-1" {
				return nil
			}
			return mock(ctx, region, service, action, in, out)
		default:
			return mock(ctx, region, service, action, in, out)
		}
		b, _ := json.Marshal(data)
		return json.Unmarshal(b, out)
	}
}
