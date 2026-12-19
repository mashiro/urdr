package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestLifecycle(t *testing.T) {
	for _, mode := range []string{"ok", "lag", "slow", "single", "interrupt", "stall", "flaky", "driver-lost", "partial", "lost", "ambiguous", "unarmed", "residue", "mixed", "online", "install", "corrupt", "volume", "audit"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			p := pool{Region: "region-1", Template: "lt-1", Version: "2", Subnets: []string{"subnet-a", "subnet-b"}}
			success := mode == "ok" || mode == "single" || mode == "lag" || mode == "slow" || mode == "stall" || mode == "flaky"
			if mode == "single" {
				p.Subnets = p.Subnets[:1]
			}
			var calls []string
			active := true
			reads := 0
			r := small(t)
			hosts := len(r.pool.Types)
			p.Types = r.pool.Types
			n := hosts
			if mode == "partial" {
				n = 3
			}
			var ids []string
			for i := range n {
				ids = append(ids, fmt.Sprintf("i-%d", i))
			}
			mock := func(_ context.Context, region, service, action string, in object, out any) error {
				if region != p.Region {
					t.Fatal(region)
				}
				calls = append(calls, action)
				var response any
				switch action {
				case "create-schedule":
					if !strings.Contains(fmt.Sprint(in), "tag:UrdrRun") || !strings.Contains(fmt.Sprint(in), "AWS-TerminateEC2Instance") {
						t.Fatal(in)
					}
					if mode == "unarmed" {
						return errors.New("denied")
					}
					response = object{"ScheduleArn": "arn"}
				case "update-schedule":
					if !strings.Contains(fmt.Sprint(in), "ec2:terminateInstances") || !strings.Contains(fmt.Sprint(in), ids[len(ids)-1]) {
						t.Fatal(in)
					}
					response = object{"ScheduleArn": "arn"}
				case "describe-volumes":
					if !strings.Contains(fmt.Sprint(in), "tag:UrdrRun") {
						t.Fatal(in)
					}
					response = object{"Volumes": []object{}}
					if mode == "volume" {
						response = object{"Volumes": []object{{"State": "available"}}}
					}
				case "create-fleet":
					if calls[0] != "create-schedule" || in["Type"] != "instant" || in["ClientToken"] != "urdr-test" {
						t.Fatal(in)
					}
					opt := in["SpotOptions"].(object)
					if opt["MinTargetCapacity"] != hosts || opt["SingleAvailabilityZone"] != true || opt["SingleInstanceType"] != true || opt["AllocationStrategy"] != "capacity-optimized" {
						t.Fatal(opt)
					}
					overrides := in["LaunchTemplateConfigs"].([]object)[0]["Overrides"].([]object)
					if in["TargetCapacitySpecification"].(object)["DefaultTargetCapacityType"] != "spot" || len(overrides) != len(p.Subnets) {
						t.Fatal(in)
					}
					for i, override := range overrides {
						if override["SubnetId"] != p.Subnets[i] {
							t.Fatal(overrides)
						}
					}
					if mode == "ambiguous" {
						return errors.New("lost reply")
					}
					response = object{"FleetId": "fleet-1", "Instances": []object{{"InstanceIds": ids}}}
				case "describe-instances":
					if !strings.Contains(fmt.Sprint(in), "tag:UrdrRun") || !strings.Contains(fmt.Sprint(in), "urdr-test") {
						t.Fatal(in)
					}
					reads++
					var rows []object
					for i, id := range ids {
						if mode == "ok" && reads == 1 && i == 1 {
							continue
						}
						state, az := "running", "a"
						if !active && mode != "residue" && (mode != "slow" || reads > 15) {
							state = "terminated"
						}
						if mode == "mixed" && i == 1 {
							az = "b"
						}
						rows = append(rows, object{"InstanceId": id, "InstanceType": kind, "InstanceLifecycle": "spot", "SubnetId": "subnet-a", "Placement": object{"AvailabilityZone": az}, "PrivateIpAddress": fmt.Sprintf("10.0.0.%d", i+1), "State": object{"Name": state}})
					}
					response = object{"Reservations": []object{{"Instances": rows}}}
				case "terminate-instances":
					if fmt.Sprint(in["InstanceIds"]) != fmt.Sprint(ids) {
						t.Fatal(in)
					}
					active = false
				case "delete-fleets":
					if in["TerminateInstances"] != true {
						t.Fatal(in)
					}
					response = object{"SuccessfulFleetDeletions": []object{{"FleetId": "fleet-1", "CurrentFleetState": "deleted"}}}
				case "describe-fleets":
					state := "deleted"
					if mode == "lag" || mode == "residue" || mode == "volume" {
						state = "deleted_terminating"
					}
					response = object{"Fleets": []object{{"FleetId": "fleet-1", "FleetState": state, "Type": "instant", "Tags": []object{{"Key": "UrdrRun", "Value": "urdr-test"}}}}}
				case "get-schedule":
					if !slices.Contains(calls, "delete-schedule") {
						t.Fatal("schedule not removed")
					}
					return noSchedule()
				case "delete-schedule":
					if active || mode == "residue" || mode == "ambiguous" {
						t.Fatal("removed fallback")
					}
				default:
					t.Fatal(action)
				}
				if out == nil {
					return nil
				}
				b, _ := json.Marshal(response)
				return json.Unmarshal(b, out)
			}
			called := false
			r.root, r.id, r.pool, r.aws, r.start, r.pause = root, "urdr-test", p, mock, time.Now(), time.Millisecond
			err := r.execute(context.Background(), func(_ context.Context, nodes []instance) error {
				called = true
				if len(nodes) != hosts {
					t.Fatal(nodes)
				}
				if !slices.Contains(calls, "update-schedule") {
					t.Fatal("missing EC2 deadline")
				}
				if mode == "residue" || mode == "volume" {
					return nil
				}
				if err := r.save("stop", r.start.Add(r.limit()-5*time.Minute).Unix()); err != nil {
					t.Fatal(err)
				}
				return simulate(t, r, nodes, mode)
			})
			if (err == nil) != success || called != (mode != "partial" && mode != "unarmed" && mode != "mixed" && mode != "ambiguous") {
				t.Fatal(err, calls)
			}
			if strings.Count(strings.Join(calls, ","), "create-fleet") != map[bool]int{true: 0, false: 1}[mode == "unarmed"] {
				t.Fatal(calls)
			}
			_, err = os.Stat(filepath.Join(root, "verified"))
			if (err == nil) != (mode != "residue" && mode != "volume" && mode != "unarmed" && mode != "ambiguous") {
				t.Fatal(calls, err)
			}
			if mode != "unarmed" && active {
				t.Fatal("not terminated")
			}
		})
	}
}

func TestCLI(t *testing.T) {
	t.Setenv("LOAD_POOLS", "missing.json")
	t.Setenv("LOAD_RUN", "")
	never := func(_ context.Context, _, _, action string, _ object, _ any) error {
		t.Fatalf("unexpected AWS call %s", action)
		return nil
	}
	for _, args := range [][]string{{"help"}, {"--help"}, {"launch", "--help"}} {
		if err := driver(t.Context(), args, never); err != nil {
			t.Fatal(args, err)
		}
	}
	for _, args := range [][]string{nil, {"--launch"}, {"launch", "--scenario", "bad"}, {"launch", "--scenario", "fdb"}, {"plan", "extra"}, {"cleanup"}, {"delete", "extra"}, {"create", "--scenario", "cart"}} {
		if err := driver(t.Context(), args, never); err == nil {
			t.Fatal(args)
		}
	}
}
