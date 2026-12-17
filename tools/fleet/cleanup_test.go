package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/smithy-go"
)

func noSchedule() error { return &smithy.GenericAPIError{Code: "ResourceNotFoundException"} }

func TestRecheck(t *testing.T) {
	for _, scenario := range []string{"lag", "active", "running", "missing", "volume", "schedule", "wrong-tag", "wrong-type", "unknown", "repair", "denied", "foreign-schedule", "foreign-live", "repair-live", "extra"} {
		t.Run(scenario, func(t *testing.T) {
			id := "urdr-" + strings.Repeat("a", 32)
			t.Setenv("XDG_DATA_HOME", t.TempDir())
			root := filepath.Join(os.Getenv("XDG_DATA_HOME"), "urdr", "load-tests", id)
			if err := os.MkdirAll(root, 0700); err != nil {
				t.Fatal(err)
			}
			r := run{id: id, root: root}
			region := "ap-northeast-1"
			role := "arn:aws:iam::123456789012:role/test"
			arn := "arn:aws:scheduler:" + region + ":123456789012:schedule/default/" + id
			fleet := "fleet-example"
			if scenario == "unknown" {
				fleet = ""
			}
			for path, data := range map[string]any{
				"plan.json":            []pool{{Region: region, SchedulerRole: role}},
				"create-schedule.json": object{"ScheduleArn": arn},
				"fleet.json":           []object{{"FleetId": fleet, "Instances": []object{{"InstanceIds": []string{"i-1"}}}}},
			} {
				if err := r.save(path, data); err != nil {
					t.Fatal(err)
				}
			}
			live := scenario == "foreign-live" || scenario == "repair-live"
			active := live
			schedule := scenario == "schedule" || scenario == "repair" || scenario == "foreign-schedule"
			var mutations int
			mock := func(ctx context.Context, reg, service, action string, in object, out any) error {
				if reg != region {
					t.Fatal(reg)
				}
				var result any
				switch action {
				case "describe-instances":
					state := "terminated"
					if scenario == "running" || live {
						state = "running"
					}
					rows := []object{{"InstanceId": "i-1", "State": object{"Name": state}}}
					if scenario == "extra" {
						rows = append(rows, object{"InstanceId": "i-other", "State": object{"Name": "running"}})
					}
					if scenario == "missing" {
						rows = nil
					}
					result = object{"Reservations": []object{{"Instances": rows}}}
				case "describe-fleets":
					state, typ, tag := "deleted_terminating", "instant", id
					if scenario == "active" || active {
						state = "active"
					}
					if scenario == "wrong-type" {
						typ = "maintain"
					}
					if scenario == "wrong-tag" || scenario == "foreign-live" {
						tag = "other"
					}
					result = object{"Fleets": []object{{"FleetId": fleet, "FleetState": state, "Type": typ, "Tags": []object{{"Key": "UrdrRun", "Value": tag}}}}}
				case "describe-volumes":
					volumes := []object{}
					if scenario == "volume" {
						volumes = append(volumes, object{"VolumeId": "vol-left"})
					}
					result = object{"Volumes": volumes}
				case "get-schedule":
					if scenario == "denied" {
						return errors.New("denied")
					}
					if !schedule {
						return noSchedule()
					}
					if scenario == "foreign-schedule" {
						role += "-other"
					}
					result = object{"Arn": arn, "Target": object{"RoleArn": role, "Arn": "arn:aws:scheduler:::aws-sdk:ec2:terminateInstances", "Input": `{"InstanceIds":["i-1"]}`}}
				case "terminate-instances":
					if scenario != "repair-live" || !live || strings.Join(in["InstanceIds"].([]string), ",") != "i-1" {
						t.Fatal(action, in)
					}
					live = false
					return nil
				case "delete-fleets":
					if scenario != "repair-live" || !active || strings.Join(in["FleetIds"].([]string), ",") != fleet || in["TerminateInstances"] != true {
						t.Fatal(action, in)
					}
					active = false
					result = object{"SuccessfulFleetDeletions": []object{{"FleetId": fleet}}}
				case "delete-schedule":
					if scenario != "repair" || in["Name"] != id || !schedule {
						t.Fatal(action, in)
					}
					mutations++
					schedule = false
					return nil
				default:
					t.Fatal(action)
				}
				b, _ := json.Marshal(result)
				return json.Unmarshal(b, out)
			}
			action := "check-cleanup"
			if scenario == "repair" || scenario == "foreign-schedule" || scenario == "foreign-live" || scenario == "extra" {
				action = "cleanup"
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if scenario == "repair-live" {
				r.aws, r.pool = mock, pool{Region: region, SchedulerRole: role}
				var receipts []receipt
				if err := json.Unmarshal([]byte(read(root, "fleet.json")), &receipts); err != nil {
					t.Fatal(err)
				}
				if err := r.reconcile(ctx, receipts, true, arn); err != nil || live || active {
					t.Fatal(err)
				}
				return
			}
			err := driver(ctx, []string{action, id[5:]}, mock)
			success := scenario == "lag" || scenario == "repair"
			if (err == nil) != success || (scenario == "repair" && mutations != 1) {
				t.Fatal(err, mutations)
			}
			if success && !strings.Contains(read(root, "cleanup.json"), "deleted_terminating") {
				t.Fatal("missing actual Fleet state")
			}
			if scenario == "repair" {
				if err = driver(ctx, []string{action, id[5:]}, mock); err != nil || mutations != 1 {
					t.Fatal(err, mutations)
				}
			}
		})
	}
}
