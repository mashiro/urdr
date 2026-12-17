package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestSharedStack(t *testing.T) {
	file := filepath.Join(t.TempDir(), "pools.json")
	if err := os.WriteFile(file, []byte(`[{"Region":"eu-west-1","Vpc":"vpc-12345678","Image":"ami-12345678","Subnets":["subnet-1"]}]`), 0600); err != nil {
		t.Fatal(err)
	}
	status := ""
	var created object
	creates, deletes := 0, 0
	busy, scheduled, foreign := false, false, false
	call := func(_ context.Context, region, service, action string, in object, out any) error {
		if region != "eu-west-1" {
			t.Fatal(region)
		}
		var result object
		switch service + "/" + action {
		case "cloudformation/describe-stacks":
			if status == "" {
				return errNoStack
			}
			tags := created["Tags"]
			if foreign {
				tags = nil
			}
			result = object{"Stacks": []object{{"StackId": "stack-id", "StackStatus": status, "Tags": tags, "Parameters": created["Parameters"], "Outputs": []object{
				{"OutputKey": "Template", "OutputValue": "lt-test"}, {"OutputKey": "Version", "OutputValue": "1"}, {"OutputKey": "SchedulerRole", "OutputValue": "scheduler"}, {"OutputKey": "AutomationRole", "OutputValue": "automation"}, {"OutputKey": "Group", "OutputValue": "sg-test"},
			}}}}
		case "cloudformation/create-stack":
			creates++
			created = in
			status = "CREATE_COMPLETE"
			if in["TemplateBody"] == "" || fmt.Sprint(in["Capabilities"]) != "[CAPABILITY_IAM]" {
				t.Fatal(in)
			}
			result = object{"StackId": "stack-id"}
		case "ec2/describe-instances":
			if busy {
				result = object{"Reservations": []object{{"Instances": []object{{"InstanceId": "i-active"}}}}}
			}
		case "scheduler/list-schedules":
			if scheduled {
				result = object{"Schedules": []object{{"Name": "urdr-active", "Target": object{"RoleArn": "scheduler"}}}}
			}
		case "scheduler/get-schedule":
			result = object{"Target": object{"RoleArn": "scheduler"}}
		case "cloudformation/delete-stack":
			if in["StackName"] != "stack-id" {
				t.Fatal(in)
			}
			deletes++
			status = "DELETE_COMPLETE"
			return nil
		case "ec2/describe-subnets":
			result = object{"Subnets": []object{{"SubnetId": "subnet-1", "VpcId": "vpc-12345678", "AvailabilityZone": "a", "State": "available", "AvailableIpAddressCount": 7}}}
		case "ec2/describe-spot-price-history":
			result = object{"SpotPriceHistory": []object{{"AvailabilityZone": "a", "InstanceType": kind, "SpotPrice": "0.1"}}}
		case "ec2/get-spot-placement-scores":
		default:
			t.Fatal(action)
		}
		b, err := json.Marshal(result)
		if err != nil {
			return err
		}
		return json.Unmarshal(b, out)
	}
	do := func(action string) error {
		t.Setenv("LOAD_POOLS", file)
		args := []string{action}
		if action == "plan" {
			args = append(args, "--scenario", "fdb")
		}
		return driver(t.Context(), args, withSurvey(call, "eu-west-1"))
	}
	if do("plan") == nil || creates != 0 {
		t.Fatal("plan created infrastructure")
	}
	for _, act := range []string{"create", "create", "plan"} {
		if err := do(act); err != nil {
			t.Fatal(act, err)
		}
	}
	if creates != 1 {
		t.Fatal(creates)
	}
	for _, flag := range []*bool{&busy, &scheduled, &foreign} {
		*flag = true
		if do("delete") == nil || deletes != 0 {
			t.Fatal("unsafe delete")
		}
		*flag = false
	}
	if err := do("delete"); err != nil || deletes != 1 {
		t.Fatal(err, deletes)
	}
	status = ""
	if err := do("delete"); err != nil || deletes != 1 {
		t.Fatal(err, deletes)
	}
}

func TestSetupScope(t *testing.T) {
	file := filepath.Join(t.TempDir(), "pools.json")
	t.Setenv("LOAD_POOLS", file)
	for _, tc := range []struct {
		args   []string
		config string
	}{
		{[]string{"delete"}, `[{"Region":"eu-west-1","Template":"lt-test","Version":"1","Subnets":["subnet-a"],"SchedulerRole":"scheduler","AutomationRole":"automation"}]`},
		{[]string{"delete", "--scenario", "fdb"}, `[{"Region":"eu-west-1","Vpc":"vpc-12345678","Image":"ami-12345678","Subnets":["subnet-a"]}]`},
	} {
		if err := os.WriteFile(file, []byte(tc.config), 0600); err != nil {
			t.Fatal(err)
		}
		if err := driver(t.Context(), tc.args, func(_ context.Context, _, _, action string, _ object, _ any) error {
			t.Fatalf("unexpected %s", action)
			return nil
		}); err == nil {
			t.Fatal("accepted invalid setup request")
		}
	}
}
