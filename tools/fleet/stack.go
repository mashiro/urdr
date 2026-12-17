package main

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"time"
)

//go:embed stack.yaml
var stackTemplate string

var errNoStack = errors.New("load test stack does not exist")

type stack struct {
	StackId, StackStatus, StackStatusReason string
	Tags                                    []struct{ Key, Value string }
	Parameters                              []struct{ ParameterKey, ParameterValue string }
	Outputs                                 []struct{ OutputKey, OutputValue string }
}

func (p pool) shared(ctx context.Context, call api, action string) (pool, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
	defer cancel()
	name := "urdr-load-" + p.Vpc
	id := name
	deleting := false
	for {
		var result struct{ Stacks []stack }
		err := call(ctx, p.Region, "cloudformation", "describe-stacks", object{"StackName": id}, &result)
		if errors.Is(err, errNoStack) && id == name {
			switch action {
			case "delete":
				return p, nil
			case "create":
				var reply struct{ StackId string }
				err = call(ctx, p.Region, "cloudformation", "create-stack", object{
					"StackName": name, "TemplateBody": stackTemplate, "Capabilities": []string{"CAPABILITY_IAM"},
					"Tags":       []object{{"Key": "ManagedBy", "Value": "urdr-load-spot"}},
					"Parameters": []object{{"ParameterKey": "Vpc", "ParameterValue": p.Vpc}, {"ParameterKey": "Image", "ParameterValue": p.Image}},
				}, &reply)
				if err != nil {
					return p, err
				}
				if reply.StackId == "" {
					return p, errors.New("missing stack ID")
				}
				id = reply.StackId
				continue
			default:
				return p, fmt.Errorf("%w: run fleet create first", err)
			}
		}
		if err != nil {
			return p, err
		}
		if len(result.Stacks) != 1 {
			return p, errors.New("expected one load test stack")
		}
		s := result.Stacks[0]
		if deleting && s.StackId == id && s.StackStatus == "DELETE_COMPLETE" {
			return p, nil
		}
		owned := false
		for _, tag := range s.Tags {
			if tag.Key == "ManagedBy" && tag.Value == "urdr-load-spot" {
				owned = true
			}
		}
		params := map[string]string{}
		for _, v := range s.Parameters {
			params[v.ParameterKey] = v.ParameterValue
		}
		if !owned || s.StackId == "" || (id != name && id != s.StackId) || params["Vpc"] != p.Vpc || params["Image"] != p.Image {
			return p, fmt.Errorf("unexpected stack or parameters for %s", name)
		}
		id = s.StackId
		out := map[string]string{}
		for _, v := range s.Outputs {
			out[v.OutputKey] = v.OutputValue
		}
		status := s.StackStatus
		if action == "delete" && status == "DELETE_IN_PROGRESS" {
			deleting = true
		}
		switch {
		case deleting && (status == "DELETE_IN_PROGRESS" || status == "CREATE_COMPLETE" || status == "ROLLBACK_COMPLETE"),
			action == "create" && status == "CREATE_IN_PROGRESS":
			if err = wait(ctx, 5*time.Second); err != nil {
				return p, err
			}
		case action == "delete" && !deleting && (status == "CREATE_COMPLETE" || status == "ROLLBACK_COMPLETE" || status == "DELETE_FAILED"):
			if err = p.idle(ctx, call, out["Group"], out["SchedulerRole"]); err != nil {
				return p, err
			}
			if err = call(ctx, p.Region, "cloudformation", "delete-stack", object{"StackName": id}, nil); err != nil {
				return p, err
			}
			deleting = true
		case status == "CREATE_COMPLETE":
			p.Template, p.Version = out["Template"], out["Version"]
			p.SchedulerRole, p.AutomationRole = out["SchedulerRole"], out["AutomationRole"]
			return p, nil
		default:
			return p, fmt.Errorf("%s: %s %s", id, status, s.StackStatusReason)
		}
	}
}

func (p pool) idle(ctx context.Context, call api, group, role string) error {
	var instances struct{ Reservations []object }
	filters := []object{{"Name": "instance-state-name", "Values": []string{"pending", "running", "stopping", "stopped", "shutting-down"}}}
	if group != "" {
		filters = append(filters, object{"Name": "instance.group-id", "Values": []string{group}})
	} else {
		filters = append(filters, object{"Name": "tag-key", "Values": []string{"UrdrRun"}})
	}
	if err := call(ctx, p.Region, "ec2", "describe-instances", object{"Filters": filters}, &instances); err != nil {
		return err
	}
	if len(instances.Reservations) > 0 {
		return errors.New("load instances remain; finish cleanup first")
	}
	var list struct{ Schedules []struct{ Name string } }
	if err := call(ctx, p.Region, "scheduler", "list-schedules", object{"GroupName": "default", "NamePrefix": "urdr-"}, &list); err != nil {
		return err
	}
	for _, item := range list.Schedules {
		var schedule struct{ Target struct{ RoleArn string } }
		if err := call(ctx, p.Region, "scheduler", "get-schedule", object{"Name": item.Name}, &schedule); err != nil {
			return err
		}
		if role == "" || schedule.Target.RoleArn == "" || schedule.Target.RoleArn == role {
			return fmt.Errorf("deadline schedule %s remains", item.Name)
		}
	}
	return nil
}
