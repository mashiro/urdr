package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"time"

	"github.com/aws/smithy-go"
)

type cleanupReport struct {
	Checked   time.Time
	Instances map[string]string
	Fleets    map[string]string
	Volumes   []string
	Schedule  string
	Failure   string `json:",omitempty"`
}

func resumeCleanup(ctx context.Context, root string, call api, repair bool) error {
	root = filepath.Clean(root)
	id := filepath.Base(root)
	var plans []candidate
	var replies []receipt
	var schedule struct{ ScheduleArn string }
	if !regexp.MustCompile("^urdr-[a-f0-9]{32}$").MatchString(id) ||
		json.Unmarshal([]byte(read(root, "plan.json")), &plans) != nil || len(plans) == 0 ||
		json.Unmarshal([]byte(read(root, "fleet.json")), &replies) != nil || len(replies) == 0 ||
		json.Unmarshal([]byte(read(root, "create-schedule.json")), &schedule) != nil {
		return errors.New("missing or invalid run identity, plan or receipts")
	}
	r := run{id: id, root: root, aws: call, pool: plans[0].pool, pause: 5 * time.Second}
	if r.pool.Region == "" || r.pool.SchedulerRole == "" || !regexp.MustCompile("^arn:aws:scheduler:"+regexp.QuoteMeta(r.pool.Region)+":[0-9]{12}:schedule/default/"+id+"$").MatchString(schedule.ScheduleArn) {
		return errors.New("schedule does not match run")
	}
	for _, reply := range replies {
		if reply.FleetId == "" {
			return errors.New("unknown fleet ID, reconcile the launch in CloudTrail")
		}
	}
	return r.reconcile(ctx, replies, repair, schedule.ScheduleArn)
}

// cleanup reserves the original deadline even when the workload was canceled.
func (r run) cleanup(replies []receipt) error {
	ctx, cancel := context.WithDeadline(context.Background(), r.start.Add(r.limit()))
	defer cancel()
	return r.reconcile(ctx, replies, true, "")
}

// reconcile checks once in read-only mode. A retry never submits another order.
func (r run) reconcile(ctx context.Context, replies []receipt, repair bool, savedARN string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	known := map[string]bool{}
	for _, reply := range replies {
		for _, group := range reply.Instances {
			for _, id := range group.InstanceIds {
				known[id] = false
			}
		}
	}
	deleted := map[string]bool{}
	var last error
	for attempt := range 60 {
		if attempt > 0 && wait(ctx, r.pause) != nil {
			break
		}
		report := cleanupReport{Checked: time.Now().UTC(), Instances: map[string]string{}, Fleets: map[string]string{}, Schedule: "unchecked"}
		last = r.sweep(ctx, replies, known, deleted, repair, savedARN, &report)
		if last != nil {
			report.Failure = last.Error()
		}
		if err := r.save("cleanup.json", report); err != nil {
			if last == nil {
				return err
			}
			// A local write failure must not interrupt remote teardown.
			last = errors.Join(last, err)
		}
		if last == nil {
			fmt.Println("Cleanup verified", r.id, report.Fleets)
			if !repair {
				return nil
			}
			return r.save("verified", known)
		}
		if !repair || errors.Is(last, errOwnership) {
			break
		}
	}
	return errors.Join(fmt.Errorf("teardown unverified for %s, see cleanup.json", r.id), last, ctx.Err())
}

var errOwnership = errors.New("cleanup target does not match run")

func (r run) sweep(ctx context.Context, replies []receipt, known, deleted map[string]bool, repair bool, savedARN string, report *cleanupReport) error {
	nodes, err := r.inventory(ctx)
	if err != nil {
		return err
	}
	var live []string
	for _, n := range nodes {
		if _, ok := known[n.InstanceId]; !ok && savedARN != "" {
			return fmt.Errorf("%w: unexpected instance %s", errOwnership, n.InstanceId)
		}
		report.Instances[n.InstanceId] = n.State.Name
		known[n.InstanceId] = n.State.Name == "terminated"
		if !known[n.InstanceId] && n.State.Name != "shutting-down" {
			live = append(live, n.InstanceId)
		}
	}
	var pending error
	var remove []string
	if repair && savedARN == "" && len(live) > 0 {
		pending = r.aws(ctx, r.pool.Region, "ec2", "terminate-instances", object{"InstanceIds": live}, nil)
	}
	for _, reply := range replies {
		id := reply.FleetId
		if id == "" {
			pending = errors.Join(pending, errors.New("unknown fleet ID, reconcile by run tag"))
			continue
		}
		// Fresh IDs come directly from CreateFleet. On replay, inspect ownership first.
		if repair && savedARN == "" && !deleted[id] {
			r.deleteFleet(ctx, id, deleted)
		}
		var status struct {
			Fleets []struct {
				FleetId, FleetState, Type string
				Tags                      []struct{ Key, Value string }
			}
		}
		err = r.aws(ctx, r.pool.Region, "ec2", "describe-fleets", object{"FleetIds": []string{id}}, &status)
		if errors.Is(err, errFleetGone) {
			report.Fleets[id] = "removed"
			continue
		}
		if err != nil {
			return err
		}
		if len(status.Fleets) != 1 {
			return fmt.Errorf("no unique record for %s", id)
		}
		f := status.Fleets[0]
		report.Fleets[id] = f.FleetState
		if f.FleetId != id || f.Type != "instant" || !slices.Contains(f.Tags, struct{ Key, Value string }{"UrdrRun", r.id}) {
			return errOwnership
		}
		switch f.FleetState {
		case "deleted":
		case "deleted_terminating":
			// EC2 can retain this state after every member has terminated.
			// Require independent proof for every receipt and the tagged disks.
			if !slices.ContainsFunc(reply.Instances, func(group struct{ InstanceIds []string }) bool { return len(group.InstanceIds) > 0 }) {
				pending = errors.Join(pending, errors.New("no instance evidence for terminating fleet"))
			}
		default:
			if repair && savedARN != "" && !deleted[id] {
				remove = append(remove, id)
			}
			pending = errors.Join(pending, fmt.Errorf("fleet %s is %s", id, f.FleetState))
		}
	}
	// Replay must validate all returned Fleet tags before changing any resources.
	if repair && savedARN != "" && len(live) > 0 {
		pending = errors.Join(pending, r.aws(ctx, r.pool.Region, "ec2", "terminate-instances", object{"InstanceIds": live}, nil))
	}
	for _, id := range remove {
		r.deleteFleet(ctx, id, deleted)
	}
	for id, terminated := range known {
		if !terminated {
			pending = errors.Join(pending, fmt.Errorf("instance %s not confirmed terminated", id))
		}
	}
	if pending != nil {
		return pending
	}
	var disks struct{ Volumes []struct{ VolumeId string } }
	if err = r.aws(ctx, r.pool.Region, "ec2", "describe-volumes", object{"Filters": []object{{"Name": "tag:UrdrRun", "Values": []string{r.id}}}}, &disks); err != nil {
		return err
	}
	if disks.Volumes == nil {
		return errors.New("missing volume inventory")
	}
	report.Volumes = []string{}
	for _, v := range disks.Volumes {
		report.Volumes = append(report.Volumes, v.VolumeId)
	}
	if len(report.Volumes) > 0 {
		return fmt.Errorf("remaining volumes %v", report.Volumes)
	}
	return r.finishSchedule(ctx, known, repair, savedARN, report)
}

func (r run) deleteFleet(ctx context.Context, id string, deleted map[string]bool) {
	var result struct{ SuccessfulFleetDeletions []struct{ FleetId string } }
	err := r.aws(ctx, r.pool.Region, "ec2", "delete-fleets", object{"FleetIds": []string{id}, "TerminateInstances": true}, &result)
	deleted[id] = err == nil && len(result.SuccessfulFleetDeletions) == 1 && result.SuccessfulFleetDeletions[0].FleetId == id
}

func missingSchedule(err error) bool {
	var serviceErr smithy.APIError
	return errors.As(err, &serviceErr) && serviceErr.ErrorCode() == "ResourceNotFoundException"
}

func (r run) finishSchedule(ctx context.Context, known map[string]bool, repair bool, savedARN string, report *cleanupReport) error {
	key := object{"Name": r.id}
	var s struct {
		Arn    string
		Target struct{ RoleArn, Arn, Input string }
	}
	get := func() error { return r.aws(ctx, r.pool.Region, "scheduler", "get-schedule", key, &s) }
	if savedARN != "" {
		err := get()
		if missingSchedule(err) {
			report.Schedule = "absent"
			return nil
		}
		if err != nil {
			return err
		}
		report.Schedule = "present"
		if !repair {
			return errors.New("deadline schedule still present")
		}
		if s.Arn != savedARN || s.Target.RoleArn != r.pool.SchedulerRole || !r.matchesTarget(s.Target.Arn, s.Target.Input, known) {
			return errOwnership
		}
	}
	err := r.aws(ctx, r.pool.Region, "scheduler", "delete-schedule", key, nil)
	if err != nil && !missingSchedule(err) {
		return err
	}
	if err = get(); missingSchedule(err) {
		report.Schedule = "absent"
		return nil
	}
	if err != nil {
		return err
	}
	report.Schedule = "present"
	return errors.New("deadline schedule still present")
}

func (r run) matchesTarget(arn, input string, known map[string]bool) bool {
	var target struct {
		InstanceIds []string
		Targets     []struct {
			Key    string
			Values []string
		}
		DocumentName string
	}
	if json.Unmarshal([]byte(input), &target) != nil {
		return false
	}
	switch arn {
	case "arn:aws:scheduler:::aws-sdk:ec2:terminateInstances":
		if len(target.InstanceIds) == 0 || len(target.InstanceIds) != len(known) {
			return false
		}
		seen := map[string]bool{}
		for _, id := range target.InstanceIds {
			if !known[id] || seen[id] {
				return false
			}
			seen[id] = true
		}
		return true
	case "arn:aws:scheduler:::aws-sdk:ssm:startAutomationExecution":
		return target.DocumentName == "AWS-TerminateEC2Instance" && len(target.Targets) == 1 && target.Targets[0].Key == "tag:UrdrRun" && slices.Equal(target.Targets[0].Values, []string{r.id})
	}
	return false
}
