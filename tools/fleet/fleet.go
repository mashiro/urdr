// Command fleet runs distributed cart and FoundationDB load tests on Spot.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/mashiro/urdr/tools/fleet/internal/spec"
)

type object = map[string]any
type api func(context.Context, string, string, string, object, any) error

const kind = "c7i.xlarge"
const count = 7

type pool struct {
	Vpc, Image                                               string `json:",omitempty"`
	Region, Template, Version, SchedulerRole, AutomationRole string
	Subnets                                                  []string
	Types                                                    []string `json:"-"`
}

type instance struct {
	InstanceId, InstanceType, InstanceLifecycle, PrivateIpAddress, SubnetId string
	State                                                                   struct{ Name string }
	Placement                                                               struct{ AvailabilityZone string }
}
type receipt struct {
	FleetId   string
	Instances []struct{ InstanceIds []string }
	Errors    []json.RawMessage
}

type run struct {
	root, id string
	pool     pool
	aws      api
	start    time.Time
	pause    time.Duration
	cart     *spec.Cart
}

func (r run) save(name string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(r.root, name), b, 0600)
}

func (p pool) types() []string {
	if len(p.Types) > 0 {
		return p.Types
	}
	return []string{kind, kind, kind, kind, kind, kind, kind}
}
func (r run) limit() time.Duration {
	if r.cart != nil {
		return time.Hour
	}
	return 30 * time.Minute
}
func (r run) arm(ctx context.Context, ids []string) error {
	action, target := "create-schedule", "ssm:startAutomationExecution"
	params := object{
		"DocumentName": "AWS-TerminateEC2Instance", "TargetParameterName": "InstanceId",
		"Targets":        []object{{"Key": "tag:UrdrRun", "Values": []string{r.id}}},
		"MaxConcurrency": "7", "MaxErrors": "100%",
		"Parameters": object{"AutomationAssumeRole": []string{r.pool.AutomationRole}},
	}
	// After placement, target EC2 directly even for hosts that never join SSM.
	if len(ids) > 0 {
		action, target = "update-schedule", "ec2:terminateInstances"
		params = object{"InstanceIds": ids}
	}
	input, err := json.Marshal(params)
	if err != nil {
		return err
	}
	// One-time schedules have minute precision. Leave several minutes for delivery.
	at := r.start.UTC().Add(r.limit() - 3*time.Minute).Truncate(time.Minute)
	var result struct{ ScheduleArn string }
	err = r.aws(ctx, r.pool.Region, "scheduler", action, object{
		"Name": r.id, "ClientToken": r.id, "ScheduleExpression": "at(" + at.Format("2006-01-02T15:04:05") + ")",
		"FlexibleTimeWindow": object{"Mode": "OFF"}, "ActionAfterCompletion": "DELETE",
		"Target": object{"Arn": "arn:aws:scheduler:::aws-sdk:" + target,
			"RoleArn": r.pool.SchedulerRole, "Input": string(input)},
	}, &result)
	if err != nil {
		return err
	}
	if result.ScheduleArn == "" {
		return errors.New("missing schedule ARN")
	}
	return r.save(action+".json", result)
}

func (r run) request() object { return r.order(kind, count, r.id) }
func (r run) order(kind string, count int, token string) object {
	var overrides, tags []object
	for _, s := range r.pool.Subnets {
		overrides = append(overrides, object{"InstanceType": kind, "SubnetId": s})
	}
	for _, resource := range []string{"fleet", "instance", "volume"} {
		tags = append(tags, object{"ResourceType": resource, "Tags": []object{{"Key": "UrdrRun", "Value": r.id}}})
	}
	return object{
		"Type": "instant", "ClientToken": token, "TagSpecifications": tags,
		"TargetCapacitySpecification": object{"TotalTargetCapacity": count, "DefaultTargetCapacityType": "spot", "OnDemandTargetCapacity": 0},
		"SpotOptions":                 object{"MinTargetCapacity": count, "SingleAvailabilityZone": true, "SingleInstanceType": true, "AllocationStrategy": "capacity-optimized"},
		"LaunchTemplateConfigs":       []object{{"LaunchTemplateSpecification": object{"LaunchTemplateId": r.pool.Template, "Version": r.pool.Version}, "Overrides": overrides}},
	}
}

func (r run) inventory(ctx context.Context) ([]instance, error) {
	var result struct {
		Reservations []struct{ Instances []instance }
	}
	err := r.aws(ctx, r.pool.Region, "ec2", "describe-instances", object{"Filters": []object{{"Name": "tag:UrdrRun", "Values": []string{r.id}}}}, &result)
	var nodes []instance
	for _, res := range result.Reservations {
		nodes = append(nodes, res.Instances...)
	}
	slices.SortFunc(nodes, func(a, b instance) int { return strings.Compare(a.InstanceId, b.InstanceId) })
	return nodes, err
}

func wait(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

func (r run) ready(ctx context.Context, wanted map[string]string) ([]instance, error) {
	count := len(wanted)
	for {
		nodes, err := r.inventory(ctx)
		if err != nil {
			return nil, err
		}
		pending := len(nodes) < count
		seen := map[string]bool{}
		for i, n := range nodes {
			if i >= count || wanted[n.InstanceId] == "" || (i > 0 && nodes[i-1].InstanceId == n.InstanceId) ||
				n.InstanceType != wanted[n.InstanceId] || n.InstanceLifecycle != "spot" ||
				!slices.Contains(r.pool.Subnets, n.SubnetId) || n.Placement.AvailabilityZone == "" || n.Placement != nodes[0].Placement {
				return nil, errors.New("unexpected fleet membership or placement")
			}
			if n.State.Name == "pending" {
				pending = true
				continue
			}
			ip, err := netip.ParseAddr(n.PrivateIpAddress)
			if n.State.Name != "running" || err != nil || !ip.Is4() || seen[n.PrivateIpAddress] {
				return nil, errors.New("lost or invalid instance")
			}
			seen[n.PrivateIpAddress] = true
		}
		if !pending {
			return nodes, nil
		}
		if err := wait(ctx, r.pause); err != nil {
			return nil, err
		}
	}
}

func (r run) execute(ctx context.Context, work func(context.Context, []instance) error) (err error) {
	if err = r.arm(ctx, nil); err != nil {
		return err
	}
	var replies []receipt
	defer func() { err = errors.Join(err, r.cleanup(replies)) }()
	launch, cancel := context.WithDeadline(ctx, r.start.Add(5*time.Minute))
	defer cancel()
	// One order per distinct machine type. All subsequent orders use the
	// subnet chosen by the first order. Never replace a partial order.
	types := r.pool.types()
	wanted := map[string]string{}
	groups := map[string][]string{}
	var nodes []instance
	for _, machine := range types {
		if _, ok := groups[machine]; ok {
			continue
		}
		n := 0
		for _, t := range types {
			if t == machine {
				n++
			}
		}
		token := r.id
		if len(replies) > 0 {
			token += fmt.Sprintf("-%d", len(replies))
		}
		replies = append(replies, receipt{})
		reply := &replies[len(replies)-1]
		// A crash or lost response must not make an earlier receipt look complete.
		if err = r.save("fleet.json", replies); err != nil {
			return err
		}
		if err = r.aws(launch, r.pool.Region, "ec2", "create-fleet", r.order(machine, n, token), reply); err != nil {
			return err
		}
		if err = r.save("fleet.json", replies); err != nil {
			return err
		}
		if reply.FleetId == "" {
			return errors.New("unknown fleet ID")
		}
		for _, group := range reply.Instances {
			for _, id := range group.InstanceIds {
				if id == "" || wanted[id] != "" {
					return errors.New("duplicate or empty ID")
				}
				groups[machine] = append(groups[machine], id)
				wanted[id] = machine
			}
		}
		if len(groups[machine]) != n {
			return fmt.Errorf("received %d of %d instances", len(groups[machine]), n)
		}
		slices.Sort(groups[machine])
		nodes, err = r.ready(launch, wanted)
		if err != nil {
			return err
		}
		r.pool.Subnets = []string{nodes[0].SubnetId}
	}
	byID := map[string]instance{}
	for _, node := range nodes {
		byID[node.InstanceId] = node
	}
	ids := make([]string, len(types))
	for i, t := range types {
		ids[i] = groups[t][0]
		groups[t] = groups[t][1:]
		nodes[i] = byID[ids[i]]
	}
	if err = r.save("nodes.json", nodes); err != nil {
		return err
	}
	if err = r.arm(launch, ids); err != nil {
		return err
	}
	return work(ctx, nodes)
}
