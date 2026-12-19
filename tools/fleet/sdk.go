package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/cloudformation"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/servicequotas"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"
)

var errFleetGone = errors.New("instant fleet record removed")

func cloud(ctx context.Context, region, service, action string, in object, out any) error {
	if service == "public" && action == "advisor" {
		return fetchAdvisor(ctx, out)
	}
	call, err := client(ctx, region)
	if err != nil {
		return err
	}
	return call(ctx, region, service, action, in, out)
}

var clients struct {
	sync.Mutex
	byRegion map[string]api
}

// client returns the one caller of a region, so that its credentials
// are resolved and refreshed in one place and not once per request.
func client(ctx context.Context, region string) (api, error) {
	clients.Lock()
	defer clients.Unlock()
	if call := clients.byRegion[region]; call != nil {
		return call, nil
	}
	// try repeats requests by what each action tolerates. The SDK would
	// repeat them all alike.
	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(region), config.WithRetryMaxAttempts(1))
	if err != nil {
		return nil, err
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	if clients.byRegion == nil {
		clients.byRegion = map[string]api{}
	}
	clients.byRegion[region] = sdk(cfg)
	return clients.byRegion[region], nil
}

const (
	// attemptLimit bounds one request that may be sent again. A stalled
	// connection then costs one attempt and not the caller's whole phase.
	attemptLimit = 15 * time.Second
	backoff      = 500 * time.Millisecond
	attempts     = 5
)

// once lists the actions that must not be sent again while the outcome
// of the first request is unknown: a second request could launch, start
// or run something twice. Every other action reads, or names exactly
// what it changes, and is safe to repeat.
var once = map[string]bool{"create-fleet": true, "create-stack": true, "send-command": true, "start-session": true}

// try sends one request until it is answered. A throttled request never
// ran and is always sent again. A request that failed in transit, got a
// server error or stalled for limit is sent again unless its action is
// listed in once. Waits double from pause, with jitter.
func try[T any](ctx context.Context, action string, limit, pause time.Duration, fn func(context.Context) (T, error)) (T, error) {
	for n := 1; ; n++ {
		c, cancel := ctx, context.CancelFunc(func() {})
		if !once[action] {
			c, cancel = context.WithTimeout(ctx, limit)
		}
		v, err := fn(c)
		stalled := c.Err() != nil && ctx.Err() == nil
		cancel()
		if err == nil {
			return v, nil
		}
		throttled := retry.IsErrorThrottles(retry.DefaultThrottles).IsErrorThrottle(err) == aws.TrueTernary
		unknown := stalled || retry.IsErrorRetryables(retry.DefaultRetryables).IsErrorRetryable(err) == aws.TrueTernary
		if n == attempts || ctx.Err() != nil || !throttled && (once[action] || !unknown) {
			return v, err
		}
		step := pause << (n - 1)
		if wait(ctx, step/2+rand.N(step/2+1)) != nil {
			return v, err
		}
	}
}

// invoke binds the recorded request format to SDK types. Reject unknown
// request fields rather than silently dropping a placement constraint.
func invoke[I, O, Opt any](ctx context.Context, fn func(context.Context, *I, ...func(*Opt)) (*O, error), in object) (object, error) {
	b, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	var input I
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&input); err != nil {
		return nil, err
	}
	response, err := fn(ctx, &input)
	if err != nil {
		return nil, err
	}
	b, err = json.Marshal(response)
	if err != nil {
		return nil, err
	}
	var page object
	err = json.Unmarshal(b, &page)
	return page, err
}
func sdk(cfg aws.Config) api {
	return func(ctx context.Context, region, service, action string, in object, out any) error {
		ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
		defer cancel()
		params := maps.Clone(in)
		var all object
		for {
			page, err := try(ctx, action, attemptLimit, backoff, func(ctx context.Context) (page object, err error) {
				switch service + "/" + action {
				case "cloudformation/describe-stacks":
					page, err = invoke(ctx, cloudformation.NewFromConfig(cfg).DescribeStacks, params)
				case "cloudformation/create-stack":
					page, err = invoke(ctx, cloudformation.NewFromConfig(cfg).CreateStack, params)
				case "cloudformation/delete-stack":
					page, err = invoke(ctx, cloudformation.NewFromConfig(cfg).DeleteStack, params)
				case "scheduler/list-schedules":
					page, err = invoke(ctx, scheduler.NewFromConfig(cfg).ListSchedules, params)
				case "sts/get-caller-identity":
					page, err = invoke(ctx, sts.NewFromConfig(cfg).GetCallerIdentity, params)
				case "ec2/describe-regions":
					page, err = invoke(ctx, ec2.NewFromConfig(cfg).DescribeRegions, params)
				case "ec2/describe-availability-zones":
					page, err = invoke(ctx, ec2.NewFromConfig(cfg).DescribeAvailabilityZones, params)
				case "ec2/describe-instance-type-offerings":
					page, err = invoke(ctx, ec2.NewFromConfig(cfg).DescribeInstanceTypeOfferings, params)
				case "ec2/describe-instance-types":
					page, err = invoke(ctx, ec2.NewFromConfig(cfg).DescribeInstanceTypes, params)
				case "ec2/describe-spot-instance-requests":
					page, err = invoke(ctx, ec2.NewFromConfig(cfg).DescribeSpotInstanceRequests, params)
				case "service-quotas/get-service-quota":
					page, err = invoke(ctx, servicequotas.NewFromConfig(cfg).GetServiceQuota, params)
				case "ec2/describe-subnets":
					page, err = invoke(ctx, ec2.NewFromConfig(cfg).DescribeSubnets, params)
				case "ec2/describe-spot-price-history":
					page, err = invoke(ctx, ec2.NewFromConfig(cfg).DescribeSpotPriceHistory, params)
				case "ec2/get-spot-placement-scores":
					page, err = invoke(ctx, ec2.NewFromConfig(cfg).GetSpotPlacementScores, params)
				case "ec2/create-fleet":
					page, err = invoke(ctx, ec2.NewFromConfig(cfg).CreateFleet, params)
				case "ec2/describe-instances":
					page, err = invoke(ctx, ec2.NewFromConfig(cfg).DescribeInstances, params)
				case "ec2/terminate-instances":
					page, err = invoke(ctx, ec2.NewFromConfig(cfg).TerminateInstances, params)
				case "ec2/delete-fleets":
					page, err = invoke(ctx, ec2.NewFromConfig(cfg).DeleteFleets, params)
				case "ec2/describe-fleets":
					page, err = invoke(ctx, ec2.NewFromConfig(cfg).DescribeFleets, params)
				case "ec2/describe-volumes":
					page, err = invoke(ctx, ec2.NewFromConfig(cfg).DescribeVolumes, params)
				case "scheduler/create-schedule":
					page, err = invoke(ctx, scheduler.NewFromConfig(cfg).CreateSchedule, params)
				case "scheduler/update-schedule":
					page, err = invoke(ctx, scheduler.NewFromConfig(cfg).UpdateSchedule, params)
				case "scheduler/get-schedule":
					page, err = invoke(ctx, scheduler.NewFromConfig(cfg).GetSchedule, params)
				case "scheduler/delete-schedule":
					page, err = invoke(ctx, scheduler.NewFromConfig(cfg).DeleteSchedule, params)
				case "ssm/describe-instance-information":
					page, err = invoke(ctx, ssm.NewFromConfig(cfg).DescribeInstanceInformation, params)
				case "ssm/send-command":
					page, err = invoke(ctx, ssm.NewFromConfig(cfg).SendCommand, params)
				case "ssm/get-command-invocation":
					page, err = invoke(ctx, ssm.NewFromConfig(cfg).GetCommandInvocation, params)
				case "ssm/start-session":
					page, err = invoke(ctx, ssm.NewFromConfig(cfg).StartSession, params)
				case "ssm/terminate-session":
					page, err = invoke(ctx, ssm.NewFromConfig(cfg).TerminateSession, params)
				default:
					err = fmt.Errorf("unsupported %s/%s", service, action)
				}
				return page, err
			})
			if err != nil {
				var apiErr smithy.APIError
				if action == "describe-stacks" && errors.As(err, &apiErr) && apiErr.ErrorCode() == "ValidationError" && strings.HasSuffix(apiErr.ErrorMessage(), "does not exist") {
					return errNoStack
				}
				if action == "describe-fleets" && errors.As(err, &apiErr) && strings.Contains(apiErr.ErrorCode(), "FleetIdDoesNotExist") {
					return errFleetGone
				}
				return fmt.Errorf("%s %s: %w", region, action, err)
			}
			if out == nil {
				return nil
			}
			if all == nil {
				all = page
			} else {
				for k, v := range page {
					if rows, ok := v.([]any); ok {
						prev, _ := all[k].([]any)
						all[k] = append(prev, rows...)
					}
				}
			}
			token, _ := page["NextToken"].(string)
			if token == "" {
				break
			}
			params["NextToken"] = token
		}
		b, err := json.Marshal(all)
		if err != nil {
			return err
		}
		return json.Unmarshal(b, out)
	}
}
