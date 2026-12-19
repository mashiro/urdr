package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/smithy-go"
)

func TestSDK(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(b), "SingleAvailabilityZone=true") || !strings.Contains(string(b), "MinTargetCapacity=7") || !strings.Contains(string(b), "Action=CreateFleet") {
			t.Errorf("unexpected request %s", b)
		}
		_, _ = fmt.Fprint(w, "<CreateFleetResponse><fleetId>fleet-test</fleetId><fleetInstanceSet><item><instanceIds><item>i-1</item></instanceIds></item></fleetInstanceSet></CreateFleetResponse>")
	}))
	defer srv.Close()
	cfg := aws.Config{Region: "us-east-1", BaseEndpoint: &srv.URL, Credentials: aws.AnonymousCredentials{}, RetryMaxAttempts: 1}
	r := run{pool: pool{Template: "lt-1", Version: "1", Subnets: []string{"subnet-1"}}, id: "run"}
	var result receipt
	if err := sdk(cfg)(context.Background(), cfg.Region, "ec2", "create-fleet", r.order(kind, 7, "run"), &result); err != nil || result.FleetId != "fleet-test" || fmt.Sprint(result.Instances) != "[{[i-1]}]" {
		t.Fatal(err, result)
	}
}

func TestEmptyDisks(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, "<DescribeVolumesResponse><volumeSet/></DescribeVolumesResponse>")
	}))
	defer srv.Close()
	cfg := aws.Config{Region: "us-east-1", BaseEndpoint: &srv.URL, Credentials: aws.AnonymousCredentials{}, RetryMaxAttempts: 1}
	var out struct{ Volumes []object }
	if err := sdk(cfg)(t.Context(), cfg.Region, "ec2", "describe-volumes", object{}, &out); err != nil || out.Volumes == nil || len(out.Volumes) != 0 {
		t.Fatal(err, out)
	}
}

func TestStackSDK(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.FormValue("Action") {
		case "DescribeStacks":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprint(w, "<ErrorResponse><Error><Type>Sender</Type><Code>ValidationError</Code><Message>Stack with id urdr-load-vpc-1 does not exist</Message></Error></ErrorResponse>")
		case "CreateStack":
			if r.FormValue("Capabilities.member.1") != "CAPABILITY_IAM" || r.FormValue("TemplateBody") != stackTemplate {
				t.Error("missing template or IAM capability")
			}
			_, _ = fmt.Fprint(w, "<CreateStackResponse><CreateStackResult><StackId>id</StackId></CreateStackResult></CreateStackResponse>")
		default:
			t.Error(r.FormValue("Action"))
		}
	}))
	defer srv.Close()
	cfg := aws.Config{Region: "eu-west-1", BaseEndpoint: &srv.URL, Credentials: aws.AnonymousCredentials{}, RetryMaxAttempts: 1}
	call := sdk(cfg)
	if err := call(t.Context(), cfg.Region, "cloudformation", "describe-stacks", object{"StackName": "urdr-load-vpc-1"}, nil); err != errNoStack {
		t.Fatal(err)
	}
	var result struct{ StackId string }
	if err := call(t.Context(), cfg.Region, "cloudformation", "create-stack", object{"StackName": "urdr-load-vpc-1", "TemplateBody": stackTemplate, "Capabilities": []string{"CAPABILITY_IAM"}}, &result); err != nil || result.StackId != "id" {
		t.Fatal(err, result)
	}
}

func TestTry(t *testing.T) {
	throttle := &smithy.GenericAPIError{Code: "ThrottlingException"}
	timeout := &smithy.GenericAPIError{Code: "RequestTimeout"}
	denied := &smithy.GenericAPIError{Code: "AccessDeniedException"}
	for _, c := range []struct {
		name, action string
		errs         []error
		stall        bool
		calls        int
		ok           bool
	}{
		{"first", "send-command", nil, false, 1, true},
		// A throttled request never ran, so every action sends it again.
		{"throttled write", "send-command", []error{throttle, throttle}, false, 3, true},
		{"throttled launch", "create-fleet", []error{throttle}, false, 2, true},
		// An unknown outcome is only repeated where a repeat does no harm.
		{"unknown write", "send-command", []error{timeout}, false, 1, false},
		{"unknown launch", "create-fleet", []error{timeout}, false, 1, false},
		{"unknown read", "get-command-invocation", []error{timeout, timeout}, false, 3, true},
		{"unknown stop", "terminate-instances", []error{timeout}, false, 2, true},
		{"stalled read", "describe-instances", nil, true, 2, true},
		{"refused", "describe-instances", []error{denied}, false, 1, false},
		{"exhausted", "describe-instances", []error{throttle, throttle, throttle, throttle, throttle, throttle}, false, 5, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			calls := 0
			_, err := try(t.Context(), c.action, 20*time.Millisecond, time.Millisecond, func(ctx context.Context) (object, error) {
				calls++
				if c.stall && calls == 1 {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				if calls <= len(c.errs) {
					return nil, c.errs[calls-1]
				}
				return object{}, nil
			})
			if calls != c.calls || (err == nil) != c.ok {
				t.Fatal(calls, err)
			}
		})
	}
	// A canceled run stops at once.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	calls := 0
	if _, err := try(ctx, "describe-instances", time.Second, time.Second, func(context.Context) (object, error) {
		calls++
		return nil, throttle
	}); err == nil || calls != 1 {
		t.Fatal(calls, err)
	}
}

func TestServerError(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls++; calls == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = fmt.Fprint(w, "<DescribeVolumesResponse><volumeSet/></DescribeVolumesResponse>")
	}))
	defer srv.Close()
	cfg := aws.Config{Region: "us-east-1", BaseEndpoint: &srv.URL, Credentials: aws.AnonymousCredentials{}, RetryMaxAttempts: 1}
	var out struct{ Volumes []object }
	if err := sdk(cfg)(t.Context(), cfg.Region, "ec2", "describe-volumes", object{}, &out); err != nil || calls != 2 {
		t.Fatal(err, calls)
	}
}
