package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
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
