package main

import (
	"context"
	"errors"
	"testing"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

type exitFixture struct {
	urdrv1connect.ClusterServiceHandler
	result    *v.CommitDecisionResponse
	err       error
	completed bool
}

func (f *exitFixture) CommitDecision(context.Context, *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	f.completed = true
	return f.result, f.err
}

func TestExitBoundary(t *testing.T) {
	for _, tc := range []struct {
		id     string
		replay bool
		err    error
		want   bool
	}{
		{"app/1", false, nil, true},
		{"app/2", false, nil, false},
		{"app/1", true, nil, false},
		{"app/1", false, errors.New("failed"), false},
	} {
		f := &exitFixture{result: v.CommitDecisionResponse_builder{Version: 1, Token: "token", Replayed: tc.replay}.Build(), err: tc.err}
		exited := false
		h := exitGateway{f, "token", func(code int) {
			if !f.completed || code != 42 {
				t.Fatal("wrong exit boundary")
			}
			exited = true
		}}
		out, err := h.CommitDecision(t.Context(), v.CommitDecisionRequest_builder{CommandId: tc.id}.Build())
		if exited != tc.want || out != f.result || err != tc.err {
			t.Fatal(tc, exited, out, err)
		}
	}
}
