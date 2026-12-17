package main

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	loadv1 "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
)

func TestAddItemErrors(t *testing.T) {
	live := t.Context()
	canceled, cancel := context.WithCancel(live)
	cancel()
	expired, stop := context.WithDeadline(live, time.Now().Add(-time.Second))
	defer stop()
	remote := func(code connect.Code) error {
		return fmt.Errorf("wrapped: %w", connect.NewError(code, "private").WithDetail(&connect.ErrorDetail{Type: "private", Value: []byte("private")}).WithRemote())
	}
	for _, tc := range []struct {
		name    string
		ctx     context.Context
		err     error
		message string
	}{
		{"conflict", live, remote(connect.CodeAborted), "cart version conflict"},
		{"offline", live, remote(connect.CodeUnavailable), "cart storage unavailable"},
		{"invalid", live, remote(connect.CodeInvalidArgument), "invalid item command"},
		{"internal", live, remote(connect.CodeInternal), ""},
		{"unknown", live, remote(connect.CodeUnknown), ""},
		{"local", live, connect.NewError(connect.CodeUnavailable, "local"), ""},
		{"canceled", canceled, remote(connect.CodeAborted), ""},
		{"deadline", expired, remote(connect.CodeUnavailable), ""},
		{"plain", live, context.Canceled, ""},
		{"success", live, nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var s server
			s.exposeStorageErrors = true
			s.AddItemHandler = func(context.Context, *loadv1.AddItemRequest) (*loadv1.AddItemResponse, error) { return nil, tc.err }
			_, err := s.AddItem(tc.ctx, nil)
			if tc.message == "" {
				if err != tc.err {
					t.Fatal("pass-through changed")
				}
				return
			}
			local, ok := err.(*connect.Error)
			if !ok || local.IsRemote() || local.Code() != connect.CodeOf(tc.err) || local.Message() != tc.message || len(local.Details()) != 0 {
				t.Fatal("expected sanitized local verdict")
			}
			if local.Code() != connect.CodeInvalidArgument {
				if errors.Unwrap(err) != nil {
					t.Fatal("retained upstream cause")
				}
				s.exposeStorageErrors = false
				if _, err := s.AddItem(tc.ctx, nil); err != tc.err {
					t.Fatal("default behavior changed")
				}
			}
		})
	}
}
