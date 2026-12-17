package main

import (
	"context"
	"os"
	"os/exec"
)

// buildPayload builds only the binaries shipped to the test hosts.
func buildPayload(ctx context.Context, fdb bool) error {
	build := func(name, pkg string) error {
		cmd := exec.CommandContext(ctx, "go", "build", "-trimpath", "-o", output+name, pkg)
		cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0")
		cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
		return cmd.Run()
	}
	if err := build("agent", "./"+source+"node"); err != nil {
		return err
	}
	if !fdb {
		return build("load", "./tests/load")
	}
	cmd := exec.CommandContext(ctx, "bash", "capacity-build.sh")
	cmd.Dir = experiment
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	return cmd.Run()
}
