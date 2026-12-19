package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"
)

type child struct {
	name string
	proc *os.Process
	done chan error
}
type group struct {
	ctx      context.Context
	cancel   context.CancelCauseFunc
	children []child
	err      error
	// grace is how long a child may take to exit before it is killed.
	grace time.Duration
}

func newGroup(ctx context.Context) *group {
	ctx, cancel := context.WithCancelCause(ctx)
	return &group{ctx: ctx, cancel: cancel, grace: 35 * time.Second}
}
func (g *group) start(name string, args []string, env ...string) error {
	if err := context.Cause(g.ctx); err != nil {
		return err
	}
	log, err := os.Create(name + ".log")
	if err != nil {
		return err
	}
	defer func() { _ = log.Close() }()
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Stdout, cmd.Stderr = log, log
	cmd.Env = append(os.Environ(), env...)
	if err = cmd.Start(); err != nil {
		return err
	}
	c := child{name, cmd.Process, make(chan error, 1)}
	g.children = append(g.children, c)
	go func() {
		err := cmd.Wait()
		g.cancel(fmt.Errorf("%s exited early: %v", name, err))
		c.done <- err
	}()
	return nil
}
func (g *group) stop() error {
	if len(g.children) == 0 {
		return g.err
	}
	// Stop dependents first. The receiver has a separate lifecycle.
	for i := len(g.children) - 1; i >= 0; i-- {
		c := g.children[i]
		e := c.proc.Signal(syscall.SIGTERM)
		select {
		case err := <-c.done:
			// fdbserver exits by the signal that stops it.
			if err != nil && strings.HasPrefix(c.name, "fdb-") {
				var x *exec.ExitError
				if errors.As(err, &x) && x.Sys().(syscall.WaitStatus).Signal() == syscall.SIGTERM {
					err = nil
				}
			}
			if e != nil || err != nil {
				g.err = errors.Join(g.err, fmt.Errorf("stop %s: %v %v", c.name, e, err))
			}
		case <-time.After(g.grace):
			_ = c.proc.Kill()
			g.err = errors.Join(g.err, <-c.done)
			g.err = errors.Join(g.err, fmt.Errorf("stop timeout: %s", c.name))
		}
	}
	g.children = nil
	return g.err
}
func until(ctx context.Context, check func() bool) error {
	for !check() {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(250 * time.Millisecond):
		}
	}
	return context.Cause(ctx)
}
func ready(ctx context.Context, addr string) error {
	return until(ctx, func() bool {
		if strings.HasPrefix(addr, "http") {
			c := http.Client{Timeout: time.Second}
			resp, err := c.Get(addr)
			if err != nil {
				return false
			}
			_ = resp.Body.Close()
			return resp.StatusCode == 200
		}
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return true
	})
}
