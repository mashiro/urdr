package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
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
}

func newGroup(ctx context.Context) *group {
	ctx, cancel := context.WithCancelCause(ctx)
	return &group{ctx: ctx, cancel: cancel}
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
			if err != nil && (c.name == "storage" || c.name == "transaction") {
				var x *exec.ExitError
				if errors.As(err, &x) && x.Sys().(syscall.WaitStatus).Signal() == syscall.SIGTERM {
					err = nil
				}
			}
			if e != nil || err != nil {
				g.err = errors.Join(g.err, fmt.Errorf("stop %s: %v %v", c.name, e, err))
			}
		case <-time.After(35 * time.Second):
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

// relay puts k6's scenario clock ahead of receipts already emitted by other VUs.
func relay(src io.Reader, dst io.Writer) error {
	scanner := bufio.NewScanner(src)
	var pending []string
	started := false
	for scanner.Scan() {
		s := scanner.Text()
		if !started && !strings.HasPrefix(s, "START ") {
			pending = append(pending, s)
			continue
		}
		if _, err := fmt.Fprintln(dst, s); err != nil {
			return err
		}
		if !started {
			started = true
			for _, row := range pending {
				if _, err := fmt.Fprintln(dst, row); err != nil {
					return err
				}
			}
			pending = nil
		}
	}
	if !started {
		return errors.New("missing k6 start")
	}
	return scanner.Err()
}
func (n host) generate(ctx context.Context) error {
	if err := exec.CommandContext(ctx, "k6", "inspect", "-e", "RATE=512", "-e", "BASE=65536", "capacity.js").Run(); err != nil {
		return err
	}
	base := 65536
	for _, rate := range []int{512, 640, 768, 896, 1024, 1280} {
		var conn net.Conn
		if err := until(ctx, func() bool { conn, _ = net.DialTimeout("tcp", n.ips[5]+":8700", time.Second); return conn != nil }); err != nil {
			return err
		}
		err := n.generateStage(ctx, conn, rate, base)
		_ = conn.Close()
		if err != nil {
			return err
		}
		base += rate * 50
	}
	return nil
}
func (n host) generateStage(ctx context.Context, conn net.Conn, rate, base int) error {
	if err := conn.SetDeadline(time.Now().Add(100 * time.Second)); err != nil {
		return err
	}
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil || line != fmt.Sprintf("earlythree %d %d\n", rate, base) {
		return fmt.Errorf("wrong k6 request %q", line)
	}
	cmd := exec.CommandContext(ctx, "k6", "run", "-q", "--no-usage-report", "--out", "opentelemetry", "--tag", "generator=6", "--tag", "phase=earlythree", "--tag", fmt.Sprintf("rate=%d", rate), "--log-format", "raw", "--console-output", "/dev/stdout", "capacity.js")
	cmd.Env = append(os.Environ(), "APP=http://"+n.ips[5]+":8080", fmt.Sprintf("RATE=%d", rate), fmt.Sprintf("BASE=%d", base), "K6_OTEL_SERVICE_NAME=urdr-k6", "K6_OTEL_GRPC_EXPORTER_ENDPOINT="+n.endpoint(), "K6_OTEL_GRPC_EXPORTER_INSECURE=true", "K6_OTEL_EXPORT_INTERVAL=1s")
	cmd.Stderr = os.Stderr
	src, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err = cmd.Start(); err != nil {
		return err
	}
	if err = relay(src, conn); err != nil {
		_ = cmd.Process.Kill()
	}
	return errors.Join(err, cmd.Wait())
}
