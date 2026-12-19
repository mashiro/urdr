package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const work = "/home/ubuntu/width"

type job struct {
	run
	nodes []instance
	paths map[string]string
	tx    transfer
}

func (j job) stop() time.Time { return j.start.Add(j.limit() - 5*time.Minute) }
func (j job) log(file, line string) {
	f, err := os.OpenFile(filepath.Join(j.root, file), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err == nil {
		defer func() { _ = f.Close() }()
		_, _ = fmt.Fprintln(f, time.Now().Unix(), line)
	}
}
func (j job) online(ctx context.Context, i int) error {
	id := j.nodes[i].InstanceId
	for {
		var info struct {
			InstanceInformationList []struct{ InstanceId, PingStatus string }
		}
		err := j.aws(ctx, j.pool.Region, "ssm", "describe-instance-information", object{"Filters": []object{{"Key": "InstanceIds", "Values": []string{id}}}}, &info)
		if err != nil {
			return err
		}
		for _, row := range info.InstanceInformationList {
			if row.InstanceId == id && row.PingStatus == "Online" {
				return nil
			}
		}
		if err = wait(ctx, j.pause); err != nil {
			return err
		}
	}
}
func (j job) command(ctx context.Context, i int, phase, script string) (string, error) {
	id := j.nodes[i].InstanceId
	var sent struct{ Command struct{ CommandId string } }
	end, _ := ctx.Deadline()
	timeout := strconv.Itoa(max(1, int(time.Until(end).Seconds())))
	params := map[string][]string{"commands": {"set -eu\n" + script}, "executionTimeout": {timeout}}
	err := j.aws(ctx, j.pool.Region, "ssm", "send-command", object{"Comment": phase, "DocumentName": "AWS-RunShellScript", "InstanceIds": []string{id}, "Parameters": params}, &sent)
	if err != nil {
		return "", err
	}
	key := sent.Command.CommandId
	if key == "" {
		return "", errors.New("missing command ID")
	}
	j.log(fmt.Sprintf("commands-%d.log", i), phase+" "+key)
	for {
		if err = wait(ctx, min(2*time.Second, j.pause)); err != nil {
			return "", err
		}
		var status struct {
			Status, StandardOutputContent, StandardErrorContent string
			ResponseCode                                        int
		}
		err = j.aws(ctx, j.pool.Region, "ssm", "get-command-invocation", object{"CommandId": key, "InstanceId": id}, &status)
		if err != nil {
			if strings.Contains(err.Error(), "InvocationDoesNotExist") {
				continue
			}
			return "", err
		}
		switch status.Status {
		case "Pending", "InProgress", "Delayed":
			continue
		case "Success":
			if status.ResponseCode == 0 {
				return strings.TrimSpace(status.StandardOutputContent), nil
			}
		}
		return "", fmt.Errorf("%s %s %.300s", key, status.Status, status.StandardErrorContent)
	}
}

// again runs fn up to n times while ctx lasts and returns its last error.
func again(ctx context.Context, n int, pause time.Duration, fn func() error) (err error) {
	for i := range n {
		if err = fn(); err == nil || i == n-1 || wait(ctx, pause) != nil {
			break
		}
	}
	return err
}
func (j job) each(ctx context.Context, name string, fn func(context.Context, int) error) error {
	var wg sync.WaitGroup
	errs := make([]error, len(j.nodes))
	for i, node := range j.nodes {
		wg.Go(func() {
			if err := fn(ctx, i); err != nil {
				errs[i] = fmt.Errorf("%s rank %d %s: %w", name, i, node.InstanceId, err)
				j.log("errors.log", errs[i].Error())
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}
func (j job) phase(ctx context.Context, d time.Duration, name string, fn func(context.Context, int) error) error {
	inner, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	return j.each(inner, name, fn)
}
func (j job) deploy(ctx context.Context, i int) error {
	path := j.paths[j.role(i)]
	sha, size, err := digest(path)
	if err != nil {
		return err
	}
	// The AMI supplies systemd-socket-activate. Bootstrap the Go binary
	// without a public listener or a preinstalled file server. A broken
	// session is expected now and then, so each try starts the listener
	// afresh and drops what an earlier try left.
	err = again(ctx, 3, j.pause, func() error {
		_, err := j.command(ctx, i, "bootstrap", fmt.Sprintf(`
install -d -m 700 -o ubuntu -g ubuntu %[1]s
systemctl stop width-upload 2>/dev/null || true
systemctl reset-failed width-upload 2>/dev/null || true
rm -f %[1]s/bundle
systemd-run --unit=width-upload --uid=ubuntu --working-directory=%[1]s /usr/bin/systemd-socket-activate --inetd --accept --listen=127.0.0.1:18987 -- /bin/sh -ec 'set -C; echo %[2]s; /usr/bin/head -c %[3]d >bundle; echo OK'`, work, sha, size))
		if err != nil {
			return err
		}
		return j.tx(ctx, j.nodes[i].InstanceId, 18987, path, true, size, sha)
	})
	if err != nil {
		return err
	}
	_, err = j.command(ctx, i, "install", fmt.Sprintf(`
systemctl stop width-upload
%scd %s
echo '%s  bundle' | sha256sum -c -
runuser -u ubuntu -- tar xzf bundle
rm bundle
runuser -u ubuntu -- env HOME=/home/ubuntu timeout 300 bash install.sh`, j.disk(i), work, sha))
	return err
}

// disk returns the commands that put a FoundationDB host's data
// directory on its instance store, so that no process shares a network
// volume. A host without such a disk fails the installation.
func (j job) disk(i int) string {
	if j.fdb == nil || j.role(i) != "log" && j.role(i) != "storage" {
		return ""
	}
	return fmt.Sprintf(`disk=$(lsblk -dno NAME,MODEL | awk '/Instance Storage/ {print "/dev/" $1; exit}')
test -b "$disk"
mkfs.ext4 -q -E nodiscard "$disk"
install -d %[1]s
mount -o defaults,noatime,discard "$disk" %[1]s
chown ubuntu:ubuntu %[1]s
`, j.fdb.DataDir)
}
func (j job) startNode(ctx context.Context, i int) error {
	var ips []string
	for _, n := range j.nodes {
		ips = append(ips, n.PrivateIpAddress)
	}
	_, err := j.command(ctx, i, "start", fmt.Sprintf(`systemd-run --unit=width --uid=ubuntu --working-directory=%s --setenv=HOME=/home/ubuntu --setenv=MISE_OFFLINE=1 --setenv=PGDATA=%s/pg --setenv=PGHOST=/tmp --setenv=PGUSER=postgres --setenv=SYSTEM_SQL=postgres --setenv=LD_LIBRARY_PATH=%s/client/usr/lib:%s/client/usr/lib/x86_64-linux-gnu --setenv=PATH=%s/client/usr/bin:/usr/local/bin:/usr/bin:/bin /bin/sh -ec 'if test -x ./mise; then exec ./mise exec -- ./agent "$@"; fi; exec ./agent "$@"' node %d %d %s`, work, work, work, work, work, i, j.stop().Unix(), strings.Join(ips, " ")))
	return err
}

// monitor waits for the workload to finish. One round that cannot reach
// a host says little, because Run Command itself stalls now and then, so
// only three rounds in a row count as a lost host.
func (j job) monitor(ctx context.Context) error {
	for missed := 0; ; {
		done := make([]bool, len(j.nodes))
		err := j.phase(ctx, 25*time.Second, "monitor", func(ctx context.Context, i int) error {
			state, err := j.command(ctx, i, "monitor", "cd "+work+"; systemctl is-active --quiet width; test ! -f failed; if test -f complete; then echo complete; else echo running; fi")
			if err != nil {
				return err
			}
			done[i] = state == "complete" || j.role(i) != "driver" && j.role(i) != "k6"
			return nil
		})
		if err != nil {
			if missed++; missed < 3 && ctx.Err() == nil {
				if err = wait(ctx, 2*j.pause); err != nil {
					return err
				}
				continue
			}
			_ = j.save("node-loss.json", object{"unconfirmed": err.Error()})
			return err
		}
		missed = 0
		all := true
		for _, v := range done {
			all = all && v
		}
		if all {
			return nil
		}
		if err = wait(ctx, 2*j.pause); err != nil {
			return err
		}
	}
}
func (j job) execute(ctx context.Context) (err error) {
	workCtx, cancel := context.WithDeadline(ctx, j.stop().Add(-3*time.Minute))
	defer cancel()
	// A signal stops the workload, but leave time for recovery before teardown.
	recovery, stop := context.WithDeadline(context.WithoutCancel(ctx), j.stop())
	defer stop()
	defer func() {
		err = errors.Join(err, ctx.Err())
		if err != nil {
			_ = j.phase(recovery, 20*time.Second, "diagnose", func(ctx context.Context, i int) error {
				text, e := j.command(ctx, i, "diagnose", "systemctl show width -p ActiveState -p Result || true; df -h /; ls -la "+work+" || true")
				if e != nil {
					return e
				}
				return os.WriteFile(filepath.Join(j.root, fmt.Sprintf("diagnostic-%d", i)), []byte(text), 0600)
			})
		}
	}()
	if err = j.phase(workCtx, 3*time.Minute, "online", j.online); err != nil {
		return err
	}
	if err = j.phase(workCtx, 400*time.Second, "install", j.deploy); err != nil {
		return err
	}
	err = j.phase(workCtx, 40*time.Second, "start", j.startNode)
	var wg sync.WaitGroup
	if err == nil {
		if j.fdb != nil {
			wg.Go(func() {
				tick := time.NewTicker(time.Minute)
				defer tick.Stop()
				for {
					select {
					case <-workCtx.Done():
						return
					case <-tick.C:
						if e := j.progress(workCtx); e != nil {
							j.log("errors.log", e.Error())
						}
					}
				}
			})
		}
		err = j.monitor(workCtx)
	}
	cancel()
	// Results are what the run was for. Collecting them may take all the
	// time that is left before teardown.
	result := j.capture(recovery)
	wg.Wait()
	return errors.Join(err, result, j.check())
}
