package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/mashiro/urdr/tools/fleet/internal/spec"
)

func (n host) standard(g *group) error {
	c := n.cart
	rank := n.rank
	db, apps := n.ips[:c.DB.Count], n.ips[c.DB.Count:c.DB.Count+c.App.Count]
	pool := max(8, min(64, 256/(3*c.App.Count)))
	switch {
	case rank < len(db):
		names := []string{"events"}
		if rank == 0 {
			names = append(names, "directory", "reports")
		}
		return n.postgres(g, max(300, 32+c.App.Count*(3*pool+4)), names...)
	case rank < len(db)+len(apps):
		for _, ip := range db {
			if err := ready(g.ctx, ip+":55432"); err != nil {
				return err
			}
		}
		if rank != len(db) {
			if err := ready(g.ctx, apps[0]+":8080"); err != nil {
				return err
			}
		}
		pass, err := os.ReadFile("password")
		if err != nil {
			return err
		}
		url := func(ip, name string) string {
			return fmt.Sprintf("postgres://postgres@%s:55432/%s?sslmode=disable&pool_max_conns=%d", ip, name, pool)
		}
		var events []string
		for _, ip := range db {
			events = append(events, url(ip, "events"))
		}
		env := []string{"PGPASSWORD=" + string(pass), "ADDR=" + n.ip() + ":8080", "LOAD_DIRECTORY_URL=" + url(db[0], "directory"), "REPORT_URL=" + url(db[0], "reports"), "LOAD_EVENT_URLS=" + strings.Join(events, " "), "OTEL_SDK_DISABLED=true"}
		if c.Otelop.Count > 0 {
			env = append(env, n.telemetry("urdr-load")...)
			env = append(env, "OTEL_TRACES_SAMPLER_ARG="+strconv.FormatFloat(c.Sample, 'g', -1, 64))
		}
		return g.start("app", []string{"./load"}, env...)
	case rank < len(db)+len(apps)+c.K6.Count:
		for _, ip := range apps {
			if err := ready(g.ctx, ip+":8080"); err != nil {
				return err
			}
		}
		offset := len(db) + len(apps)
		if err := barrier(g.ctx, n.ips[offset:offset+c.K6.Count], rank-offset); err != nil {
			return err
		}
		return runCart(g.ctx, c, rank-offset, apps)
	}
	return nil
}

// postgres starts a server that opens its network listener only once
// the named databases exist.
func (n host) postgres(g *group, connections int, names ...string) error {
	ctx := g.ctx
	if err := exec.CommandContext(ctx, "initdb", "--locale=C", "-E", "UTF8", "-U", "postgres", "--auth-local=trust", "--auth-host=scram-sha-256", "--pwfile=password").Run(); err != nil {
		return err
	}
	config, err := os.OpenFile(os.Getenv("PGDATA")+"/pg_hba.conf", os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(config, "host all postgres samenet scram-sha-256")
	_ = config.Close()
	if err != nil {
		return err
	}
	// Do not open the network listener until every database exists.
	if err = exec.CommandContext(ctx, "pg_ctl", "-l", "setup.log", "-o", "-k /tmp -p 55432 -h ''", "-w", "start").Run(); err != nil {
		return err
	}
	for _, name := range names {
		if err = exec.CommandContext(ctx, "createdb", "-p", "55432", name).Run(); err != nil {
			break
		}
	}
	stop := exec.Command("pg_ctl", "-m", "fast", "-w", "stop").Run()
	if err != nil {
		return err
	}
	if stop != nil {
		return stop
	}
	return g.start("postgres", []string{"postgres", "-k", "/tmp", "-p", "55432", "-h", n.ip(), "-c", fmt.Sprintf("max_connections=%d", connections)})
}
func runCart(ctx context.Context, c *spec.Cart, rank int, apps []string) error {
	log, err := os.Create("driver")
	if err != nil {
		return err
	}
	defer func() { _ = log.Close() }()
	ids := "0"
	if c.CommandIDs {
		ids = "1"
	}
	cmd := exec.CommandContext(ctx, "k6", "run", "-q", "--no-usage-report", "-e", fmt.Sprintf("GENERATOR=%d", rank), "-e", "APP_IPS="+strings.Join(apps, " "), "-e", "MODE="+c.Mode, "-e", "VUS="+c.VUs, "-e", "DURATION="+c.Duration, "-e", "COMMAND_IDS="+ids, "cart.js")
	cmd.Stdout, cmd.Stderr = log, log
	if err = os.WriteFile("start", []byte(strconv.FormatInt(time.Now().UnixMilli(), 10)), 0600); err != nil {
		return err
	}
	if err = cmd.Run(); err != nil {
		return err
	}
	return marker("complete")
}
func barrier(ctx context.Context, peers []string, rank int) error {
	if len(peers) == 1 {
		return nil
	}
	addr := peers[0] + ":17654"
	if rank > 0 {
		var conn net.Conn
		if err := until(ctx, func() bool { conn, _ = net.DialTimeout("tcp", addr, time.Second); return conn != nil }); err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
		defer stop()
		var b [1]byte
		if _, err := io.ReadFull(conn, b[:]); err != nil || b[0] != '1' {
			return fmt.Errorf("generator barrier failed")
		}
		return nil
	}
	ln, err := net.Listen("tcp4", addr)
	if err != nil {
		return err
	}
	defer func() { _ = ln.Close() }()
	stop := context.AfterFunc(ctx, func() { _ = ln.Close() })
	defer stop()
	pending := map[string]bool{}
	for _, ip := range peers[1:] {
		pending[ip] = true
	}
	var clients []net.Conn
	for len(pending) > 0 {
		conn, e := ln.Accept()
		if e != nil {
			return e
		}
		ip := conn.RemoteAddr().(*net.TCPAddr).IP.String()
		if !pending[ip] {
			_ = conn.Close()
			continue
		}
		delete(pending, ip)
		clients = append(clients, conn)
		defer func() { _ = conn.Close() }()
	}
	for _, conn := range clients {
		if _, err = io.WriteString(conn, "1"); err != nil {
			return err
		}
	}
	return nil
}
