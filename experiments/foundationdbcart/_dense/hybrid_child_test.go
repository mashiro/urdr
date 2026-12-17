//go:build densesystem

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

type hybridWriteTimes [8]atomic.Int64

func (p *hybridWriteTimes) record(c *writeClock, out *v.CommitDecisionResponse, err error) {
	if err != nil {
		p[7].Add(1)
		return
	}
	if out == nil || out.GetToken() == "" {
		return
	}
	if c.committed.IsZero() {
		if out.GetReplayed() {
			p[5].Add(1)
		} else {
			p[6].Add(1)
		}
		return
	}
	p[0].Add(1)
	p[1].Add(int64(c.attempts))
	p[2].Add(int64(c.read.Sub(c.start)))
	p[3].Add(int64(c.staged.Sub(c.read)))
	p[4].Add(int64(c.committed.Sub(c.staged)))
}
func (p *hybridWriteTimes) take() (r [8]int64) {
	for i := range r {
		r[i] = p[i].Swap(0)
	}
	return r
}

// TestHybridChild serves the same Connect handler on a dedicated FDB
// client network thread. Only timing counters cross the control pipe.
func TestHybridChild(t *testing.T) {
	serveHybridChild(t, func(rpc *readCounts) http.Handler {
		if os.Getenv("HYBRID_VECTOR") == "1" {
			return vectorHandler(rpc)
		}
		return handler(rpc)
	})
}

func serveHybridChild(t *testing.T, bind func(*readCounts) http.Handler) {
	domain := os.Getenv("HYBRID_DOMAIN")
	if domain == "" {
		t.Skip()
	}
	shards, err := strconv.Atoi(os.Getenv("HYBRID_SHARDS"))
	if err != nil {
		t.Fatal(err)
	}
	var remote *net.TCPConn
	if host := os.Getenv("HYBRID_LISTEN"); host != "" {
		ip := net.ParseIP(host)
		if ip == nil || !ip.IsPrivate() {
			t.Fatal("expected a private interface", host)
		}
		l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: ip, Port: 9091})
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		if err := l.SetDeadline(time.Now().Add(120 * time.Second)); err != nil {
			t.Fatal(err)
		}
		remote, err = l.AcceptTCP()
		if err != nil {
			t.Fatal(err)
		}
		defer remote.Close()
	}
	g, err := open(domain, "cart", os.Getenv("HYBRID_SOURCE"), shards)
	if err != nil {
		t.Fatal(err)
	}
	var p hybridWriteTimes
	rpc := &readCounts{gateway: g, observeWrite: p.record}
	var input io.Reader = os.Stdin
	var enc *json.Encoder
	var server *httptest.Server
	if remote != nil {
		// Expose only the address on the isolated shop network.
		listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: remote.LocalAddr().(*net.TCPAddr).IP})
		if err != nil {
			t.Fatal(err)
		}
		server = &httptest.Server{Listener: listener, Config: &http.Server{Handler: bind(rpc)}}
		server.Start()
		defer server.Close()
		input = remote
		enc = json.NewEncoder(remote)
		if err := enc.Encode(serviceHello{shopIdentity{domain, g.source, shards}, listener.Addr().(*net.TCPAddr).Port}); err != nil {
			t.Fatal(err)
		}
	} else {
		server = httptest.NewServer(bind(rpc))
		defer server.Close()
		file := os.NewFile(3, "counters")
		defer file.Close()
		enc = json.NewEncoder(file)
		if err := enc.Encode(server.URL); err != nil {
			t.Fatal(err)
		}
	}
	in := bufio.NewScanner(input)
	for in.Scan() {
		if remote != nil && in.Text() == "cpu" {
			data, err := os.ReadFile("/sys/fs/cgroup/cpu.stat")
			if err != nil {
				t.Fatal(err)
			}
			if err := sendServiceCPU(remote, data); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if in.Text() != "sample" {
			t.Fatal("invalid sampling request")
		}
		if err := enc.Encode(p.take()); err != nil {
			t.Fatal(err)
		}
	}
	if err := in.Err(); err != nil {
		t.Fatal(err)
	}
	server.Close()
	if err := enc.Encode([3]int64{int64(rpc.lookups.Load()), int64(rpc.histories.Load()), int64(rpc.commits.Load())}); err != nil {
		t.Fatal(err)
	}
}

type childGateway struct {
	remote *net.TCPConn
	url    string
	cmd    *exec.Cmd
	in     io.WriteCloser
	stats  *json.Decoder
}

func startGateway(t *testing.T, g *gateway) *childGateway {
	return startHybridChild(t, g, "TestHybridChild")
}

func startAppChild(t *testing.T, g *gateway) *childGateway {
	return startHybridChild(t, g, "TestHybridAppChild")
}

func startHybridChild(t *testing.T, g *gateway, name string) *childGateway {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+name+"$")
	if arg, err := profileArgument(os.Getenv("HYBRID_PROFILE_DIR")); err != nil {
		t.Fatal(err)
	} else if arg != "" {
		cmd.Args = append(cmd.Args, arg)
	}
	cmd.Env = append(os.Environ(), "HYBRID_DOMAIN="+g.domain, "HYBRID_SOURCE="+g.source, "HYBRID_SHARDS="+strconv.Itoa(g.shards))
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	t.Cleanup(func() { r.Close() })
	cmd.ExtraFiles = []*os.File{w}
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	c := &childGateway{cmd: cmd, in: in, stats: json.NewDecoder(r)}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	w.Close()
	t.Cleanup(func() {
		if c.in != nil {
			c.finish(t)
		}
	})
	if err := c.stats.Decode(&c.url); err != nil {
		t.Fatal(err)
	}
	return c
}

func (c *childGateway) take(t *testing.T) (r [8]int64) {
	if _, err := fmt.Fprintln(c.in, "sample"); err != nil {
		t.Fatal(err)
	}
	if err := c.stats.Decode(&r); err != nil {
		t.Fatal(err)
	}
	return r
}

func (c *childGateway) finish(t *testing.T) (r [3]int64) {
	t.Helper()
	if c.remote != nil {
		c.in = nil
		if err := errors.Join(c.remote.CloseWrite(), c.stats.Decode(&r), c.remote.Close()); err != nil {
			t.Fatal(err)
		}
		return r
	}
	e := c.in.Close()
	c.in = nil
	if err := errors.Join(e, c.stats.Decode(&r), c.cmd.Wait()); err != nil {
		t.Fatal(err)
	}
	return r
}

// remoteApp uses one control connection for sampling and graceful
// shutdown. Only the generated Connect client sends cart requests.
func remoteApp(t *testing.T, host string, g *gateway) *childGateway {
	t.Helper()
	conn, err := net.DialTimeout("tcp4", net.JoinHostPort(host, "9091"), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(120 * time.Second)); err != nil {
		t.Fatal(err)
	}
	c := &childGateway{remote: conn.(*net.TCPConn), in: conn, stats: json.NewDecoder(conn)}
	var hello serviceHello
	if err := c.stats.Decode(&hello); err != nil {
		t.Fatal(err)
	}
	c.url, err = hello.endpoint(host, shopIdentity{g.domain, g.source, g.shards})
	if err != nil {
		t.Fatal(err)
	}

	return c
}
