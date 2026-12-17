package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr/store"
)

func TestReadEndpoint(t *testing.T) {
	for _, mode := range []string{"serial", "parallel", "combined"} {
		for _, down := range []bool{false, true} {
			name := fmt.Sprintf("%s-down-%t", mode, down)
			t.Run(name, func(t *testing.T) {
				a, urlA := startRecoveryGateway(t, name, "A")
				b, urlB := startRecoveryGateway(t, name, "B")
				if down {
					if err := b.Process.Kill(); err != nil {
						t.Fatal(err)
					}
					if b.Wait() == nil {
						t.Fatal("expected B stop")
					}
					t.Log("B stopped")
				}
				p := newEndpoint(urlA, urlB)
				server := httptest.NewServer(p)
				defer server.Close()
				app := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestEndpointApp$", "-test.v", "-test.timeout=15s")
				app.Env = append(os.Environ(), "ENDPOINT_URL="+server.URL, "ENDPOINT_CASE="+name)
				app.Stdout, app.Stderr = os.Stdout, os.Stderr
				if err := app.Run(); err != nil {
					t.Error(err)
				}
				server.Close()
				if err := a.Wait(); err == nil || a.ProcessState.ExitCode() != 42 {
					t.Fatal("A exit", err)
				}
				t.Log("A exited 42")
				g, err := open("recovery-"+name, "cart", "recover-"+name, 1)
				if err != nil {
					t.Fatal(err)
				}
				auditNative(t, g, 1)
				t.Log("head=counter=history=log=1 outcomes=3")
				checkRoutes(t, p, mode, down)
			})
		}
	}
}

type endpointTrace struct {
	recoveryTrace
	lost int
}

func (r *endpointTrace) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := r.recoveryTrace.RoundTrip(req)
	if resp != nil {
		fmt.Println("client", path.Base(req.URL.Path), resp.StatusCode)
		if req.URL.Path == commitPath && resp.StatusCode == http.StatusBadGateway {
			r.lost++
		}
	}
	return resp, err
}

func TestEndpointApp(t *testing.T) {
	url, name := os.Getenv("ENDPOINT_URL"), os.Getenv("ENDPOINT_CASE")
	if url == "" {
		t.Skip("child only")
	}
	mode, _, _ := strings.Cut(name, "-")
	trace := &endpointTrace{recoveryTrace: recoveryTrace{calls: map[string]int{}}}
	cmd := nativeCommand(url, mode, nativeHTTP{base: trace})
	t.Log("App", os.Getpid(), url, name)
	if _, err := cmd.Execute(t.Context(), item("A", "empty", "empty")); err != nil {
		t.Fatal(err)
	}
	if _, err := cmd.Execute(t.Context(), item("A", "reject", "reject")); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal(err)
	}
	clear(trace.calls)
	res, err := cmd.Execute(t.Context(), item("A", "1", "sku"))
	retries := trace.calls[lookupPath] + trace.calls[bothPath] - 1
	t.Log("App", os.Getpid(), url, "app/1", res, err, "retries", retries, trace.calls)
	if trace.calls[commitPath] != 1 || trace.lost != 1 {
		t.Error("expected one commit with HTTP 502")
	}
	if strings.HasSuffix(name, "-true") {
		if retries != 4 || connect.CodeOf(err) != connect.CodeUnavailable {
			t.Error("expected retry exhaustion")
		}
		return
	}
	token := store.ScopePosition("recover-"+name, store.EventKey{Seq: 1}.String())
	if retries != 1 || err != nil || res.Version != 1 || res.Token != token || res.State != 2 {
		t.Error("wrong recovery")
	}
}

func checkRoutes(t *testing.T, p *passiveEndpoint, mode string, down bool) {
	t.Helper()
	commits, lookups, histories := 0, 0, 0
	initial := map[string]int{}
	lookup := lookupPath
	if mode == "combined" {
		lookup = bothPath
	}
	for _, r := range p.routes {
		t.Log(r.peer, path.Base(r.rpc), r.status, r.err)
		if r.peer == "A" {
			initial[r.rpc]++
			if r.rpc == commitPath {
				commits++
			}
			if r.err != nil {
				if r.rpc != commitPath || commits != 3 || r.status != 502 || r.err != io.EOF {
					t.Error("unexpected A failure", r)
				}
			} else if commits >= 3 || r.status != 200 {
				t.Error("unexpected A response", r)
			}
			continue
		}
		if commits != 3 {
			t.Error("early switch")
		}
		switch r.rpc {
		case lookup:
			lookups++
		case historyPath:
			histories++
		default:
			t.Error("unexpected B request", r)
		}
		if r.rpc == historyPath && mode == "parallel" && errors.Is(r.err, context.Canceled) {
			continue
		}
		if down {
			if r.status != 502 || r.err == nil {
				t.Error("expected B failure")
			}
		} else if r.status != 200 || r.err != nil {
			t.Error("expected B success")
		}
	}
	if initial[lookup] != 3 || initial[historyPath] != map[string]int{"serial": 3, "combined": 0, "parallel": 3}[mode] {
		t.Error("wrong initial reads", initial)
	}
	if commits != 3 || (!down && (lookups != 1 || histories < 1)) || (down && lookups != 4) {
		t.Error("wrong routes", commits, lookups, histories)
	}
}
