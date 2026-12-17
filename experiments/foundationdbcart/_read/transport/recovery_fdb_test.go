package main

import (
	"bufio"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/store"
)

func TestReadRecovery(t *testing.T) {
	for _, mode := range []string{"serial", "parallel", "combined"} {
		t.Run(mode, func(t *testing.T) {
			a, urlA := startRecoveryGateway(t, mode, "A")
			_, urlB := startRecoveryGateway(t, mode, "B")
			app := func(role, url string) {
				cmd := recoveryChild(t, mode, role, url)
				cmd.Stdout = os.Stdout
				if err := cmd.Run(); err != nil {
					t.Fatal(role, err)
				}
			}
			app("loss", urlA)
			if err := a.Wait(); err == nil || a.ProcessState.ExitCode() != 42 {
				t.Fatal("A exit", err)
			}
			t.Log("A exited 42")
			g, err := open("recovery-"+mode, "cart", "recover-"+mode, 1)
			if err != nil {
				t.Fatal(err)
			}
			auditNative(t, g, 1)
			t.Log("before B: head=counter=history=log=1 outcomes=3")
			app("restore", urlB)
			auditNative(t, g, 2)
			t.Log("after B: head=counter=history=log=2 outcomes=4")
		})
	}
}

func TestRecoveryChild(t *testing.T) {
	role, mode := os.Getenv("RECOVERY_ROLE"), os.Getenv("READ_MODE")
	source := "recover-" + mode
	switch role {
	case "":
		t.Skip("child only")
	case "A", "B":
		g, err := open("recovery-"+mode, "cart", source, 1)
		if err != nil {
			t.Fatal(err)
		}
		var service urdrv1connect.ClusterServiceHandler = g
		if role == "A" {
			service = exitGateway{g, g.position(0, 1), os.Exit}
		}
		server := httptest.NewServer(privateHandler(connect.NewServer(), service, g.readBoth, connecthttp.WithReadMaxBytes(1<<20)))
		defer server.Close()
		fmt.Println("READY", server.URL)
		<-t.Context().Done()
	case "loss", "restore":
		t.Log(role, mode, os.Getpid())
		run := func(key, sku string, n uint64, want connect.Code, commits int) {
			t.Helper()
			trace := &recoveryTrace{calls: map[string]int{}}
			h := nativeHTTP{base: trace}
			if mode == "parallel" && commits > 0 {
				// A serial implementation could never release this lookup.
				started := make(chan struct{}, 1)
				h.before = func(r *http.Request) {
					switch r.URL.Path {
					case historyPath:
						started <- struct{}{}
					case lookupPath:
						<-started
					}
				}
			}
			cmd := nativeCommand(os.Getenv("RECOVERY_URL"), mode, h)
			res, err := cmd.Execute(t.Context(), item("A", key, sku))
			t.Log(key, sku, res, err, trace.calls)
			if trace.calls[commitPath] != commits {
				t.Fatal("unexpected commit count")
			}
			if want == 0 {
				token := ""
				if n > 0 {
					token = store.ScopePosition(source, store.EventKey{Seq: n}.String())
				}
				if err != nil || res.Version != n || res.Token != token || res.State != cart(n*2) {
					t.Fatal("wrong result")
				}
			} else if connect.CodeOf(err) != want || want == connect.CodeFailedPrecondition && err.Error() != "failed_precondition: 0" {
				t.Fatal("wrong error", err)
			}
			if want == connect.CodeUnavailable {
				wantHistory := map[string]int{"serial": 1, "parallel": 5, "combined": 0}
				if !trace.noReply || trace.calls[lookupPath]+trace.calls[bothPath] != 5 || trace.calls[historyPath] != wantHistory[mode] {
					t.Fatal("missing lost response or retries")
				}
			}
			if mode == "combined" {
				if trace.calls[bothPath] == 0 || trace.calls[lookupPath] != 0 {
					t.Fatal("wrong combined path")
				}
			} else if trace.calls[lookupPath] == 0 || trace.calls[bothPath] != 0 || commits > 0 && trace.calls[historyPath] == 0 {
				t.Fatal("wrong read path")
			}
		}
		if role == "loss" {
			run("empty", "empty", 0, 0, 1)
			run("reject", "reject", 0, connect.CodeFailedPrecondition, 1)
			run("1", "sku", 0, connect.CodeUnavailable, 1)
		} else {
			run("1", "sku", 1, 0, 0)
			run("2", "sku", 2, 0, 1)
			run("1", "sku", 1, 0, 0)
			run("1", "changed", 0, connect.CodeInvalidArgument, 0)
			run("empty", "empty", 0, 0, 0)
			run("reject", "reject", 0, connect.CodeFailedPrecondition, 0)
		}
	default:
		t.Fatal(role)
	}
}

type recoveryTrace struct {
	mu      sync.Mutex
	calls   map[string]int
	noReply bool
}

func (r *recoveryTrace) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(req)
	r.mu.Lock()
	defer r.mu.Unlock()
	p := req.URL.Path
	r.calls[p]++
	if err != nil {
		fmt.Println(path.Base(p), err)
		if p == commitPath && resp == nil {
			r.noReply = true
		}
	}
	return resp, err
}

func recoveryChild(t *testing.T, mode, role, url string) *exec.Cmd {
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRecoveryChild$", "-test.v", "-test.timeout=30s")
	cmd.Env = append(os.Environ(), "RECOVERY_ROLE="+role, "READ_MODE="+mode, "RECOVERY_URL="+url)
	cmd.Stderr = os.Stderr
	return cmd
}

func startRecoveryGateway(t *testing.T, mode, role string) (*exec.Cmd, string) {
	cmd := recoveryChild(t, mode, role, "")
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	scanner := bufio.NewScanner(pipe)
	for scanner.Scan() {
		if url, ok := strings.CutPrefix(scanner.Text(), "READY "); ok {
			t.Log(role, cmd.Process.Pid, url)
			return cmd, url
		}
	}
	t.Fatal("gateway failed", role, scanner.Err())
	return nil, ""
}
