//go:build densesystem

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strconv"
	"testing"
)

func TestHybridEndpoint(t *testing.T) {
	want := shopIdentity{"shop", "source", 2}
	peer := serviceHello{want, 32100}
	if url, err := peer.endpoint("172.30.0.3", want); err != nil || url != "http://172.30.0.3:32100" {
		t.Fatal(url, err)
	}
	for _, bad := range []serviceHello{
		{shopIdentity{"other", "source", 2}, 32100},
		{shopIdentity{"shop", "other", 2}, 32100},
		{shopIdentity{"shop", "source", 1}, 32100},
		{want, 0}, {want, 65536},
	} {
		if _, err := bad.endpoint("172.30.0.3", want); err == nil {
			t.Fatal(bad)
		}
	}
}

type shopIdentity struct {
	Domain, Source string
	Shards         int
}

type serviceHello struct {
	Shop shopIdentity
	Port int
}

func (h serviceHello) endpoint(host string, want shopIdentity) (string, error) {
	if h.Shop != want || h.Port < 1 || h.Port > 65535 {
		return "", fmt.Errorf("unexpected cart service %+v, want %+v", h, want)
	}
	return "http://" + net.JoinHostPort(host, strconv.Itoa(h.Port)), nil
}

func TestHybridServiceCPU(t *testing.T) {
	var b bytes.Buffer
	if err := sendServiceCPU(&b, []byte("usage_usec 25\nnr_periods 2\nnr_throttled 1\nthrottled_usec 9\n")); err != nil {
		t.Fatal(err)
	}
	var cpu [4]int64
	if err := json.NewDecoder(&b).Decode(&cpu); err != nil || cpu != [4]int64{25, 2, 1, 9} {
		t.Fatal(cpu, err)
	}
	if err := sendServiceCPU(&b, []byte("usage_usec 3\n")); err == nil || b.Len() != 0 {
		t.Fatal("incomplete counters")
	}
}

// sendServiceCPU samples the service cgroup independently of the
// driver. The service and the driver need no shared PID namespace.
func sendServiceCPU(w io.Writer, data []byte) error {
	cpu, err := cpuCounters(data)
	if err != nil {
		return err
	}
	return json.NewEncoder(w).Encode(cpu)
}
