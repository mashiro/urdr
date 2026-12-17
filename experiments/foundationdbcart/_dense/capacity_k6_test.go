//go:build densesystem

package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"
)

// The auditor stays beside the SQL socket. Only rate, base and k6 receipts
// cross the private link. A missing receipt is never credited as a dropped VU.
func k6Stage(t *testing.T, rate, base int) (*bufio.Reader, time.Time, net.Conn) {
	t.Helper()
	addr := os.Getenv("AUDIT_ADDR")
	if addr == "" || net.ParseIP(os.Getenv("GENERATOR_IP")) == nil {
		t.Fatal("missing private k6 endpoints")
	}
	ln, err := net.Listen("tcp4", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ln.(*net.TCPListener).SetDeadline(time.Now().Add(30 * time.Second))
	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if conn.RemoteAddr().(*net.TCPAddr).IP.String() != os.Getenv("GENERATOR_IP") {
		t.Fatal("unexpected generator")
	}
	conn.SetDeadline(time.Now().Add(100 * time.Second))
	fmt.Fprintln(conn, os.Getenv("SYSTEM_TRIAL"), rate, base)
	input := bufio.NewReader(conn)
	var ms int64
	if _, err := fmt.Fscanf(input, "START %d\n", &ms); err != nil {
		t.Fatal("k6 start", err)
	}
	start := time.UnixMilli(ms)
	if d := time.Since(start); d.Abs() > time.Second {
		t.Fatal("k6 clock mismatch", d)
	}
	return input, start, conn
}

func readK6(input io.Reader, rate, base, count int) ([]sysSlot, error) {
	slots := make([]sysSlot, count)
	scanner := bufio.NewScanner(input)
	rows, unknown := 0, 0
	for scanner.Scan() {
		line := scanner.Text()
		if line == fmt.Sprintf("END %d", count) && rows == count {
			fmt.Println("K6 offered/unknown", count, unknown)
			return slots, nil
		}
		var i, sent, done int
		var id, result string
		if n, err := fmt.Sscan(line, &i, &id, &sent, &done, &result); err != nil || n != 5 || len(strings.Fields(line)) != 5 ||
			i < 0 || i >= count || slots[i].id != "" || id != capacityID(base+i) || sent < 0 || done < sent {
			return nil, fmt.Errorf("invalid k6 record %d", rows)
		}
		s := sysSlot{id: id, due: arrival(i, rate), sent: time.Duration(sent) * time.Millisecond, done: time.Duration(done) * time.Millisecond}
		switch result {
		case "busy", "late":
			s.skip = result
		case "unknown":
			unknown++
			s.err = result
		case "error":
			s.err = result
		default:
			s.token = result
		}
		slots[i] = s
		rows++
	}
	return nil, fmt.Errorf("incomplete k6 output after %d rows: %v", rows, scanner.Err())
}
