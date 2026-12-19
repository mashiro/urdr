package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"time"
)

func digest(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	n, err := io.Copy(h, f)
	return fmt.Sprintf("%x", h.Sum(nil)), n, err
}

// stream authenticates the exact byte count and digest obtained via Run Command.
func stream(conn net.Conn, path string, upload bool, size int64, sha string) error {
	if size <= 0 || len(sha) != 64 {
		return fmt.Errorf("invalid transfer metadata")
	}
	if upload {
		reader := bufio.NewReader(conn)
		if hello, err := reader.ReadString(10); err != nil || hello != sha+"\n" {
			return fmt.Errorf("wrong upload endpoint")
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		if _, err = io.CopyN(conn, f, size); err != nil {
			return err
		}
		if reply, err := reader.ReadString('\n'); err != nil || reply != "OK\n" {
			return fmt.Errorf("upload not acknowledged")
		}
		return nil
	}
	part := path + ".part"
	f, err := os.OpenFile(part, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	h := sha256.New()
	_, err = io.CopyN(io.MultiWriter(f, h), conn, size)
	if err = errors.Join(err, f.Close()); err == nil && fmt.Sprintf("%x", h.Sum(nil)) != sha {
		err = fmt.Errorf("capture digest mismatch")
	}
	if err != nil {
		// Leave nothing behind that would refuse the next attempt.
		return errors.Join(err, os.Remove(part))
	}
	return os.Rename(part, path)
}

type transfer func(context.Context, string, int, string, bool, int64, string) error

func (r run) tunnel(ctx context.Context, id string, port int, path string, upload bool, size int64, sha string) error {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return err
	}
	addr := l.Addr().String()
	local := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	req := object{"Target": id, "DocumentName": "AWS-StartPortForwardingSession", "Parameters": map[string][]string{"portNumber": {strconv.Itoa(port)}, "localPortNumber": {strconv.Itoa(local)}}}
	var session struct{ SessionId, StreamUrl, TokenValue string }
	if err = r.aws(ctx, r.pool.Region, "ssm", "start-session", req, &session); err != nil {
		return err
	}
	if session.SessionId == "" {
		return fmt.Errorf("missing session ID")
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if e := r.aws(closeCtx, r.pool.Region, "ssm", "terminate-session", object{"SessionId": session.SessionId}, nil); e != nil {
			fmt.Fprintln(os.Stderr, "terminate session", e)
		}
	}()
	response, _ := json.Marshal(session)
	params, _ := json.Marshal(req)
	const key = "AWS_SSM_START_SESSION_RESPONSE"
	cmd := exec.CommandContext(ctx, "session-manager-plugin", key, r.pool.Region, "StartSession", os.Getenv("AWS_PROFILE"), string(params), "https://ssm."+r.pool.Region+".amazonaws.com")
	cmd.Env = append(os.Environ(), key+"="+string(response))
	cmd.Stderr = os.Stderr
	if err = cmd.Start(); err != nil {
		return err
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	for attempt := range 100 {
		conn, e := (&net.Dialer{}).DialContext(ctx, "tcp4", addr)
		if e == nil {
			defer func() { _ = conn.Close() }()
			stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
			defer stop()
			return stream(conn, path, upload, size, sha)
		}
		if attempt == 99 {
			return e
		}
		if err = wait(ctx, 100*time.Millisecond); err != nil {
			return err
		}
	}
	return ctx.Err()
}
