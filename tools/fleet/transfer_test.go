package main

import (
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestStream(t *testing.T) {
	for _, mode := range []string{"upload", "download", "cut", "bad"} {
		t.Run(mode, func(t *testing.T) {
			data := strings.Repeat("sample", 4096)
			path := filepath.Join(t.TempDir(), "original")
			sum := fmt.Sprintf("%x", sha256.Sum256([]byte(data)))
			a, b := net.Pipe()
			defer func() { _ = a.Close() }()
			if mode == "upload" {
				if err := os.WriteFile(path, []byte(data), 0600); err != nil {
					t.Fatal(err)
				}
			}
			go func() {
				defer func() { _ = b.Close() }()
				switch mode {
				case "upload":
					_, _ = fmt.Fprintln(b, sum)
					n, err := io.CopyN(io.Discard, b, int64(len(data)))
					if n == int64(len(data)) && err == nil {
						_, _ = fmt.Fprintln(b, "OK")
					}
				case "cut":
					_, _ = io.WriteString(b, data[:80])
				case "bad":
					_, _ = io.WriteString(b, strings.Repeat("x", len(data)))
				default:
					_, _ = io.WriteString(b, data)
				}
			}()
			err := stream(a, path, mode == "upload", int64(len(data)), sum)
			_, stat := os.Stat(path)
			success := mode == "upload" || mode == "download"
			if (err == nil) != success || (stat == nil) != success {
				t.Fatal(err, stat)
			}
			// A failed download leaves nothing that would block the next try.
			if _, part := os.Stat(path + ".part"); part == nil {
				t.Fatal("left a partial file")
			}
		})
	}
}

func TestWrongForward(t *testing.T) {
	a, b := net.Pipe()
	defer func() { _ = a.Close() }()
	path := filepath.Join(t.TempDir(), "private")
	if err := os.WriteFile(path, []byte("secret"), 0600); err != nil {
		t.Fatal(err)
	}
	got := make(chan int, 1)
	go func() {
		defer func() { _ = b.Close() }()
		_ = b.SetDeadline(time.Now().Add(time.Second))
		go func() { _, _ = fmt.Fprintln(b, "unrelated") }()
		var buf [6]byte
		n, _ := b.Read(buf[:])
		got <- n
	}()
	if stream(a, path, true, 6, strings.Repeat("1", 64)) == nil {
		t.Fatal("wrong forward")
	}
	_ = a.Close()
	if <-got != 0 {
		t.Fatal("secret reached wrong port")
	}
}
