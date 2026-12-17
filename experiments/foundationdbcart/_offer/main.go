// Command offer drives the local capacity test through its private receipt socket.
package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

func offerTransport() *http.Transport {
	switch os.Getenv("FDB_BOUNDED_OFFER") {
	case "320":
		return &http.Transport{MaxIdleConnsPerHost: 320, MaxConnsPerHost: 320}
	case "192":
		return &http.Transport{MaxIdleConnsPerHost: 192, MaxConnsPerHost: 192}
	case "1":
		return &http.Transport{MaxIdleConnsPerHost: 128, MaxConnsPerHost: 128}
	}
	idle := 128
	if os.Getenv("FDB_REUSE") == "1" {
		idle = 512
	}
	return &http.Transport{MaxIdleConnsPerHost: idle}
}

func main() {
	var conn net.Conn
	for range 300 {
		c, e := net.Dial("tcp4", "127.0.0.1:8700")
		if e == nil {
			conn = c
			break
		}
		time.Sleep(time.Millisecond * 100)
	}
	if conn == nil {
		panic("audit listener unavailable")
	}
	defer conn.Close()
	var trial string
	var rate, base int
	if _, e := fmt.Fscan(bufio.NewReader(conn), &trial, &rate, &base); e != nil {
		panic(e)
	}
	start := time.Now()
	fmt.Fprintln(conn, "START", start.UnixMilli())
	var wg sync.WaitGroup
	client := &http.Client{Timeout: 3 * time.Second, Transport: offerTransport()}
	var samples []writeSample
	if mode := os.Getenv("FDB_WRITE_SAMPLE"); mode == "1" || mode == "2" {
		samples = make([]writeSample, (50*rate+sampleEvery-1)/sampleEvery)
	}
	for i := range 50 * rate {
		time.Sleep(time.Until(start.Add(time.Duration(i) * time.Second / time.Duration(rate))))
		wg.Go(func() {
			id := fmt.Sprintf("cart%08d", (base+i)*10368889%16777216)
			sent := time.Since(start).Milliseconds()
			url := "http://127.0.0.1:8080/add/" + id
			var res *http.Response
			var e error
			if samples != nil && i%sampleEvery == 0 {
				res, e = samples[i/sampleEvery].post(client, url, start.Add(time.Duration(i)*time.Second/time.Duration(rate)))
			} else {
				res, e = client.Post(url, "text/plain", nil)
			}
			token := "error"
			if e == nil {
				b, readErr := io.ReadAll(res.Body)
				res.Body.Close()
				if readErr == nil && res.StatusCode == http.StatusOK {
					token = strings.TrimSpace(string(b))
				}
			}
			fmt.Fprintln(conn, i, id, sent, time.Since(start).Milliseconds(), token)
		})
	}
	wg.Wait()
	if samples != nil {
		reportWrites(samples, rate)
	}
	fmt.Fprintln(conn, "END", rate*50)
}
