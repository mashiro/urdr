package admin

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"github.com/mashiro/urdr/store"
)

// shutdownGrace is how long Serve waits for the requests in flight once
// ctx ends.
const shutdownGrace = 10 * time.Second

// Serve serves Standalone for the store, with the options, on the address
// over HTTP/1.1 and unencrypted HTTP/2 until ctx ends; an empty address is
// 127.0.0.1:8090. The requests' contexts end with ctx, so that the
// console's watches end too; Serve then waits up to 10 seconds for the
// requests in flight, closes the rest, and returns nil. It returns the
// error if the address cannot be listened on or the server fails, after
// closing the connections it was serving.
//
// An address that is not a loopback one (localhost, 127.0.0.1, ::1) is
// for a server others reach, behind a proxy: Serve returns an error unless
// WithOnlyHosts names the hosts the proxy sends, so that a browser opening
// the address does not reach the console around the proxy. At a loopback
// address it answers IP addresses and localhost, and WithHosts names more.
//
// The store's database must be migrated by the application; Serve neither
// creates nor migrates it, nor closes the store. To serve with TLS or with
// other settings, serve Standalone with an http.Server of your own.
func Serve(ctx context.Context, addr string, s store.Store, opts ...Option) error {
	if addr == "" {
		addr = "127.0.0.1:8090"
	}
	var c config
	for _, opt := range opts {
		opt(&c)
	}
	if host, _, err := net.SplitHostPort(addr); err == nil && !c.named && !loopback(host) {
		return fmt.Errorf("admin: %s is not a loopback address: name the hosts a proxy in front of it sends with WithOnlyHosts", addr)
	}
	h := Standalone(s, opts...)
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := &http.Server{
		Handler: h, Protocols: new(http.Protocols), ReadHeaderTimeout: 10 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetUnencryptedHTTP2(true)
	served := make(chan error, 1)
	go func() { served <- srv.Serve(l) }()
	select {
	case err := <-served:
		// The connections it accepted would go on being served, on the
		// store the caller closes next.
		_ = srv.Close()
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownGrace)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil {
		_ = srv.Close()
	}
	if err := <-served; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// loopback reports whether the host of an address to listen at is on a
// loopback interface alone: localhost or a loopback IP address.
func loopback(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.IsLoopback()
}
