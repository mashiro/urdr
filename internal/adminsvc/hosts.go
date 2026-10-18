package adminsvc

import (
	"net"
	"net/http"
	"net/netip"
	"strings"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
)

// AllowHosts answers only the requests whose host (the Host header
// without its port) allowed accepts, so that a page that rebinds its name
// to the server's address (DNS rebinding) cannot call it. It refuses an
// RPC with PermissionDenied and anything else with 403 Forbidden, saying
// how to allow another host with hint.
func AllowHosts(next http.Handler, allowed func(host string) bool, hint string) http.Handler {
	rpcErrors := connecthttp.NewErrorWriter()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if host := Host(r.Host); host != "" && allowed(host) {
			next.ServeHTTP(w, r)
			return
		}
		err := connect.Errorf(connect.CodePermissionDenied, "urdr: the admin server does not answer for host %q; %s", r.Host, hint)
		if rpcErrors.IsSupported(r) {
			_ = rpcErrors.Write(w, r, err)
			return
		}
		http.Error(w, err.Message(), http.StatusForbidden)
	})
}

// Host returns the host a Host header names, without its port or an IPv6
// address's brackets.
func Host(header string) string {
	if h, _, err := net.SplitHostPort(header); err == nil {
		return h
	}
	return strings.TrimSuffix(strings.TrimPrefix(header, "["), "]")
}

// Local reports whether the host is an IP address or localhost, which no
// page rebinding its own name can be.
func Local(host string) bool {
	if _, err := netip.ParseAddr(host); err == nil {
		return true
	}
	return strings.EqualFold(host, "localhost")
}

// Named reports whether the host is one of the names, ignoring case.
func Named(host string, names []string) bool {
	for _, name := range names {
		if strings.EqualFold(host, name) {
			return true
		}
	}
	return false
}
