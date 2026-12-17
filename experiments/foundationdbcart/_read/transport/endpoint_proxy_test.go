package main

import (
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync"
)

type route struct {
	peer, rpc string
	status    int
	err       error
}

type passiveEndpoint struct {
	*httputil.ReverseProxy
	transport http.Transport
	mu        sync.Mutex
	targets   map[string]string
	peer      string
	routes    []route
}

func newEndpoint(a, b string) *passiveEndpoint {
	p := &passiveEndpoint{peer: "A", targets: map[string]string{"A": a, "B": b}}
	// No reused upstream connection and no automatic resend.
	p.transport.DisableKeepAlives = true
	p.ReverseProxy = &httputil.ReverseProxy{
		Rewrite:   func(r *httputil.ProxyRequest) {},
		Transport: p,
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			http.Error(w, "upstream unavailable", http.StatusBadGateway)
		},
	}
	return p
}

func (p *passiveEndpoint) RoundTrip(req *http.Request) (*http.Response, error) {
	p.mu.Lock()
	peer := p.peer
	p.mu.Unlock()
	target, _ := url.Parse(p.targets[peer])
	out := req.Clone(req.Context())
	out.URL.Scheme, out.URL.Host, out.Host = target.Scheme, target.Host, target.Host
	resp, err := p.transport.RoundTrip(out)
	p.mu.Lock()
	defer p.mu.Unlock()
	status := http.StatusBadGateway
	if err == nil {
		status = resp.StatusCode
	} else if req.Context().Err() == nil {
		p.peer = "B"
	} else {
		status = 0 // The downstream request was canceled.
	}
	p.routes = append(p.routes, route{peer, req.URL.Path, status, err})
	return resp, err
}
