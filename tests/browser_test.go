package urdr_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

// denyAll is a middleware refusing every request, as authentication
// would one without credentials.
func denyAll(http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "sign in", http.StatusUnauthorized)
	})
}

func get(t *testing.T, srv *httptest.Server, method, path string, header http.Header) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, srv.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range header {
		req.Header[k] = v
	}
	res, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res, string(body)
}

type readinessCell struct {
	urdr.Cell
	down atomic.Bool
}

func (c *readinessCell) Check(ctx context.Context) error {
	if c.down.Load() {
		return errors.New("database offline")
	}
	return c.Cell.Check(ctx)
}

// The application's server answers GET /readyz with App.Check, before
// the middleware, and without the reason it is not ready.
func TestTheServerAnswersReadyz(t *testing.T) {
	t.Parallel()
	db, open := testStore(t)
	c := &readinessCell{Cell: open()}
	f := newFixtureFor(db, func() urdr.Cell { return c })
	f.migrate(t)
	srv := httptest.NewServer(f.app.Handler(urdr.Middleware(denyAll)))
	t.Cleanup(srv.Close)

	res, body := get(t, srv, http.MethodGet, "/readyz", nil)
	if res.StatusCode != http.StatusOK || body != "ready\n" || res.Header.Get("Cache-Control") != "no-store" {
		t.Errorf("GET /readyz = %d %q (Cache-Control %q), want 200 ready, not cached", res.StatusCode, body, res.Header.Get("Cache-Control"))
	}
	if res, _ := get(t, srv, http.MethodHead, "/readyz", nil); res.StatusCode != http.StatusOK {
		t.Errorf("HEAD /readyz = %d, want 200", res.StatusCode)
	}
	if res, _ := get(t, srv, http.MethodPost, "/readyz", nil); res.StatusCode != http.StatusUnauthorized {
		t.Errorf("POST /readyz = %d, want the middleware's 401", res.StatusCode)
	}

	c.down.Store(true)
	// The last check's answer stands for up to a second.
	eventually(t, "GET /readyz answers 503 not ready", func() bool {
		res, body := get(t, srv, http.MethodGet, "/readyz", nil)
		return res.StatusCode == http.StatusServiceUnavailable && body == "not ready\n"
	})
}

// An application serving /readyz itself serves it in place of urdr's; the
// admin server serves none.
func TestAnApplicationsReadyzReplacesUrdrs(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	for _, pattern := range []string{"GET /readyz", "/readyz", "GET\t/readyz", " /readyz", "/readyz/", "127.0.0.1/readyz"} {
		srv := httptest.NewServer(f.app.Handler(urdr.HTTP(pattern, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "mine")
		}))))
		t.Cleanup(srv.Close)
		if _, body := get(t, srv, http.MethodGet, "/readyz", nil); body != "mine" {
			t.Errorf("with HTTP(%q): GET /readyz = %q, want the application's", pattern, body)
		}
	}
	// One for another method leaves urdr's GET /readyz.
	srv := httptest.NewServer(f.app.Handler(urdr.HTTP("POST /readyz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "mine")
	}))))
	t.Cleanup(srv.Close)
	if _, body := get(t, srv, http.MethodGet, "/readyz", nil); body != "ready\n" {
		t.Errorf("with HTTP(\"POST /readyz\"): GET /readyz = %q, want urdr's", body)
	}
	if _, body := get(t, srv, http.MethodPost, "/readyz", nil); body != "mine" {
		t.Errorf("with HTTP(\"POST /readyz\"): POST /readyz = %q, want the application's", body)
	}
	admin := httptest.NewServer(f.app.AdminHandler())
	t.Cleanup(admin.Close)
	if res, _ := get(t, admin, http.MethodGet, "/readyz", nil); res.StatusCode != http.StatusNotFound {
		t.Errorf("the admin server's GET /readyz = %d, want 404", res.StatusCode)
	}
}

// A page from an allowed origin may call the services from a browser:
// its preflight request is answered before the middleware, and the
// response carries the CORS headers; another origin gets none.
func TestCORSLetsTheOriginsCallFromABrowser(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	srv := httptest.NewServer(f.app.Handler(urdr.ServeEvents(f.accounts), urdr.Middleware(denyAll),
		urdr.CORS("https://app.example.com", "https://*.preview.example.com")))
	t.Cleanup(srv.Close)
	rpc := "/" + urdrv1connect.EventServiceName + "/Subscribe"

	for _, origin := range []string{"https://app.example.com", "https://pr-1.preview.example.com"} {
		res, _ := get(t, srv, http.MethodOptions, rpc, http.Header{
			"Origin":                        {origin},
			"Access-Control-Request-Method": {"POST"},
			// Browsers send the header names sorted, in lower case.
			"Access-Control-Request-Headers": {"authorization,connect-protocol-version,content-type,traceparent"},
		})
		h := res.Header
		if res.StatusCode >= 300 || h.Get("Access-Control-Allow-Origin") != origin || h.Get("Access-Control-Allow-Credentials") != "true" ||
			!strings.Contains(strings.ToLower(h.Get("Access-Control-Allow-Headers")), "authorization") || h.Get("Access-Control-Max-Age") != "7200" {
			t.Errorf("preflight from %s = %d %v, want it allowed with credentials and Authorization", origin, res.StatusCode, h)
		}
	}
	res, _ := get(t, srv, http.MethodPost, rpc, http.Header{"Origin": {"https://app.example.com"}})
	if res.StatusCode != http.StatusUnauthorized || res.Header.Get("Access-Control-Allow-Origin") != "https://app.example.com" ||
		!strings.Contains(res.Header.Get("Access-Control-Expose-Headers"), "Grpc-Status") {
		t.Errorf("a request from the origin = %d %v, want the middleware's answer with the CORS headers", res.StatusCode, res.Header)
	}

	res, _ = get(t, srv, http.MethodOptions, rpc, http.Header{
		"Origin":                        {"https://evil.example.com"},
		"Access-Control-Request-Method": {"POST"},
	})
	if res.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Errorf("preflight from another origin allowed: %v", res.Header)
	}
}

// With "*", every origin may call, without cookies.
func TestCORSFromEveryOriginSendsNoCredentials(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	srv := httptest.NewServer(f.app.Handler(urdr.ServeEvents(f.accounts), urdr.CORS("*")))
	t.Cleanup(srv.Close)
	res, _ := get(t, srv, http.MethodOptions, "/"+urdrv1connect.EventServiceName+"/Subscribe", http.Header{
		"Origin":                        {"https://anyone.example"},
		"Access-Control-Request-Method": {"POST"},
	})
	if res.Header.Get("Access-Control-Allow-Origin") != "*" || res.Header.Get("Access-Control-Allow-Credentials") != "" {
		t.Errorf("preflight = %v, want any origin without credentials", res.Header)
	}
}

// A handler's answer to a page from the origin carries the CORS headers.
func TestCORSHeadersAreOnTheAnswers(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	srv := httptest.NewServer(f.app.Handler(urdr.CORS("http://localhost:5173"),
		urdr.HTTP("GET /hello", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "hello")
		}))))
	t.Cleanup(srv.Close)
	res, body := get(t, srv, http.MethodGet, "/hello", http.Header{"Origin": {"http://localhost:5173"}})
	if body != "hello" || res.Header.Get("Access-Control-Allow-Origin") != "http://localhost:5173" ||
		res.Header.Get("Access-Control-Allow-Credentials") != "true" {
		t.Errorf("GET /hello from the origin = %q %v, want the answer with the CORS headers", body, res.Header)
	}
}

// CORS panics on what is not an origin it takes, which would otherwise
// never match or allow more than meant.
func TestCORSRefusesWhatIsNotAnOrigin(t *testing.T) {
	t.Parallel()
	for _, origins := range [][]string{
		nil,
		{""},
		{"null"},
		{"https://*"},
		{"https://app.example.com/"},
		{"https://app.example.com/path"},
		{"app.example.com"},
		{"*.example.com"},
		{"ftp://app.example.com"},
		{"https://app.*.example.com"},
		{"https://app.example.com:port"},
		{"https://app.example.com:443"},
		{"http://app.example.com:80"},
		{"http://localhost:08080"},
		{"http://localhost:0"},
		{"http://[::1"},
		{"http://[nope]:8080"},
		{"http://[::1]/"},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("CORS(%q) did not panic", origins)
				}
			}()
			urdr.CORS(origins...)
		}()
	}
	urdr.CORS("https://*.example.com", "http://localhost:5173", "http://127.0.0.1:8080", "http://[::1]:5173", "https://[::1]")

	// "*" among other origins, in one CORS or two, panics when the server
	// is made.
	f := newFixture(t)
	for _, opts := range [][]urdr.ServeOption{
		{urdr.CORS("https://app.example.com", "*")},
		{urdr.CORS("https://app.example.com"), urdr.CORS("*")},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Error("Handler with \"*\" among other origins did not panic")
				}
			}()
			f.app.Handler(opts...)
		}()
	}
}

// CORS given again adds its origins.
func TestCORSGivenAgainAddsItsOrigins(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	srv := httptest.NewServer(f.app.Handler(urdr.ServeEvents(f.accounts),
		urdr.CORS("https://app.example.com"), urdr.CORS("http://localhost:5173")))
	t.Cleanup(srv.Close)
	for _, origin := range []string{"https://app.example.com", "http://localhost:5173"} {
		res, _ := get(t, srv, http.MethodOptions, "/"+urdrv1connect.EventServiceName+"/Subscribe", http.Header{
			"Origin":                        {origin},
			"Access-Control-Request-Method": {"POST"},
		})
		if res.Header.Get("Access-Control-Allow-Origin") != origin {
			t.Errorf("preflight from %s = %v, want it allowed", origin, res.Header)
		}
	}
}
