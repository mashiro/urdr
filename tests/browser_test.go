package urdr_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/mashiro/urdr"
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
