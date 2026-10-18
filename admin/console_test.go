package admin_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/admin"
	"github.com/mashiro/urdr/sqlite/sqlitetest"
)

// get returns the response to a GET of the URL, with its body read.
func get(t *testing.T, url string, header ...string) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i+1 < len(header); i += 2 {
		if header[i] == "Host" {
			req.Host = header[i+1]
		} else {
			req.Header.Set(header[i], header[i+1])
		}
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	return res, string(body)
}

// asset is the path of a file the console's index.html loads.
func asset(t *testing.T, index, prefix string) string {
	t.Helper()
	_, rest, ok := strings.Cut(index, `<link href="./_app/immutable/`)
	if !ok {
		t.Fatalf("index.html loads no asset: %s", index)
	}
	name, _, _ := strings.Cut(rest, `"`)
	return prefix + "_app/immutable/" + name
}

func TestConsoleServesItsFilesAtThePrefix(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(admin.ConsoleHandler("/ops/console/"))
	t.Cleanup(srv.Close)

	res, index := get(t, srv.URL+"/ops/console/")
	if res.StatusCode != http.StatusOK || res.Header.Get("Content-Type") != "text/html; charset=utf-8" {
		t.Fatalf("index: %s %s", res.Status, res.Header.Get("Content-Type"))
	}
	// The AdminService is at the root: two steps up.
	for _, want := range []string{`<meta name="urdr-api" content="../../" />`, `<meta name="urdr-mode" content="embedded" />`} {
		if !strings.Contains(index, want) {
			t.Errorf("index.html lacks %s", want)
		}
	}
	if csp := res.Header.Get("Content-Security-Policy"); !strings.HasPrefix(csp, "default-src 'self';") || !strings.Contains(csp, "frame-ancestors 'none'") {
		t.Errorf("Content-Security-Policy = %q", csp)
	}
	if cc := res.Header.Get("Cache-Control"); cc != "no-cache" {
		t.Errorf("index Cache-Control = %q, want no-cache", cc)
	}
	if res, _ := get(t, srv.URL+"/ops/console/", "If-None-Match", res.Header.Get("ETag")); res.StatusCode != http.StatusNotModified {
		t.Errorf("index again: %s, want 304", res.Status)
	}

	res, body := get(t, srv.URL+asset(t, index, "/ops/console/"))
	if res.StatusCode != http.StatusOK || body == "" || !strings.Contains(res.Header.Get("Cache-Control"), "immutable") {
		t.Errorf("asset: %s, Cache-Control %q", res.Status, res.Header.Get("Cache-Control"))
	}
	if res, _ := get(t, srv.URL+"/ops/console/favicon.svg"); res.Header.Get("Content-Type") != "image/svg+xml" {
		t.Errorf("favicon.svg Content-Type = %q", res.Header.Get("Content-Type"))
	}
	if res, _ := get(t, srv.URL+"/ops/console"); res.Request.URL.Path != "/ops/console/" {
		t.Errorf("/ops/console went to %s, want /ops/console/", res.Request.URL.Path)
	}
	if res, _ := get(t, srv.URL+"/ops/consoleindex.html"); res.StatusCode != http.StatusNotFound {
		t.Errorf("/ops/consoleindex.html: %s, want 404", res.Status)
	}
	if res, _ := get(t, srv.URL+"/ops/console/_app/boot.js"); res.StatusCode != http.StatusOK || res.Header.Get("Cache-Control") != "no-cache" ||
		res.Header.Get("Content-Type") != "text/javascript; charset=utf-8" {
		t.Errorf("boot.js: %s, %q, %q", res.Status, res.Header.Get("Cache-Control"), res.Header.Get("Content-Type"))
	}
}

func TestConsoleFindsNoOtherPath(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(admin.ConsoleHandler("/"))
	t.Cleanup(srv.Close)
	for _, path := range []string{"/projections", "/_app/", "/_app/immutable", "/../index.html", "/favicon.ico"} {
		if res, _ := get(t, srv.URL+path); res.StatusCode != http.StatusNotFound {
			t.Errorf("GET %s: %s, want 404", path, res.Status)
		}
	}
	res, err := http.PostForm(srv.URL+"/", url.Values{"a": {"b"}})
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("POST /: %s, want 405", res.Status)
	}
}

func TestConsolePanicsOnAPrefixThatIsNotAPath(t *testing.T) {
	t.Parallel()
	for _, prefix := range []string{"", "admin/", "/admin", "GET /admin/", "/a//", "/a/../b/", "/a/./", "/{x}/", "/a b/", "/a?b/"} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("ConsoleHandler(%q) did not panic", prefix)
				}
			}()
			admin.ConsoleHandler(prefix)
		}()
	}
}

func TestAdminServerServesTheConsoleBesideAdminService(t *testing.T) {
	t.Parallel()
	app := urdr.New(sqlitetest.Open(t, filepath.Join(t.TempDir(), "urdr.db")))
	srv := httptest.NewServer(app.AdminHandler(admin.Console("/")))
	t.Cleanup(srv.Close)

	if res, index := get(t, srv.URL+"/"); res.StatusCode != http.StatusOK || !strings.Contains(index, `<meta name="urdr-api" content="./" />`) {
		t.Errorf("console: %s", res.Status)
	}
	// A form on another site cannot call AdminService: Connect takes only
	// its own content types.
	res, err := http.PostForm(srv.URL+"/urdr.v1.AdminService/ResumeProjection", url.Values{"name": {"p"}})
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusUnsupportedMediaType {
		t.Errorf("form POST to AdminService: %s, want 415", res.Status)
	}
}

func TestStandaloneServesTheConsole(t *testing.T) {
	t.Parallel()
	s := sqlitetest.Open(t, filepath.Join(t.TempDir(), "urdr.db"))
	srv := httptest.NewServer(admin.Standalone(s))
	t.Cleanup(srv.Close)
	res, index := get(t, srv.URL+"/")
	if res.StatusCode != http.StatusOK || !strings.Contains(index, `<meta name="urdr-mode" content="standalone" />`) {
		t.Errorf("console: %s", res.Status)
	}
	if res, _ := get(t, srv.URL+"/", "Host", "attacker.example"); res.StatusCode != http.StatusForbidden {
		t.Errorf("console for another host: %s, want 403", res.Status)
	}
}
