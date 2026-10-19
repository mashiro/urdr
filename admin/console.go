package admin

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"html"
	"io/fs"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/adminsvc"
)

// dist is the console as admin/web builds it (mise run console:build).
//
//go:embed all:dist
var dist embed.FS

// Console serves the web console at the prefix, a path ending in "/", of
// the admin server it is given to (urdr.AdminServer), beside the
// AdminService it calls:
//
//	urdr.AdminServer("127.0.0.1:9090", urdr.AdminStreams(carts), admin.Console("/"))
//
// It is urdr.HTTP(prefix, ConsoleHandler(prefix)).
func Console(prefix string) urdr.HandlerOption {
	return urdr.HTTP(prefix, ConsoleHandler(prefix))
}

// ConsoleHandler returns the handler serving the web console at the
// prefix, a path ending in "/", for an admin server's own router. The
// console calls the AdminService at the root of the same origin. It
// panics when the prefix is not such a path. The console's pages are paths
// under the prefix (/admin/projections/cart_totals): a path that is not
// one of the console's files is served index.html, and the console shows
// the page, or that there is none. A path under _app/, where the console's
// scripts and styles are, or more than 16 directories deep is not found
// when it is no file.
func ConsoleHandler(prefix string) http.Handler {
	return consoleHandler(prefix, "embedded")
}

// consoleCSP lets the console load nothing but its own files, and call
// nothing but its own origin. Styles may be inline, as the components set
// some of theirs in style attributes.
const consoleCSP = "default-src 'self'; style-src 'self' 'unsafe-inline'; base-uri 'none'; object-src 'none'; form-action 'none'; frame-ancestors 'none'"

// consoleHandler serves the console at the prefix, saying in index.html how
// it is served: by an application's admin server ("embedded"), or by
// Standalone ("standalone").
func consoleHandler(prefix, mode string) http.Handler {
	if !consolePrefix(prefix) {
		panic("admin: console prefix " + strconv.Quote(prefix) + " is not a path ending in /")
	}
	files := consoleFiles()
	// The AdminService is at the root: one step up for each of the
	// prefix's segments.
	api := "./"
	if up := strings.Count(prefix, "/") - 1; up > 0 {
		api = strings.Repeat("../", up)
	}
	built := files["index.html"].data
	// index is index.html for a page up directories below the prefix: its
	// URLs, relative to the prefix, go up to it first. The API's address
	// is relative to the prefix wherever the page is.
	index := func(up int) consoleFile {
		data := built
		if up > 0 {
			data = bytes.ReplaceAll(data, []byte(`="./`), []byte(`="`+strings.Repeat("../", up)))
		}
		data = bytes.Replace(data, []byte(`<meta name="urdr-api" content="" />`), meta("urdr-api", api), 1)
		data = bytes.Replace(data, []byte(`<meta name="urdr-version" content="" />`), meta("urdr-version", adminsvc.Version()), 1)
		data = bytes.Replace(data, []byte(`<meta name="urdr-mode" content="" />`), meta("urdr-mode", mode), 1)
		return consoleFile{data: data, etag: etag(data), contentType: consoleTypes[".html"]}
	}
	pages := make([]consoleFile, maxPageDepth+1)
	for up := range pages {
		pages[up] = index(up)
	}

	return http.StripPrefix(strings.TrimSuffix(prefix, "/"), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", consoleCSP)
		h.Set("X-Content-Type-Options", "nosniff")
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			h.Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		// The prefix without its "/" is the console only when the router
		// sends it here (ServeMux redirects it): its relative URLs need the
		// "/", so redirect to it, relatively, for a proxy that strips a
		// prefix of its own.
		if r.URL.Path == "" {
			to := path.Base(prefix) + "/"
			if r.URL.RawQuery != "" {
				to += "?" + r.URL.RawQuery
			}
			// Not http.Redirect, which would resolve it against the path
			// left after the prefix.
			h.Set("Location", to)
			w.WriteHeader(http.StatusMovedPermanently)
			return
		}
		// A router of one's own may send the prefix followed by more than
		// a "/" here: no file of the console's.
		name, ok := strings.CutPrefix(r.URL.Path, "/")
		if !ok {
			http.NotFound(w, r)
			return
		}
		// index.html is the overview's page, at the prefix.
		if name == "index.html" {
			h.Set("Location", "./")
			w.WriteHeader(http.StatusMovedPermanently)
			return
		}
		f, ok := files[name]
		if !ok {
			// One of the console's pages, as many directories below the
			// prefix as the browser counts: an escaped "/" (%2F) in a
			// projection's name is not one. None is under _app/ or deeper
			// than maxPageDepth.
			up := strings.Count(cmp.Or(r.URL.RawPath, r.URL.Path), "/") - 1
			if name == "_app" || strings.HasPrefix(name, "_app/") || up > maxPageDepth {
				http.NotFound(w, r)
				return
			}
			f = pages[up]
		}
		// The hashed files never change; the others (index.html, the boot
		// script that names the hashed ones) are checked each time.
		if strings.HasPrefix(name, "_app/immutable/") {
			h.Set("Cache-Control", "public, max-age=31536000, immutable")
		} else {
			h.Set("Cache-Control", "no-cache")
		}
		h.Set("Content-Type", f.contentType)
		h.Set("ETag", f.etag)
		http.ServeContent(w, r, name, time.Time{}, bytes.NewReader(f.data))
	}))
}

// maxPageDepth is how many directories below the prefix a page of the
// console's may be. Its deepest are one (/projections/cart_totals); a
// deeper path is not found rather than answered with a page that grows
// with it.
const maxPageDepth = 16

// consolePrefix reports whether the prefix is a clean path ending in "/",
// of letters, digits and "-._~".
func consolePrefix(prefix string) bool {
	if !strings.HasPrefix(prefix, "/") || !strings.HasSuffix(prefix, "/") || prefix != "/" && path.Clean(prefix)+"/" != prefix {
		return false
	}
	for _, c := range prefix {
		letter := 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9'
		if !letter && !strings.ContainsRune("/-._~", c) {
			return false
		}
	}
	return !strings.Contains(prefix, "//")
}

func meta(name, content string) []byte {
	return []byte(`<meta name="` + name + `" content="` + html.EscapeString(content) + `" />`)
}

// consoleFile is one of the console's files, by its path in dist.
type consoleFile struct {
	data        []byte
	etag        string
	contentType string
}

var consoleTypes = map[string]string{
	".html":  "text/html; charset=utf-8",
	".js":    "text/javascript; charset=utf-8",
	".css":   "text/css; charset=utf-8",
	".json":  "application/json",
	".svg":   "image/svg+xml",
	".woff2": "font/woff2",
}

// consoleFiles reads the console's files once.
var consoleFiles = sync.OnceValue(func() map[string]consoleFile {
	root, err := fs.Sub(dist, "dist")
	if err != nil {
		panic(err)
	}
	files := map[string]consoleFile{}
	err = fs.WalkDir(root, ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := fs.ReadFile(root, name)
		if err != nil {
			return err
		}
		ct, ok := consoleTypes[path.Ext(name)]
		if !ok {
			ct = "application/octet-stream"
		}
		files[name] = consoleFile{data: data, etag: etag(data), contentType: ct}
		return nil
	})
	if err != nil {
		panic(err)
	}
	if _, ok := files["index.html"]; !ok {
		panic("admin: the console is not built (mise run console:build)")
	}
	return files
})

func etag(data []byte) string {
	sum := sha256.Sum256(data)
	return `"` + hex.EncodeToString(sum[:16]) + `"`
}
