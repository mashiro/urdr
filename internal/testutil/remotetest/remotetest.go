// Package remotetest puts a Cell behind an HTTP server and its client.
package remotetest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	"github.com/mashiro/urdr/cluster"
)

// RunRestore runs the restore tests of a storage direct, over HTTP, and with a
// server that opens the storage again while its older clients go on.
func RunRestore(t *testing.T, open func(*testing.T) celltest.Storage) {
	t.Run("direct", func(t *testing.T) { celltest.RunRestore(t, open) })
	t.Run("http", func(t *testing.T) {
		celltest.RunRestore(t, func(t *testing.T) celltest.Storage { return remote{open(t), t} })
	})
	t.Run("reopened", func(t *testing.T) {
		celltest.RunRestore(t, func(t *testing.T) celltest.Storage { return reopenedServer(t, open(t)) })
	})
}

// CheckLostCopies runs the test of lost lanes direct and over HTTP.
func CheckLostCopies(t *testing.T, open func(*testing.T) (celltest.Storage, celltest.Loss)) {
	t.Run("direct", func(t *testing.T) { celltest.CheckLostCopies(t, open) })
	t.Run("http", func(t *testing.T) {
		celltest.CheckLostCopies(t, func(t *testing.T) (celltest.Storage, celltest.Loss) {
			s, loss := open(t)
			return remote{s, t}, loss
		})
	})
}

// CheckTokenExpiry runs the test of the query period direct and over HTTP.
func CheckTokenExpiry(t *testing.T, lifetime time.Duration, open func(*testing.T) (urdr.Cell, error)) {
	for _, over := range []string{"direct", "http"} {
		t.Run(over, func(t *testing.T) {
			t.Parallel()
			c, err := open(t)
			if err == nil && over == "http" {
				c, err = Cell(t, c)
			}
			if err != nil {
				t.Fatal(err)
			}
			celltest.CheckTokenExpiry(t, c, lifetime)
		})
	}
}

// Cell serves c until the test ends and returns a client.
func Cell(t testing.TB, c urdr.Cell) (urdr.Cell, error) {
	t.Helper()
	srv := httptest.NewServer(cluster.Handler(c))
	t.Cleanup(srv.Close)
	return urdr.Connect(t.Context(), srv.URL, srv.Client())
}

// remote opens every Cell of a storage behind a server of its own.
type remote struct {
	celltest.Storage
	t *testing.T
}

func (r remote) Open(ctx context.Context) (urdr.Cell, error) {
	c, err := r.Storage.Open(ctx)
	if err != nil {
		return nil, err
	}
	return Cell(r.t, c)
}

func (r remote) Backup(t *testing.T) func() celltest.Storage {
	restore := r.Storage.Backup(t)
	return func() celltest.Storage { return remote{restore(), t} }
}

// reopenedServer returns a storage whose server opens it again after every
// Resume, as a restarted server does, while its older clients go on.
func reopenedServer(t *testing.T, s celltest.Storage) celltest.Storage {
	r := &reopened{remote: remote{s, t}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) { (*r.handler.Load()).ServeHTTP(w, q) }))
	t.Cleanup(srv.Close)
	r.server = srv
	return r
}

type reopened struct {
	remote
	server  *httptest.Server
	handler atomic.Pointer[http.Handler]
}

func (r *reopened) Open(ctx context.Context) (urdr.Cell, error) {
	c, err := r.Storage.Open(ctx)
	if err != nil {
		return nil, err
	}
	h := http.Handler(cluster.Handler(c))
	r.handler.Store(&h)
	return urdr.Connect(ctx, r.server.URL, r.server.Client())
}
