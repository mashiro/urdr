package urdr

import (
	"context"
	"errors"
	"net/http"
	"time"
)

// shutdownGrace is how long Serve waits for requests in flight once ctx
// ends, before closing their connections.
const shutdownGrace = 10 * time.Second

// Serve runs the App (Run) and serves the handler on the address, over
// HTTP/1.1 and unencrypted HTTP/2 (gRPC and Connect both work), until ctx
// ends. It then stops accepting requests, waits up to 10 seconds for those
// in flight (and closes the rest, e.g. Subscribe streams), stops Run, and
// returns nil. It returns the error if the address cannot be listened on.
//
// It is for an application served on its own; to serve with TLS or with
// other settings, use an http.Server and run Run beside it.
func (a *App) Serve(ctx context.Context, addr string, handler http.Handler) error {
	srv := &http.Server{Addr: addr, Handler: handler, Protocols: new(http.Protocols)}
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetUnencryptedHTTP2(true)

	// Run outlives ctx until the requests in flight are done, since they
	// may await background projections.
	runCtx, stopRun := context.WithCancel(context.WithoutCancel(ctx))
	ran := make(chan struct{})
	go func() {
		defer close(ran)
		a.Run(runCtx)
	}()
	defer func() {
		stopRun()
		<-ran
	}()

	served := make(chan error, 1)
	go func() { served <- srv.ListenAndServe() }()
	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownGrace)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		_ = srv.Close()
	}
	if err := <-served; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
