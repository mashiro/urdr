// Package cellepoch refuses a remote Cell that was connected before the
// database was restored. The server may have opened the database again since,
// so the fence in the database does not stop such a client.
package cellepoch

import (
	"context"
	"net/http"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/cellatomic"
)

const header = "Urdr-Cell-Epoch"

// Send names the epoch that the client knows in every request.
func Send(epoch string) connect.ClientInterceptor {
	return func(next connect.ClientFunc) connect.ClientFunc {
		return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
			info, ok := connect.CallInfoForClientContext(ctx)
			if !ok {
				ctx, info = connect.NewClientContext(ctx)
			}
			info.RequestHeader().Set(header, epoch)
			return next(ctx, spec)
		}
	}
}

// SetHeader names the epoch in a request for Ready.
func SetHeader(h http.Header, epoch string) { h.Set(header, epoch) }

// StatusRestored is the answer of Ready where Check returns cellatomic.Restored.
const StatusRestored = http.StatusConflict

// Ready answers a readiness probe, also one that names no epoch.
func Ready(cell interface {
	Epoch() string
	Check(context.Context) error
}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if known := r.Header.Get(header); known != "" && known != cell.Epoch() {
			w.WriteHeader(StatusRestored)
			return
		}
		switch err := cell.Check(r.Context()); {
		case cellatomic.IsRestored(err):
			w.WriteHeader(StatusRestored)
		case err != nil:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}
}

// Check refuses a request that names another epoch than the server's Cell, or
// none. A client without the header could have connected before a restore. Only
// DescribeCell answers it, because a client learns the epoch there.
func Check(cell interface{ Epoch() string }) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			known := ""
			if info, ok := connect.CallInfoForServerContext(ctx); ok {
				known = info.RequestHeader().Get(header)
			}
			switch {
			case known == cell.Epoch(), known == "" && spec.Procedure == urdrv1connect.CellInfoServiceDescribeCellProcedure:
				return next(ctx, spec, stream)
			case known == "":
				return connect.Errorf(connect.CodeFailedPrecondition, "the request has no %s header: use urdr.Connect, and let proxies pass the header on", header)
			}
			return cellatomic.Restored()
		}
	}
}
