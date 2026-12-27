package urdr_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

// operatorClient serves the admin API with an interceptor that identifies the operator.
func operatorClient(t *testing.T, app *urdr.App, opts ...urdr.AdminOption) urdrv1connect.AdminServiceClient {
	t.Helper()
	actor := func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			return next(urdr.WithActor(ctx, "ops"), spec, stream)
		}
	}
	srv := httptest.NewServer(app.AdminHandler(append(opts, urdr.Interceptors(actor))...))
	t.Cleanup(srv.Close)
	return clientWith(srv.Client(), srv.URL)
}

func clientWith(c *http.Client, url string) urdrv1connect.AdminServiceClient {
	return urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(c, url)))
}
