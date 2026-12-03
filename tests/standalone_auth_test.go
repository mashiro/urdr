package urdr_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"golang.org/x/crypto/bcrypt"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/admin"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

// htpasswd writes an htpasswd file of the users, each with the password
// "<name>-password", and returns its path.
func htpasswd(t *testing.T, names ...string) string {
	t.Helper()
	var b strings.Builder
	b.WriteString("# users\n\n")
	for _, name := range names {
		hash, err := bcrypt.GenerateFromPassword([]byte(name+"-password"), bcrypt.MinCost)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "%s:%s\n", name, hash)
	}
	path := filepath.Join(t.TempDir(), "htpasswd")
	if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// basicTransport sends the user and password with every request.
type basicTransport struct{ name, password string }

func (b basicTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.SetBasicAuth(b.name, b.password)
	return http.DefaultTransport.RoundTrip(r)
}

func TestStandaloneAuthenticatesTheOperatorsAndTheViewers(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	u := &unlucky{}
	ledger := urdr.NewBackground(f.app, "ledger", urdr.WithReset(resetLedger))
	urdr.On(ledger, f.accounts, u.project)
	f.migrate(t, ledgerTable)
	run(t, f.app)
	auth, err := admin.BasicAuth(htpasswd(t, "alice"), htpasswd(t, "bob"))
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(admin.Standalone(f.another(), admin.WithAuth(auth)))
	t.Cleanup(srv.Close)
	as := func(name, password string) urdrv1connect.AdminServiceClient {
		c := &http.Client{Transport: basicTransport{name, password}}
		return urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(c, srv.URL)))
	}
	alice, bob := as("alice", "alice-password"), as("bob", "bob-password")
	awaitRecorded(t, alice)

	// Without the user's password, nothing is served: not the console
	// either, which asks the browser for it.
	for _, client := range []urdrv1connect.AdminServiceClient{
		adminClientAt(srv.URL), as("alice", "bob-password"), as("carol", "carol-password"),
	} {
		_, err := client.GetStatus(ctx, &urdrv1.GetStatusRequest{})
		wantCode(t, err, connect.CodeUnauthenticated)
	}
	res, err := srv.Client().Get(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized || !strings.HasPrefix(res.Header.Get("WWW-Authenticate"), "Basic ") {
		t.Errorf("the console answered %s (WWW-Authenticate %q), want 401 asking for Basic", res.Status, res.Header.Get("WWW-Authenticate"))
	}

	// A viewer reads; an operator changes too, recorded as who asked.
	if _, err := bob.GetStatus(ctx, &urdrv1.GetStatusRequest{}); err != nil {
		t.Errorf("bob's GetStatus = %v", err)
	}
	_, err = bob.RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "ledger"}.Build())
	wantCode(t, err, connect.CodePermissionDenied)
	rebuilt, err := alice.RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	// Waited for: run after the projection stops below, the rebuild would
	// start it again.
	if r := awaitRequest(t, bob, rebuilt.GetRequestId()); r.GetActor() != "alice" {
		t.Errorf("request = %v, want it requested by alice", r)
	}
	// What Standalone does itself is recorded as by the user too.
	deposits(t, f, 13)
	eventually(t, "the projection stops", func() bool { return ledger.Err() != nil })
	if _, err := alice.SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{Name: "ledger"}.Build()); err != nil {
		t.Fatal(err)
	}
	list, err := bob.ListRequests(ctx, urdrv1.ListRequestsRequest_builder{Name: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range list.GetRequests() {
		if r.GetActor() != "alice" {
			t.Errorf("request = %v, want it by alice", r)
		}
	}
	if len(list.GetRequests()) != 2 {
		t.Errorf("requests = %v, want the rebuild and the skip", list.GetRequests())
	}
	// Once verified, a password is still checked.
	_, err = as("alice", "alice-password!").GetStatus(ctx, &urdrv1.GetStatusRequest{})
	wantCode(t, err, connect.CodeUnauthenticated)

	// WithReadOnly refuses the operators too.
	ro := httptest.NewServer(admin.Standalone(f.another(), admin.WithAuth(auth), admin.WithReadOnly()))
	t.Cleanup(ro.Close)
	c := &http.Client{Transport: basicTransport{"alice", "alice-password"}}
	_, err = urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(c, ro.URL))).
		RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "ledger"}.Build())
	wantCode(t, err, connect.CodePermissionDenied)
}

func TestBasicAuthRefusesFilesItCannotUse(t *testing.T) {
	t.Parallel()
	write := func(content string) string {
		path := filepath.Join(t.TempDir(), "htpasswd")
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	alice := htpasswd(t, "alice")
	for _, tc := range []struct {
		name               string
		operators, viewers string
		want               string
	}{
		{"no user", "", write("# nobody\n"), "no user"},
		{"missing", filepath.Join(t.TempDir(), "missing"), "", "no such file"},
		{"no hash", write("alice\n"), "", ":1: want name:hash"},
		{"not bcrypt", write("alice:{SHA}W6ph5Mm5Pz8GgiULbPgzG37mj9g=\n"), "", "not hashed by bcrypt"},
		{"twice", alice, alice, "alice is named twice"},
	} {
		_, err := admin.BasicAuth(tc.operators, tc.viewers)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want an error with %q", tc.name, err, tc.want)
		}
	}
}

func TestStandalonePanicsOnAuthItCannotUse(t *testing.T) {
	t.Parallel()
	auth, err := admin.BasicAuth(htpasswd(t, "alice"), "")
	if err != nil {
		t.Fatal(err)
	}
	f := newFixture(t)
	for name, fn := range map[string]func(){
		"an actor": func() { admin.Standalone(f.another(), admin.WithAuth(auth), admin.WithActor("ops")) },
		"zero":     func() { admin.WithAuth(admin.Auth{}) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: no panic", name)
				}
			}()
			fn()
		}()
	}
}

func TestAdminServerAuthenticatesWithBasicAuth(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	u := &unlucky{}
	ledger := urdr.NewBackground(f.app, "ledger", urdr.WithReset(resetLedger))
	urdr.On(ledger, f.accounts, u.project)
	f.migrate(t, ledgerTable)
	run(t, f.app)
	auth, err := admin.BasicAuth(htpasswd(t, "alice"), htpasswd(t, "bob"))
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(f.app.AdminHandler(admin.Console("/"), admin.Authenticate(auth)))
	t.Cleanup(srv.Close)
	as := func(name, password string) urdrv1connect.AdminServiceClient {
		c := &http.Client{Transport: basicTransport{name, password}}
		return urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(c, srv.URL)))
	}

	_, err = adminClientAt(srv.URL).GetStatus(ctx, &urdrv1.GetStatusRequest{})
	wantCode(t, err, connect.CodeUnauthenticated)
	res, err := srv.Client().Get(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized {
		t.Errorf("the console answered %s, want 401", res.Status)
	}
	if _, err := as("bob", "bob-password").GetStatus(ctx, &urdrv1.GetStatusRequest{}); err != nil {
		t.Errorf("bob's GetStatus = %v", err)
	}
	_, err = as("bob", "bob-password").RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "ledger"}.Build())
	wantCode(t, err, connect.CodePermissionDenied)
	rebuilt, err := as("alice", "alice-password").RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	r, err := as("bob", "bob-password").GetRequest(ctx, urdrv1.GetRequestRequest_builder{Id: rebuilt.GetRequestId()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if r.GetRequest().GetActor() != "alice" {
		t.Errorf("request = %v, want it requested by alice", r.GetRequest())
	}
}

func TestAdminServerAuthenticatesWithAuthFunc(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	u := &unlucky{}
	ledger := urdr.NewBackground(f.app, "ledger", urdr.WithReset(resetLedger))
	urdr.On(ledger, f.accounts, u.project)
	f.migrate(t, ledgerTable)
	run(t, f.app)
	// The application's own sign-in: a header naming the user, and
	// whether they operate.
	auth := admin.AuthFunc(func(w http.ResponseWriter, r *http.Request) (admin.User, bool) {
		switch name := r.Header.Get("X-User"); name {
		case "":
			http.Redirect(w, r, "/sign-in", http.StatusFound)
			return admin.User{}, false
		case "nobody":
			return admin.User{}, true
		default:
			return admin.User{Name: name, Operator: name == "alice"}, true
		}
	})
	srv := httptest.NewServer(f.app.AdminHandler(admin.Console("/"), admin.Authenticate(auth)))
	t.Cleanup(srv.Close)
	as := func(name string) urdrv1connect.AdminServiceClient {
		c := &http.Client{Transport: headerTransport{"X-User", name}}
		return urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(c, srv.URL)))
	}

	c := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := c.Get(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusFound || res.Header.Get("Location") != "/sign-in" {
		t.Errorf("the console answered %s to %q, want the function's redirect to sign in", res.Status, res.Header.Get("Location"))
	}
	_, err = as("nobody").GetStatus(ctx, &urdrv1.GetStatusRequest{})
	wantCode(t, err, connect.CodeUnauthenticated)
	if _, err := as("bob").GetStatus(ctx, &urdrv1.GetStatusRequest{}); err != nil {
		t.Errorf("bob's GetStatus = %v", err)
	}
	_, err = as("bob").RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "ledger"}.Build())
	wantCode(t, err, connect.CodePermissionDenied)
	rebuilt, err := as("alice").RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	r, err := as("bob").GetRequest(ctx, urdrv1.GetRequestRequest_builder{Id: rebuilt.GetRequestId()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if r.GetRequest().GetActor() != "alice" {
		t.Errorf("request = %v, want it requested by alice", r.GetRequest())
	}
}

// headerTransport sends a header with every request.
type headerTransport struct{ key, value string }

func (h headerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set(h.key, h.value)
	return http.DefaultTransport.RoundTrip(r)
}

func TestAuthFuncPanicsOnNil(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Error("AuthFunc(nil) did not panic")
		}
	}()
	admin.AuthFunc(nil)
}
