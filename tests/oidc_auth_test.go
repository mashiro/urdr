package urdr_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/http/httputil"
	neturl "net/url"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/admin"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/oidctest"
)

// The users of the OIDC tests: alice operates (by a role), bob only reads
// (by his domain), and carol is matched by no rule.
var (
	alice = map[string]any{"sub": "1", "email": "alice@example.com", "email_verified": true, "roles": []string{"urdr-operator"}}
	bob   = map[string]any{"sub": "2", "email": "bob@example.com", "hd": "example.com"}
	carol = map[string]any{"sub": "3", "email": "carol@example.org"}
)

// oidcServer serves the handler handler makes from an Auth signing in
// with the provider, at a redirect URL under prefix, and returns its URL.
// The operators have the role urdr-operator unless operators says
// otherwise.
func oidcServer(t *testing.T, idp *oidctest.Provider, prefix string, handler func(admin.Auth) http.Handler, operators ...string) string {
	t.Helper()
	srv := httptest.NewUnstartedServer(nil)
	t.Cleanup(srv.Close)
	url := "http://" + srv.Listener.Addr().String()
	if operators == nil {
		operators = []string{"roles=urdr-operator"}
	}
	auth, err := admin.OIDCAuth(t.Context(), admin.OIDC{
		Issuer: idp.URL, ClientID: idp.ClientID, ClientSecret: idp.ClientSecret,
		RedirectURL: url + prefix + "/oidc/callback",
		Operators:   operators,
		Viewers:     []string{"hd=example.com", "email=dave@example.com"},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv.Config.Handler = handler(auth)
	srv.Start()
	return url
}

// browser is a client keeping cookies, as a browser does.
func browser(t *testing.T) *http.Client {
	t.Helper()
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	return &http.Client{Jar: jar}
}

// signIn opens the page with the browser, signing in as whom the claims
// name, and returns where it ended and its status.
func signIn(t *testing.T, idp *oidctest.Provider, b *http.Client, claims map[string]any, page string) (string, int) {
	t.Helper()
	idp.SignInAs(claims)
	res, err := b.Get(page)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, res.Body)
	_ = res.Body.Close()
	return res.Request.URL.String(), res.StatusCode
}

func clientWith(c *http.Client, url string) urdrv1connect.AdminServiceClient {
	return urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(c, url)))
}

// bearerTransport sends the token with every request.
type bearerTransport string

func (b bearerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+string(b))
	return http.DefaultTransport.RoundTrip(r)
}

func TestStandaloneSignsInWithOIDC(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	u := &unlucky{}
	ledger := urdr.NewBackground(f.app, "ledger", urdr.WithReset(resetLedger))
	urdr.On(ledger, f.accounts, u.project)
	f.migrate(t, ledgerTable)
	run(t, f.app)
	idp := oidctest.New(t)
	url := oidcServer(t, idp, "", func(a admin.Auth) http.Handler { return admin.Standalone(f.another(), admin.WithAuth(a)) })
	at, _ := neturl.Parse(url)

	// Without a sign-in, an RPC is Unauthenticated, and a page sends the
	// browser to the redirect URL to begin one.
	_, err := adminClientAt(url).GetStatus(ctx, &urdrv1.GetStatusRequest{})
	wantCode(t, err, connect.CodeUnauthenticated)
	noFollow := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := noFollow.Get(url + "/")
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if loc := res.Header.Get("Location"); res.StatusCode != http.StatusFound || loc != url+"/oidc/callback?urdr_begin=%2F" {
		t.Errorf("the console answered %s, Location %q, want a redirect to begin a sign-in", res.Status, loc)
	}

	// Signed in, the browser is back on the page it asked for, and its
	// RPCs are the user's.
	ab := browser(t)
	page := url + "/projections/ledger?tab=requests"
	if at, status := signIn(t, idp, ab, alice, page); at != page || status != http.StatusOK {
		t.Errorf("alice signed in at %s (%d), want %s", at, status, page)
	}
	aliceClient := clientWith(ab, url)
	awaitRecorded(t, aliceClient)
	rebuilt, err := aliceClient.RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if r := awaitRequest(t, aliceClient, rebuilt.GetRequestId()); r.GetActor() != "alice@example.com" {
		t.Errorf("request = %v, want it requested by alice@example.com", r)
	}
	// The sign-in begun is forgotten once done: the browser keeps the
	// session alone.
	var session *http.Cookie
	for _, c := range ab.Jar.Cookies(at) {
		if strings.HasPrefix(c.Name, "urdr_admin_session_") && session == nil {
			session = c
		} else {
			t.Errorf("after signing in, the browser keeps the cookie %s", c.Name)
		}
	}
	if session == nil {
		t.Fatal("after signing in, the browser keeps no session cookie")
	}

	// A viewer reads and changes nothing.
	bb := browser(t)
	if _, status := signIn(t, idp, bb, bob, url+"/"); status != http.StatusOK {
		t.Errorf("bob's sign-in ended with %d", status)
	}
	bobClient := clientWith(bb, url)
	if _, err := bobClient.GetStatus(ctx, &urdrv1.GetStatusRequest{}); err != nil {
		t.Errorf("bob's GetStatus = %v", err)
	}
	_, err = bobClient.RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "ledger"}.Build())
	wantCode(t, err, connect.CodePermissionDenied)

	// Whom no rule matches is refused once signed in, and so is an email
	// the provider did not verify, which names no one.
	for _, claims := range []map[string]any{carol, {"sub": "4", "email": "dave@example.com", "email_verified": false}} {
		if _, status := signIn(t, idp, browser(t), claims, url+"/"); status != http.StatusForbidden {
			t.Errorf("%v signed in with %d, want 403", claims, status)
		}
	}
	// The provider refusing the sign-in is no sign-in, and leaves no
	// cookie.
	refused := browser(t)
	if _, status := signIn(t, idp, refused, nil, url+"/"); status != http.StatusUnauthorized {
		t.Errorf("a refused sign-in ended with %d, want 401", status)
	}
	if c := refused.Jar.Cookies(at); len(c) != 0 {
		t.Errorf("a refused sign-in left the cookies %v", c)
	}
	// A browser on localhost is sent to 127.0.0.1, the redirect URL's
	// host, to sign in there.
	local := strings.Replace(url, "127.0.0.1", "localhost", 1) + "/requests"
	if at, status := signIn(t, idp, browser(t), alice, local); at != url+"/requests" || status != http.StatusOK {
		t.Errorf("alice signed in on localhost at %s (%d), want %s/requests", at, status, url)
	}
	// A callback no sign-in began here is refused.
	res, err = http.Get(url + "/oidc/callback?state=forged&code=x")
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusBadRequest {
		t.Errorf("a forged callback answered %s, want 400", res.Status)
	}

	// An ID token the provider issued to the client works as a bearer
	// token, for the urdr command; another does not.
	operator := clientWith(&http.Client{Transport: bearerTransport(idp.IDToken(t, alice))}, url)
	if _, err := operator.ResumeProjection(ctx, urdrv1.ResumeProjectionRequest_builder{Name: "ledger"}.Build()); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("alice's ResumeProjection with an ID token = %v, want FailedPrecondition (not stopped)", err)
	}
	viewer := clientWith(&http.Client{Transport: bearerTransport(idp.IDToken(t, bob))}, url)
	_, err = viewer.ResumeProjection(ctx, urdrv1.ResumeProjectionRequest_builder{Name: "ledger"}.Build())
	wantCode(t, err, connect.CodePermissionDenied)
	for name, token := range map[string]string{
		"another client's": idp.IDToken(t, map[string]any{"sub": "1", "roles": []string{"urdr-operator"}, "aud": "another"}),
		"expired":          idp.IDToken(t, map[string]any{"sub": "1", "roles": []string{"urdr-operator"}, "exp": 1}),
		"not a token":      "x",
	} {
		_, err := clientWith(&http.Client{Transport: bearerTransport(token)}, url).GetStatus(ctx, &urdrv1.GetStatusRequest{})
		if connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Errorf("%s ID token: GetStatus = %v, want Unauthenticated", name, err)
		}
	}
	_, err = clientWith(&http.Client{Transport: bearerTransport(idp.IDToken(t, carol))}, url).GetStatus(ctx, &urdrv1.GetStatusRequest{})
	wantCode(t, err, connect.CodePermissionDenied)

	// A session cookie changed by its holder is no sign-in: bob's made an
	// operator's, or alice's signature on another payload.
	_, sig, _ := strings.Cut(session.Value, ".")
	for _, c := range bb.Jar.Cookies(at) {
		payload, _, _ := strings.Cut(c.Value, ".")
		data, _ := base64.RawURLEncoding.DecodeString(payload)
		data = bytes.Replace(data, []byte(`"o":false`), []byte(`"o":true`), 1)
		forged := browser(t)
		forged.Jar.SetCookies(at, []*http.Cookie{{Name: c.Name, Value: base64.RawURLEncoding.EncodeToString(data) + "." + sig}})
		_, err = clientWith(forged, url).RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "ledger"}.Build())
		wantCode(t, err, connect.CodeUnauthenticated)
	}

	// An admin server with the same client and redirect URL but other
	// rules does not take the sign-in.
	strict, err := admin.OIDCAuth(ctx, admin.OIDC{
		Issuer: idp.URL, ClientID: idp.ClientID, ClientSecret: idp.ClientSecret,
		RedirectURL: url + "/oidc/callback", Operators: []string{"roles=nobody"},
		Viewers: []string{"hd=example.com", "email=dave@example.com"},
	})
	if err != nil {
		t.Fatal(err)
	}
	other := httptest.NewServer(admin.Standalone(f.another(), admin.WithAuth(strict)))
	t.Cleanup(other.Close)
	otherAt, _ := neturl.Parse(other.URL)
	copied := browser(t)
	copied.Jar.SetCookies(otherAt, []*http.Cookie{{Name: session.Name, Value: session.Value}})
	_, err = clientWith(copied, other.URL).GetStatus(ctx, &urdrv1.GetStatusRequest{})
	wantCode(t, err, connect.CodeUnauthenticated)
}

func TestAdminServerSignsInWithOIDCBehindAProxy(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	u := &unlucky{}
	ledger := urdr.NewBackground(f.app, "ledger", urdr.WithReset(resetLedger))
	urdr.On(ledger, f.accounts, u.project)
	f.migrate(t, ledgerTable)
	run(t, f.app)
	idp := oidctest.New(t)
	var mu sync.Mutex
	var actors []string
	record := func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			mu.Lock()
			actors = append(actors, urdr.ActorFrom(ctx))
			mu.Unlock()
			return next(ctx, spec, stream)
		}
	}
	// A proxy serves the admin server under /ops, stripping it.
	url := oidcServer(t, idp, "/ops", func(a admin.Auth) http.Handler {
		return http.StripPrefix("/ops", f.app.AdminHandler(admin.Console("/"), admin.Authenticate(a), urdr.Interceptors(record)))
	})

	_, err := adminClientAt(url+"/ops").GetStatus(ctx, &urdrv1.GetStatusRequest{})
	wantCode(t, err, connect.CodeUnauthenticated)
	ab := browser(t)
	page := url + "/ops/streams/account"
	if at, status := signIn(t, idp, ab, alice, page); at != page || status != http.StatusOK {
		t.Errorf("alice signed in at %s (%d), want %s", at, status, page)
	}
	aliceClient := clientWith(ab, url+"/ops")
	rebuilt, err := aliceClient.RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if r := awaitRequest(t, aliceClient, rebuilt.GetRequestId()); r.GetActor() != "alice@example.com" {
		t.Errorf("request = %v, want it requested by alice@example.com", r)
	}
	mu.Lock()
	if len(actors) == 0 || actors[0] != "alice@example.com" {
		t.Errorf("the interceptors saw the actors %q, want alice@example.com", actors)
	}
	mu.Unlock()

	bb := browser(t)
	signIn(t, idp, bb, bob, url+"/ops/")
	_, err = clientWith(bb, url+"/ops").RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "ledger"}.Build())
	wantCode(t, err, connect.CodePermissionDenied)
}

func TestOIDCSignsInBehindAProxySendingALocalHost(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	run(t, f.app)
	idp := oidctest.New(t)
	backend := httptest.NewUnstartedServer(nil)
	t.Cleanup(backend.Close)
	proxied, _ := neturl.Parse("http://" + backend.Listener.Addr().String())
	// The proxy is reached as urdr-admin.example.com, and sends the
	// backend's address as the host, as nginx does by default.
	proxy := httptest.NewServer(&httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) { r.SetURL(proxied) }})
	t.Cleanup(proxy.Close)
	_, port, _ := net.SplitHostPort(proxy.Listener.Addr().String())
	public := "http://urdr-admin.example.com:" + port
	auth, err := admin.OIDCAuth(t.Context(), admin.OIDC{
		Issuer: idp.URL, ClientID: idp.ClientID, ClientSecret: idp.ClientSecret,
		RedirectURL: public + "/oidc/callback", Operators: []string{"roles=urdr-operator"},
	})
	if err != nil {
		t.Fatal(err)
	}
	backend.Config.Handler = admin.Standalone(f.another(), admin.WithAuth(auth))
	backend.Start()

	b := browser(t)
	b.Transport = &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		if strings.HasPrefix(addr, "urdr-admin.example.com:") {
			addr = proxy.Listener.Addr().String()
		}
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}}
	if at, status := signIn(t, idp, b, alice, public+"/streams"); at != public+"/streams" || status != http.StatusOK {
		t.Errorf("alice signed in at %s (%d), want %s/streams", at, status, public)
	}
}

func TestOIDCSignsInBehindALocalProxyStrippingAPrefix(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	run(t, f.app)
	idp := oidctest.New(t)
	backend := httptest.NewUnstartedServer(nil)
	t.Cleanup(backend.Close)
	proxied, _ := neturl.Parse("http://" + backend.Listener.Addr().String())
	// The proxy on localhost serves the admin server under /ops, sending
	// the backend's address as the host.
	proxy := httptest.NewServer(&httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) { r.SetURL(proxied) }})
	t.Cleanup(proxy.Close)
	_, port, _ := net.SplitHostPort(proxy.Listener.Addr().String())
	public := "http://localhost:" + port + "/ops"
	auth, err := admin.OIDCAuth(t.Context(), admin.OIDC{
		Issuer: idp.URL, ClientID: idp.ClientID, ClientSecret: idp.ClientSecret,
		RedirectURL: public + "/oidc/callback", Operators: []string{"roles=urdr-operator"},
	})
	if err != nil {
		t.Fatal(err)
	}
	backend.Config.Handler = http.StripPrefix("/ops", admin.Standalone(f.another(), admin.WithAuth(auth)))
	backend.Start()

	// Opened on 127.0.0.1, the console signs in on localhost and comes
	// back to the page there.
	if at, status := signIn(t, idp, browser(t), alice, "http://127.0.0.1:"+port+"/ops/streams?type=account"); at != public+"/streams?type=account" || status != http.StatusOK {
		t.Errorf("alice signed in at %s (%d), want %s/streams?type=account", at, status, public)
	}
}

func TestOIDCSaysWhenTheRedirectURLMissesTheCallback(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	idp := oidctest.New(t)
	// A proxy adds a prefix, so the server never sees the redirect URL's
	// path: the browser is told so instead of sent round and round.
	url := oidcServer(t, idp, "", func(a admin.Auth) http.Handler {
		h := admin.Standalone(f.another(), admin.WithAuth(a))
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.URL.Path = "/x" + r.URL.Path
			h.ServeHTTP(w, r)
		})
	})
	if _, status := signIn(t, idp, browser(t), alice, url+"/"); status != http.StatusInternalServerError {
		t.Errorf("the sign-in ended with %d, want 500", status)
	}
}

func TestOIDCAuthRefusesWhatItCannotUse(t *testing.T) {
	t.Parallel()
	idp := oidctest.New(t)
	good := admin.OIDC{
		Issuer: idp.URL, ClientID: idp.ClientID, ClientSecret: idp.ClientSecret,
		RedirectURL: "https://admin.example.com/oidc/callback", Operators: []string{"roles=urdr-operator"},
	}
	if _, err := admin.OIDCAuth(t.Context(), good); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		change func(*admin.OIDC)
		want   string
	}{
		{"no issuer", func(c *admin.OIDC) { c.Issuer = "" }, "no issuer"},
		{"no secret", func(c *admin.OIDC) { c.ClientSecret = "" }, "want the client's id and secret"},
		{"relative redirect", func(c *admin.OIDC) { c.RedirectURL = "/oidc/callback" }, "want an absolute http or https URL"},
		{"redirect to a directory", func(c *admin.OIDC) { c.RedirectURL = "https://admin.example.com/" }, "want a path of its own"},
		{"redirect with a query", func(c *admin.OIDC) { c.RedirectURL = "https://admin.example.com/oidc/callback?tenant=x" }, "want no query or fragment"},
		{"redirect with a fragment", func(c *admin.OIDC) { c.RedirectURL = "https://admin.example.com/oidc/callback#" }, "want no query or fragment"},
		{"no rule", func(c *admin.OIDC) { c.Operators = nil }, "no rule"},
		{"bad rule", func(c *admin.OIDC) { c.Viewers = []string{"example.com"} }, `rule "example.com": want claim=value`},
		{"no provider", func(c *admin.OIDC) { c.Issuer = idp.URL + "/missing" }, "discovery document"},
		{"another issuer", func(c *admin.OIDC) { c.Issuer = idp.URL + "/" }, "discovery document"},
	} {
		c := good
		tc.change(&c)
		_, err := admin.OIDCAuth(t.Context(), c)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want an error with %q", tc.name, err, tc.want)
		}
	}
	defer func() {
		if recover() == nil {
			t.Error("Authenticate(Auth{}): no panic")
		}
	}()
	admin.Authenticate(admin.Auth{})
}
