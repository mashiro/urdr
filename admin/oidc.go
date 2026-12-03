package admin

import (
	"bytes"
	"context"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

// OIDC is the identity provider OIDCAuth signs users in with, the client
// registered there for the admin server, and the rules naming who may use
// it.
type OIDC struct {
	// Issuer is the provider's issuer URL, where its discovery document is
	// (Issuer + "/.well-known/openid-configuration").
	Issuer string
	// ClientID and ClientSecret are the client's.
	ClientID, ClientSecret string
	// RedirectURL is the URL registered with the client that the provider
	// sends the browser back to, on the admin server: a path of its own
	// that is none of the console's pages, nor are the paths it ends with
	// from a "/" on (which a proxy stripping a prefix sends), with no query,
	// e.g. https://urdr-admin.example.com/oidc/callback.
	RedirectURL string
	// Scopes are the scopes asked for besides openid, email and profile,
	// e.g. the one that has the provider put the user's groups in the ID
	// token.
	Scopes []string
	// Operators and Viewers are the rules naming who may operate and who
	// may only read: each "claim=value", matched by an ID token whose claim
	// is the value or, for an array, holds it (roles=urdr-operator,
	// hd=example.com). A user matched by both is an operator.
	Operators, Viewers []string
}

// sessionTTL is how long a sign-in lasts.
const sessionTTL = 8 * time.Hour

// loginTTL is how long a sign-in begun may take to come back.
const loginTTL = 10 * time.Minute

// beginParam is the redirect URL's parameter that begins a sign-in, naming
// the page to come back to.
const beginParam = "urdr_begin"

// maxReturn is the longest page a sign-in comes back to; one begun on a
// longer page comes back to the console's start.
const maxReturn = 1024

// The cookies' names begin with these, followed by the admin server's
// id, and a sign-in begun's by its state too, so that signing in in two
// tabs at once does not fail one.
const (
	sessionCookie = "urdr_admin_session_"
	loginCookie   = "urdr_admin_login_"
)

// OIDCAuth authenticates with OpenID Connect: the provider signs users in
// and says who they are, and the rules say who may use the admin server and
// how; who they are in the provider (its roles, groups or domain) is
// managed there. It reads the provider's discovery document first, so the
// provider must be reachable.
//
// A browser without a sign-in is sent to the redirect URL, which sends it
// to the provider, and back to the page it asked for once signed in: the
// sign-in begins and ends on the redirect URL's host, where the cookies
// are, whatever host the browser came on. The sign-in is kept in a cookie signed
// with a key derived from the client secret, so that every process serving
// the admin server with the same provider, client and rules accepts it,
// for 8 hours: whom the provider no longer matches with a rule is refused
// once theirs ends, and changing the rules ends every sign-in. Whoever has
// the client secret can make a sign-in, so keep the client to the admin
// servers. An
// RPC without a sign-in is Unauthenticated, unless it sends
// "Authorization: Bearer <ID token>" with an ID token the provider issued
// to the client, as the urdr command does with -H.
//
// The user is named by the ID token's email, or its preferred_username
// when it has none, or its sub. An email the token says is not verified
// (email_verified false, or "false") names no one and matches no rule. Signed in but
// matched by no rule, a user is refused with 403 Forbidden.
func OIDCAuth(ctx context.Context, c OIDC) (Auth, error) {
	switch {
	case c.Issuer == "":
		return Auth{}, errors.New("admin: OIDCAuth: no issuer")
	case c.ClientID == "" || c.ClientSecret == "":
		return Auth{}, errors.New("admin: OIDCAuth: want the client's id and secret")
	}
	redirect, err := url.Parse(c.RedirectURL)
	switch {
	case err != nil:
		return Auth{}, fmt.Errorf("admin: OIDCAuth: redirect URL: %w", err)
	case redirect.Scheme != "https" && redirect.Scheme != "http" || redirect.Host == "":
		return Auth{}, fmt.Errorf("admin: OIDCAuth: redirect URL %q: want an absolute http or https URL", c.RedirectURL)
	case redirect.Path == "" || strings.HasSuffix(redirect.Path, "/"):
		return Auth{}, fmt.Errorf("admin: OIDCAuth: redirect URL %q: want a path of its own on the admin server, e.g. /oidc/callback", c.RedirectURL)
	case redirect.RawQuery != "" || redirect.ForceQuery || strings.Contains(c.RedirectURL, "#"):
		return Auth{}, fmt.Errorf("admin: OIDCAuth: redirect URL %q: want no query or fragment", c.RedirectURL)
	}
	o := &oidcAuth{redirect: c.RedirectURL, callback: redirect.Path, secure: redirect.Scheme == "https"}
	for _, rules := range []struct {
		rules    []string
		operator bool
	}{{c.Operators, true}, {c.Viewers, false}} {
		for _, rule := range rules.rules {
			claim, value, ok := strings.Cut(rule, "=")
			if !ok || claim == "" {
				return Auth{}, fmt.Errorf("admin: OIDCAuth: rule %q: want claim=value", rule)
			}
			o.rules = append(o.rules, claimRule{claim: claim, value: value, operator: rules.operator})
		}
	}
	if len(o.rules) == 0 {
		return Auth{}, errors.New("admin: OIDCAuth: no rule names who may use it")
	}
	provider, err := oidc.NewProvider(ctx, c.Issuer)
	if err != nil {
		return Auth{}, fmt.Errorf("admin: OIDCAuth: reading the provider's discovery document: %w", err)
	}
	o.verifier = provider.Verifier(&oidc.Config{ClientID: c.ClientID})
	o.oauth = oauth2.Config{
		ClientID:     c.ClientID,
		ClientSecret: c.ClientSecret,
		Endpoint:     provider.Endpoint(),
		RedirectURL:  c.RedirectURL,
		Scopes:       append([]string{oidc.ScopeOpenID, "email", "profile"}, c.Scopes...),
	}
	// What decides who signs in, and how, keys and names the cookies: a
	// sign-in is accepted only by the admin servers with the same provider,
	// client and rules, and one on another port of the host, which the
	// browser sends the same cookies to, keeps its own.
	h := sha256.New()
	for _, s := range []string{c.Issuer, c.ClientID, c.RedirectURL} {
		_, _ = fmt.Fprintf(h, "%q\n", s)
	}
	for _, rule := range o.rules {
		_, _ = fmt.Fprintf(h, "%q %v\n", rule.claim+"="+rule.value, rule.operator)
	}
	id := h.Sum(nil)
	o.session = sessionCookie + hex.EncodeToString(id[:6])
	o.login = loginCookie + hex.EncodeToString(id[:6]) + "_"
	if o.key, err = hkdf.Key(sha256.New, []byte(c.ClientSecret), id, "urdr admin sign-in", 32); err != nil {
		return Auth{}, err
	}
	return Auth{authenticate: o.authenticate}, nil
}

// oidcAuth is OIDCAuth's provider, client and rules.
type oidcAuth struct {
	oauth    oauth2.Config
	verifier *oidc.IDTokenVerifier
	rules    []claimRule
	// callback is the redirect URL's path, and secure whether it is
	// https, so that the cookies are sent over https alone.
	callback string
	secure   bool
	// redirect is the redirect URL.
	redirect string
	// session and login are the cookies' names (a sign-in begun's followed
	// by its state), and key signs them.
	session, login string
	key            []byte
}

// claimRule matches the ID tokens whose claim is, or holds, the value.
type claimRule struct {
	claim, value string
	operator     bool
}

// session is a sign-in, kept in a cookie.
type session struct {
	Name     string `json:"n"`
	Operator bool   `json:"o"`
	Expires  int64  `json:"e"`
}

// login is a sign-in begun, kept in a cookie until the provider sends the
// browser back: what the callback checks, and where to go then (the
// request's URI, as the admin server saw it).
type login struct {
	State    string `json:"s"`
	Nonce    string `json:"n"`
	Verifier string `json:"v"`
	Return   string `json:"r"`
	Expires  int64  `json:"e"`
}

var rpcErrors = connecthttp.NewErrorWriter()

func (o *oidcAuth) authenticate(w http.ResponseWriter, r *http.Request) (User, bool) {
	if o.isCallback(r.URL.Path) {
		if q := r.URL.Query(); q.Has(beginParam) && !q.Has("state") {
			o.begin(w, r, q.Get(beginParam))
		} else {
			o.signedIn(w, r)
		}
		return User{}, false
	}
	var s session
	if c, err := r.Cookie(o.session); err == nil && o.open(o.session, c.Value, &s) && time.Now().Unix() < s.Expires {
		return User{Name: s.Name, Operator: s.Operator}, true
	}
	if token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok {
		u, err := o.bearer(r.Context(), token)
		if err != nil {
			refuse(w, r, err)
			return User{}, false
		}
		return u, true
	}
	if isRPC(r) || r.Method != http.MethodGet && r.Method != http.MethodHead {
		refuse(w, r, connect.Errorf(connect.CodeUnauthenticated, "not signed in, or the sign-in ended: open the console again to sign in, or send an ID token (Authorization: Bearer)"))
		return User{}, false
	}
	o.signIn(w, r)
	return User{}, false
}

// isCallback reports whether the path is the redirect URL's, or ends it
// from a "/" on, as it does behind a proxy that strips a prefix.
func (o *oidcAuth) isCallback(path string) bool {
	return path == o.callback || strings.HasPrefix(path, "/") && strings.HasSuffix(o.callback, path) && path != "/"
}

// bearer returns the user an ID token names, when the provider issued it
// to the client and a rule matches it.
func (o *oidcAuth) bearer(ctx context.Context, raw string) (User, error) {
	token, err := o.verifier.Verify(ctx, raw)
	if err != nil {
		return User{}, connect.Errorf(connect.CodeUnauthenticated, "the bearer token is not an ID token the provider issued to the admin server: %v", err)
	}
	return o.user(token)
}

// user returns who the ID token names, with what the rules let them do.
func (o *oidcAuth) user(token *oidc.IDToken) (User, error) {
	var claims map[string]any
	if err := token.Claims(&claims); err != nil {
		return User{}, connect.Errorf(connect.CodeUnauthenticated, "reading the ID token's claims: %v", err)
	}
	// Some providers send it as a string.
	if verified, ok := claims["email_verified"]; ok && scalar(verified) == "false" {
		delete(claims, "email")
	}
	u := User{Name: token.Subject}
	for _, claim := range []string{"email", "preferred_username"} {
		if name, _ := claims[claim].(string); name != "" {
			u.Name = name
			break
		}
	}
	matched := false
	for _, rule := range o.rules {
		if rule.matches(claims) {
			matched = true
			u.Operator = u.Operator || rule.operator
		}
	}
	if !matched {
		return User{}, connect.Errorf(connect.CodePermissionDenied, "%s may not use the admin server: no rule matches their ID token", u.Name)
	}
	return u, nil
}

func (r claimRule) matches(claims map[string]any) bool {
	switch v := claims[r.claim].(type) {
	case []any:
		return slices.ContainsFunc(v, func(e any) bool { return scalar(e) == r.value })
	case nil:
		return false
	default:
		return scalar(v) == r.value
	}
}

// scalar is a JSON string, number or boolean as a rule writes it, or
// something no rule matches.
func scalar(v any) string {
	switch v := v.(type) {
	case string:
		return v
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(v)
	}
	return "\x00"
}

// signIn sends the browser to the redirect URL to begin a sign-in there,
// on the host the provider sends it back to and the cookies are on,
// whatever host it came on. The page is as the admin server saw it, as the
// callback's path will be, so that it comes back to the page through a
// proxy that strips a prefix too.
func (o *oidcAuth) signIn(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Has(beginParam) {
		// Sent here by signIn: the redirect URL did not reach the callback.
		http.Error(w, "The redirect URL "+o.redirect+" does not reach this admin server's callback: the path it sees for it must be the URL's, or end it after a proxy strips a prefix.", http.StatusInternalServerError)
		return
	}
	page := r.URL.EscapedPath()
	if r.URL.RawQuery != "" {
		page += "?" + r.URL.RawQuery
	}
	http.Redirect(w, r, o.redirect+"?"+url.Values{beginParam: {page}}.Encode(), http.StatusFound)
}

// begin sends the browser to the provider to sign in, keeping what the
// callback checks in a cookie, and the page to come back to.
func (o *oidcAuth) begin(w http.ResponseWriter, r *http.Request, page string) {
	if !strings.HasPrefix(page, "/") {
		page = "/"
	}
	l := login{
		State:    rand.Text(),
		Nonce:    rand.Text(),
		Verifier: oauth2.GenerateVerifier(),
		Return:   page,
		Expires:  time.Now().Add(loginTTL).Unix(),
	}
	// A long page would make the cookie too long for a browser, or the
	// cookies of a few sign-ins begun too long for a proxy, to keep.
	if len(l.Return) > maxReturn {
		l.Return = "/"
	}
	o.setCookie(w, o.login+l.State, o.seal(o.login, l), loginTTL)
	http.Redirect(w, r, o.oauth.AuthCodeURL(l.State, oidc.Nonce(l.Nonce), oauth2.S256ChallengeOption(l.Verifier)), http.StatusFound)
}

// signedIn finishes a sign-in the provider sends the browser back from:
// it keeps the user in the session cookie and sends the browser to the
// page it first asked for.
func (o *oidcAuth) signedIn(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	state := q.Get("state")
	if e := q.Get("error"); e != "" {
		if _, err := r.Cookie(o.login + state); state != "" && err == nil {
			o.setCookie(w, o.login+state, "", 0)
		}
		http.Error(w, "The identity provider did not sign you in: "+e+" "+q.Get("error_description"), http.StatusUnauthorized)
		return
	}
	var l login
	c, err := r.Cookie(o.login + state)
	if state == "" || err != nil || !o.open(o.login, c.Value, &l) || l.State != state || time.Now().Unix() >= l.Expires {
		http.Error(w, "The sign-in was not begun here, or took too long: open the console again.", http.StatusBadRequest)
		return
	}
	o.setCookie(w, o.login+state, "", 0)
	token, err := o.oauth.Exchange(r.Context(), q.Get("code"), oauth2.VerifierOption(l.Verifier))
	if err != nil {
		http.Error(w, "The identity provider refused the sign-in: "+err.Error(), http.StatusBadGateway)
		return
	}
	raw, _ := token.Extra("id_token").(string)
	id, err := o.verifier.Verify(r.Context(), raw)
	if err != nil {
		http.Error(w, "The identity provider's ID token does not verify: "+err.Error(), http.StatusBadGateway)
		return
	}
	if id.Nonce != l.Nonce {
		http.Error(w, "The ID token is not for this sign-in: open the console again.", http.StatusBadRequest)
		return
	}
	u, err := o.user(id)
	if err != nil {
		refuse(w, r, err)
		return
	}
	o.setCookie(w, o.session, o.seal(o.session, session{Name: u.Name, Operator: u.Operator, Expires: time.Now().Add(sessionTTL).Unix()}), sessionTTL)
	// Not http.Redirect, which would resolve the relative URL against the
	// path the admin server saw.
	w.Header().Set("Location", back(r.URL.Path, l.Return))
	w.WriteHeader(http.StatusFound)
}

// back returns the page a sign-in began on, relative to the callback's
// path: both are as the admin server saw them, so that the browser goes
// back to the page through a proxy that strips a prefix too.
func back(callback, page string) string {
	up := strings.Count(callback, "/") - 1
	rel := strings.TrimLeft(page, "/")
	if up == 0 {
		return "./" + rel
	}
	return strings.Repeat("../", up) + rel
}

// setCookie sets the cookie for the time, or deletes it when the time is
// 0.
func (o *oidcAuth) setCookie(w http.ResponseWriter, name, value string, ttl time.Duration) {
	maxAge := int(ttl / time.Second)
	if ttl == 0 {
		maxAge = -1
	}
	http.SetCookie(w, &http.Cookie{
		Name: name, Value: value, Path: "/", MaxAge: maxAge,
		Secure: o.secure, HttpOnly: true, SameSite: http.SameSiteLaxMode,
	})
}

// seal returns v as a cookie's value, signed for the cookie named.
func (o *oidcAuth) seal(name string, v any) string {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	// A page's & < > as they are, not six bytes each.
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
	payload := base64.RawURLEncoding.EncodeToString(bytes.TrimSuffix(b.Bytes(), []byte("\n")))
	return payload + "." + base64.RawURLEncoding.EncodeToString(o.mac(name, payload))
}

// open reads into v a value seal signed for the cookie named, and reports
// whether it was.
func (o *oidcAuth) open(name, value string, v any) bool {
	payload, sig, ok := strings.Cut(value, ".")
	if !ok {
		return false
	}
	got, err := base64.RawURLEncoding.DecodeString(sig)
	if err != nil || !hmac.Equal(got, o.mac(name, payload)) {
		return false
	}
	data, err := base64.RawURLEncoding.DecodeString(payload)
	return err == nil && json.Unmarshal(data, v) == nil
}

func (o *oidcAuth) mac(name, payload string) []byte {
	m := hmac.New(sha256.New, o.key)
	m.Write([]byte(name))
	m.Write([]byte{0})
	m.Write([]byte(payload))
	return m.Sum(nil)
}

// isRPC reports whether the request is an RPC, in a protocol rpcErrors
// writes: a GET is a page unless it is a Connect GET, which has an
// encoding.
func isRPC(r *http.Request) bool {
	return rpcErrors.IsSupported(r) && (r.Method != http.MethodGet || r.URL.Query().Has("encoding"))
}

// refuse answers the request with the error, in the RPC's protocol or as
// plain text.
func refuse(w http.ResponseWriter, r *http.Request, err error) {
	if isRPC(r) {
		_ = rpcErrors.Write(w, r, err)
		return
	}
	status := http.StatusUnauthorized
	if connect.CodeOf(err) == connect.CodePermissionDenied {
		status = http.StatusForbidden
	}
	msg := err.Error()
	if ce := new(connect.Error); errors.As(err, &ce) {
		msg = ce.Message()
	}
	http.Error(w, msg, status)
}
