package httpjson_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"syscall"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"connectrpc.com/validate"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/mashiro/urdr"
	cartv1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
	"github.com/mashiro/urdr/examples/cart/gen/cart/v1/cartv1connect"
	"github.com/mashiro/urdr/httpjson"
)

// cartRPCs is CartService with only AddItem.
type cartRPCs struct {
	addItem urdr.Handler[*cartv1.AddItemRequest, *cartv1.AddItemResponse]
}

func (s cartRPCs) AddItem(ctx context.Context, r *cartv1.AddItemRequest) (*cartv1.AddItemResponse, error) {
	return s.addItem(ctx, r)
}

func (cartRPCs) CreateCart(context.Context, *cartv1.CreateCartRequest) (*cartv1.CreateCartResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, "not served here")
}

func (cartRPCs) RemoveItem(context.Context, *cartv1.RemoveItemRequest) (*cartv1.RemoveItemResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, "not served here")
}

func (cartRPCs) GetCart(context.Context, *cartv1.GetCartRequest) (*cartv1.GetCartResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, "not served here")
}

func (cartRPCs) GetTotals(context.Context, *cartv1.GetTotalsRequest) (*cartv1.GetTotalsResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, "not served here")
}

func (cartRPCs) GetSkuTotals(context.Context, *cartv1.GetSkuTotalsRequest) (*cartv1.GetSkuTotalsResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, "not served here")
}

func (cartRPCs) ListCarts(context.Context, *cartv1.ListCartsRequest) (*cartv1.ListCartsResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, "not served here")
}

func (cartRPCs) GetCarts(context.Context, *cartv1.GetCartsRequest) (*cartv1.GetCartsResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, "not served here")
}

// errorsBySKU is an AddItem answering with the error its request's SKU
// names, and with version 7 for any other SKU.
func errorsBySKU(errs map[string]error) urdr.Handler[*cartv1.AddItemRequest, *cartv1.AddItemResponse] {
	return func(_ context.Context, r *cartv1.AddItemRequest) (*cartv1.AddItemResponse, error) {
		if err := errs[r.GetSku()]; err != nil {
			return nil, err
		}
		return cartv1.AddItemResponse_builder{Version: 7}.Build(), nil
	}
}

// servers serves AddItem with h twice: over Connect, with protovalidate's
// interceptor as urdr serves it, and with Handle.
func servers(t *testing.T, h urdr.Handler[*cartv1.AddItemRequest, *cartv1.AddItemResponse]) (overConnect, plain string) {
	t.Helper()
	mux := connectMux(h)
	mux.HandleFunc("/items", func(w http.ResponseWriter, r *http.Request) { httpjson.Handle(w, r, h) })
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return ts.URL + connectPath, ts.URL + "/items"
}

// connectMux serves AddItem with h over Connect, at connectPath.
func connectMux(h urdr.Handler[*cartv1.AddItemRequest, *cartv1.AddItemResponse]) *http.ServeMux {
	srv := connect.NewServer(validate.NewServerInterceptor())
	cartv1connect.RegisterCartServiceHandler(srv, cartRPCs{addItem: h})
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv)
	return mux
}

const connectPath = "/cart.v1.CartService/AddItem"

// at is an AddItem request of n bytes.
func at(n int) string {
	const head, tail = `{"cartId":"c1","sku":"`, `","quantity":1}`
	return head + strings.Repeat("x", n-len(head)-len(tail)) + tail
}

// answer is a response's status and JSON body.
type answer struct {
	status int
	allow  string
	body   map[string]any
}

func send(t *testing.T, method, url, contentType, body string, header ...string) answer {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	a := answer{status: res.StatusCode, allow: res.Header.Get("Allow")}
	if len(b) > 0 {
		if err := json.Unmarshal(b, &a.body); err != nil {
			t.Fatalf("%s %s: body %q is not JSON: %v", method, url, b, err)
		}
	}
	return a
}

func TestHandleAnswersAsAConnectServerDoes(t *testing.T) {
	t.Parallel()
	detail, err := connectproto.NewErrorDetail(durationpb.New(5))
	if err != nil {
		t.Fatal(err)
	}
	errs := map[string]error{
		"rejected":     connect.NewError(connect.CodeFailedPrecondition, "the cart is checked out"),
		"not-found":    connect.NewError(connect.CodeNotFound, "no such cart"),
		"stale":        connect.NewError(connect.CodeAborted, "the cart changed"),
		"with-detail":  connect.NewError(connect.CodeResourceExhausted, "slow down").WithDetail(detail),
		"wrapped":      fmt.Errorf("adding: %w", connect.NewError(connect.CodePermissionDenied, "not yours")),
		"remote":       connect.NewError(connect.CodeNotFound, "the stock service has no such item").WithRemote(),
		"plain":        errors.New("the disk is on fire"),
		"canceled":     fmt.Errorf("reading: %w", context.Canceled),
		"os-deadline":  os.ErrDeadlineExceeded,
		"internal":     connect.NewError(connect.CodeInternal, "internal error"),
		"unavailable":  connect.NewError(connect.CodeUnavailable, "the database is away"),
		"unauthorized": connect.NewError(connect.CodeUnauthenticated, "who are you"),
	}
	overConnect, plain := servers(t, errorsBySKU(errs))
	bodies := []string{
		`{"cartId":"c1","sku":"ok","quantity":1}`,
		`{"cartId":"c1","sku":"ok","quantity":1,"color":"red"}`, // an unknown field is ignored
		`{"cartId":"c1","sku":"ok","quantity":0}`,               // breaks a rule
		`{}`,
		``,
		`{"cartId":`,
		`{"cartId":"c1","sku":"ok","quantity":"many"}`,
	}
	for sku := range errs {
		bodies = append(bodies, fmt.Sprintf(`{"cartId":"c1","sku":%q,"quantity":1}`, sku))
	}
	for _, body := range bodies {
		want := send(t, http.MethodPost, overConnect, "application/json", body)
		got := send(t, http.MethodPost, plain, "application/json", body)
		if want.status != got.status {
			t.Errorf("%s: Handle answers %d %v, Connect %d %v", body, got.status, got.body, want.status, want.body)
			continue
		}
		if !reflect.DeepEqual(got.body, want.body) {
			t.Errorf("%s: Handle answers %v, Connect %v", body, got.body, want.body)
		}
	}

	ok := `{"cartId":"c1","sku":"ok","quantity":1}`
	if got := send(t, http.MethodPost, plain, "application/json", ok); got.status != http.StatusOK || !reflect.DeepEqual(got.body, map[string]any{"version": "7"}) {
		t.Errorf("POST: %d %v, want 200 with version 7", got.status, got.body)
	}

	gz := func(data string, level int) string {
		var buf bytes.Buffer
		zw, _ := gzip.NewWriterLevel(&buf, level)
		_, _ = zw.Write([]byte(data))
		_ = zw.Close()
		return buf.String()
	}
	gzipped := gz(ok, gzip.DefaultCompression)
	bomb := gz(at(httpjson.MaxBytes+1), gzip.BestCompression) // over MaxBytes decompressed only
	big := gz(at(httpjson.MaxBytes-200), gzip.NoCompression)  // over MaxBytes compressed only
	if len(bomb) > httpjson.MaxBytes || len(big) <= httpjson.MaxBytes {
		t.Fatalf("the zip bomb is %d bytes and the big body %d", len(bomb), len(big))
	}
	for _, c := range []struct {
		name, method, contentType, body string
		header                          []string
		status                          int
	}{
		// Another content type is refused, so that a page of another site
		// cannot send one without a preflight.
		{"text", http.MethodPost, "text/plain", ok, nil, 415},
		{"form", http.MethodPost, "application/x-www-form-urlencoded", ok, nil, 415},
		{"no type", http.MethodPost, "", ok, nil, 415},
		{"latin-1", http.MethodPost, "application/json; charset=iso-8859-1", ok, nil, 415},
		{"another parameter", http.MethodPost, "application/json; foo=bar", ok, nil, 200},
		{"utf-8", http.MethodPost, "application/json; charset=UTF-8", ok, nil, 200},
		// A command answers no other method.
		{"GET", http.MethodGet, "", "", nil, 405},
		{"HEAD", http.MethodHead, "", "", nil, 405},
		{"PUT", http.MethodPut, "application/json", ok, nil, 405},
		// A compressed body.
		{"gzip", http.MethodPost, "application/json", gzipped, []string{"Content-Encoding", "gzip"}, 200},
		{"zip bomb", http.MethodPost, "application/json", bomb, []string{"Content-Encoding", "gzip"}, 429},
		{"big gzip", http.MethodPost, "application/json", big, []string{"Content-Encoding", "gzip"}, 429},
		{"truncated gzip", http.MethodPost, "application/json", gzipped[:len(gzipped)-6], []string{"Content-Encoding", "gzip"}, 400},
		{"bad gzip header", http.MethodPost, "application/json", "\x1f\x8bnot gzip at all", []string{"Content-Encoding", "gzip"}, 400},
		{"empty gzip", http.MethodPost, "application/json", "", []string{"Content-Encoding", "gzip"}, 400},
		{"brotli", http.MethodPost, "application/json", ok, []string{"Content-Encoding", "br"}, 501},
	} {
		want := send(t, c.method, overConnect, c.contentType, c.body, c.header...)
		got := send(t, c.method, plain, c.contentType, c.body, c.header...)
		if got.status != c.status || want.status != got.status || want.allow != got.allow || !reflect.DeepEqual(got.body, want.body) {
			t.Errorf("%s: Handle answers %d %q %v, Connect %d %q %v; want %d", c.name, got.status, got.allow, got.body, want.status, want.allow, want.body, c.status)
		}
	}
	// A body a framework's middleware decompressed, leaving the header.
	if got := send(t, http.MethodPost, plain, "application/json", ok, "Content-Encoding", "gzip"); got.status != http.StatusOK {
		t.Errorf("a decompressed body still marked gzip: %d %v, want 200", got.status, got.body)
	}
}

func TestHandleLimitsTheBody(t *testing.T) {
	t.Parallel()
	overConnect, plain := servers(t, errorsBySKU(nil))
	for _, c := range []struct {
		body   string
		status int
	}{
		{at(httpjson.MaxBytes), 200},
		{at(httpjson.MaxBytes + 1), 429},
	} {
		want := send(t, http.MethodPost, overConnect, "application/json", c.body)
		got := send(t, http.MethodPost, plain, "application/json", c.body)
		if got.status != c.status || want.status != got.status || !reflect.DeepEqual(got.body, want.body) {
			t.Errorf("a body of %d bytes: Handle answers %d %v, Connect %d %v; want %d", len(c.body), got.status, got.body, want.status, want.body, c.status)
		}
	}
}

func TestHandleFillsTheRequestBeforeCheckingIt(t *testing.T) {
	t.Parallel()
	var seen *cartv1.AddItemRequest
	h := func(_ context.Context, r *cartv1.AddItemRequest) (*cartv1.AddItemResponse, error) {
		seen = r
		return cartv1.AddItemResponse_builder{Version: 1}.Build(), nil
	}
	fill := func(r *http.Request) []func(*cartv1.AddItemRequest) {
		return []func(*cartv1.AddItemRequest){
			func(q *cartv1.AddItemRequest) { q.SetCartId(r.PathValue("id")) },
			func(q *cartv1.AddItemRequest) { q.SetSku(r.PathValue("sku")) },
			func(q *cartv1.AddItemRequest) {
				if q.GetQuantity() == 0 {
					q.SetQuantity(1)
				}
			},
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/carts/{id}/items/{sku}", func(w http.ResponseWriter, r *http.Request) {
		httpjson.Handle(w, r, h, fill(r)...)
	})
	mux.HandleFunc("/twice/{id}/items/{sku}", func(w http.ResponseWriter, r *http.Request) {
		httpjson.Handle(w, r, h, append(fill(r),
			func(q *cartv1.AddItemRequest) { q.SetQuantity(5) },
			func(q *cartv1.AddItemRequest) { q.SetQuantity(q.GetQuantity() * 2) })...)
	})
	mux.HandleFunc("/query/{id}/items/{sku}", func(w http.ResponseWriter, r *http.Request) {
		httpjson.HandleQuery(w, r, h, fill(r)...)
	})
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	// The path's fields fill in what the body leaves out, in order, and
	// the rules are checked after: the empty body breaks them.
	if got := send(t, http.MethodPost, ts.URL+"/carts/c1/items/apple", "application/json", `{}`); got.status != http.StatusOK {
		t.Fatalf("POST: %d %v, want 200", got.status, got.body)
	}
	if seen.GetCartId() != "c1" || seen.GetSku() != "apple" || seen.GetQuantity() != 1 {
		t.Errorf("POST made %v, want c1, apple, 1", seen)
	}
	if got := send(t, http.MethodPost, ts.URL+"/carts/c2/items/pear", "application/json", `{"quantity":3}`); got.status != http.StatusOK {
		t.Fatalf("POST: %d %v, want 200", got.status, got.body)
	}
	if seen.GetCartId() != "c2" || seen.GetSku() != "pear" || seen.GetQuantity() != 3 {
		t.Errorf("POST made %v, want c2, pear, 3", seen)
	}
	if got := send(t, http.MethodPost, ts.URL+"/twice/c2/items/pear", "application/json", `{}`); got.status != http.StatusOK || seen.GetQuantity() != 10 {
		t.Errorf("POST with fills in order: %d %v (made %v), want 200 with quantity 10", got.status, got.body, seen)
	}
	got := send(t, http.MethodPost, ts.URL+"/carts/c3/items/pear", "application/json", `{"quantity":-1}`)
	if got.status != http.StatusBadRequest || got.body["code"] != "invalid_argument" {
		t.Errorf("POST breaking a rule: %d %v, want 400 invalid_argument", got.status, got.body)
	}

	// A query answers GET, which has no body: the fill functions make the
	// whole request.
	seen = nil
	if got := send(t, http.MethodGet, ts.URL+"/query/c4/items/plum", "", ""); got.status != http.StatusOK {
		t.Fatalf("GET: %d %v, want 200", got.status, got.body)
	}
	if seen.GetCartId() != "c4" || seen.GetSku() != "plum" || seen.GetQuantity() != 1 {
		t.Errorf("GET made %v, want c4, plum, 1", seen)
	}
	if got := send(t, http.MethodPost, ts.URL+"/query/c5/items/plum", "application/json", `{"quantity":2}`); got.status != http.StatusOK || seen.GetQuantity() != 2 {
		t.Errorf("POST to a query: %d %v (made %v), want 200 with quantity 2", got.status, got.body, seen)
	}
	seen = nil
	for _, c := range []struct {
		method, body string
		status       int
		allow        string
	}{
		{http.MethodGet, `{"quantity":2}`, 415, ""},
		{http.MethodHead, "", 405, "GET, POST"},
		{http.MethodDelete, "", 405, "GET, POST"},
	} {
		got := send(t, c.method, ts.URL+"/query/c6/items/plum", "", c.body)
		if got.status != c.status || got.allow != c.allow {
			t.Errorf("%s to a query: %d (Allow %q), want %d (Allow %q)", c.method, got.status, got.allow, c.status, c.allow)
		}
	}
	if seen != nil {
		t.Errorf("a refused request was handled: %v", seen)
	}
	// A GET of unknown length: with a body, and without.
	for _, c := range []struct {
		body   string
		status int
	}{{`{"quantity":2}`, 415}, {"", 200}} {
		req, err := http.NewRequest(http.MethodGet, ts.URL+"/query/c7/items/plum", io.NopCloser(strings.NewReader(c.body)))
		if err != nil {
			t.Fatal(err)
		}
		req.ContentLength = -1
		req.TransferEncoding = []string{"chunked"}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = res.Body.Close()
		if res.StatusCode != c.status {
			t.Errorf("a chunked GET with %q: %d, want %d", c.body, res.StatusCode, c.status)
		}
	}
}

// failingBody is a request body failing with err.
type failingBody struct{ err error }

func (b failingBody) Read([]byte) (int, error) { return 0, b.err }

func TestHandleAnswersAFailedReadAsConnectDoes(t *testing.T) {
	t.Parallel()
	h := errorsBySKU(nil)
	overConnect := connectMux(h)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, c := range []struct {
		name   string
		ctx    context.Context
		err    error
		status int
	}{
		{"os deadline", t.Context(), os.ErrDeadlineExceeded, 504},
		{"context deadline", t.Context(), fmt.Errorf("read: %w", context.DeadlineExceeded), 504},
		{"reset", t.Context(), fmt.Errorf("read: %w", syscall.ECONNRESET), 499},
		{"HTTP/2 client gone", t.Context(), errors.New("client disconnected"), 499},
		{"HTTP/2 stream closed", t.Context(), errors.New("http2: stream closed"), 499},
		{"another limit", t.Context(), &http.MaxBytesError{Limit: 100}, 429},
		{"plain", t.Context(), errors.New("the network is on fire"), 500},
		{"a Connect error", t.Context(), connect.NewError(connect.CodeUnavailable, "the proxy is away"), 503},
		{"after the client left", canceled, io.ErrUnexpectedEOF, 499},
	} {
		serve := func(h http.Handler, path string) *httptest.ResponseRecorder {
			req := httptest.NewRequestWithContext(c.ctx, http.MethodPost, path, io.NopCloser(failingBody{c.err}))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			return rec
		}
		want := serve(overConnect, connectPath)
		got := serve(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { httpjson.Handle(w, r, h) }), "/items")
		if got.Code != c.status || got.Code != want.Code || !jsonEqual(t, got.Body.String(), want.Body.String()) {
			t.Errorf("%s: Handle answers %d %s, Connect %d %s; want %d", c.name, got.Code, got.Body, want.Code, want.Body, c.status)
		}
	}
}

// jsonEqual reports whether two JSON texts hold the same value.
func jsonEqual(t *testing.T, a, b string) bool {
	t.Helper()
	var va, vb any
	if err := json.Unmarshal([]byte(a), &va); err != nil {
		t.Fatalf("%q: %v", a, err)
	}
	if err := json.Unmarshal([]byte(b), &vb); err != nil {
		t.Fatalf("%q: %v", b, err)
	}
	return reflect.DeepEqual(va, vb)
}

func TestStatusIsConnectsStatus(t *testing.T) {
	t.Parallel()
	errs := map[string]error{
		"plain":                 errors.New("the disk is on fire"),
		"canceled":              context.Canceled,
		"deadline":              fmt.Errorf("query: %w", context.DeadlineExceeded),
		"os-deadline":           os.ErrDeadlineExceeded,
		"remote":                connect.NewError(connect.CodeNotFound, "not here").WithRemote(),
		"code-over-its-context": connect.NewError(connect.CodeUnavailable, "the database is away").WithCause(context.Canceled),
		"unknown-code":          connect.NewError(connect.Code(99), "failed"),
		"typed-nil":             (*connect.Error)(nil),
		"nil-before-canceled":   errors.Join((*connect.Error)(nil), context.Canceled),
	}
	for code := connect.CodeCanceled; code <= connect.CodeUnauthenticated; code++ {
		errs[code.String()] = connect.NewError(code, "failed")
		errs["wrapped-"+code.String()] = fmt.Errorf("wrapped: %w", connect.NewError(code, "failed"))
	}
	overConnect, plain := servers(t, errorsBySKU(errs))
	errs["ok"] = nil
	for sku, err := range errs {
		body, _ := json.Marshal(map[string]any{"cartId": "c1", "sku": sku, "quantity": 1})
		want := send(t, http.MethodPost, overConnect, "application/json", string(body))
		if got := httpjson.Status(err); got != want.status {
			t.Errorf("Status(%s: %v) = %d, Connect answers %d", sku, err, got, want.status)
		}
		if got := send(t, http.MethodPost, plain, "application/json", string(body)); got.status != want.status || !reflect.DeepEqual(got.body, want.body) {
			t.Errorf("%s: Handle answers %d %v, Connect %d %v", sku, got.status, got.body, want.status, want.body)
		}
	}
	// The protocol's table (https://connectrpc.com/docs/protocol/#error-codes),
	// for a few codes, in case the server above changes.
	for code, want := range map[connect.Code]int{
		connect.CodeCanceled: 499, connect.CodeFailedPrecondition: 400, connect.CodeNotFound: 404,
		connect.CodeAborted: 409, connect.CodeUnavailable: 503, connect.CodeInternal: 500,
	} {
		if got := httpjson.Status(connect.NewError(code, "failed")); got != want {
			t.Errorf("Status(%v) = %d, want %d", code, got, want)
		}
	}
}
