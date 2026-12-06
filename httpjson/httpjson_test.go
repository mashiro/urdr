package httpjson_test

import (
	"bytes"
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

func (cartRPCs) ListCarts(context.Context, *cartv1.ListCartsRequest) (*cartv1.ListCartsResponse, error) {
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
	srv := connect.NewServer(validate.NewServerInterceptor())
	cartv1connect.RegisterCartServiceHandler(srv, cartRPCs{addItem: h})
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv)
	mux.HandleFunc("/items", func(w http.ResponseWriter, r *http.Request) { httpjson.Handle(w, r, h) })
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return ts.URL + "/cart.v1.CartService/AddItem", ts.URL + "/items"
}

// answer is a response's status and JSON body.
type answer struct {
	status int
	body   map[string]any
}

func send(t *testing.T, method, url, contentType, body string) answer {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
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
	a := answer{status: res.StatusCode}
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
		// The text of a malformed body's error is each decoder's own.
		if strings.HasPrefix(body, `{"cartId":"c1","sku":"ok","quantity":"`) || body == `{"cartId":` || body == "" {
			if got.body["code"] != want.body["code"] {
				t.Errorf("%s: Handle answers %v, Connect %v", body, got.body, want.body)
			}
			continue
		}
		if !reflect.DeepEqual(got.body, want.body) {
			t.Errorf("%s: Handle answers %v, Connect %v", body, got.body, want.body)
		}
	}

	// Another content type is refused, as Connect does.
	for _, ct := range []string{"text/plain", "application/x-www-form-urlencoded", ""} {
		want := send(t, http.MethodPost, overConnect, ct, `{"cartId":"c1","sku":"ok","quantity":1}`)
		got := send(t, http.MethodPost, plain, ct, `{"cartId":"c1","sku":"ok","quantity":1}`)
		if got.status != http.StatusUnsupportedMediaType || want.status != got.status {
			t.Errorf("POST as %q: Handle answers %d, Connect %d, want 415", ct, got.status, want.status)
		}
	}
	got := send(t, http.MethodPost, plain, "application/json; charset=utf-8", `{"cartId":"c1","sku":"ok","quantity":1}`)
	if got.status != http.StatusOK || got.body["version"] != "7" {
		t.Errorf("POST as JSON with a charset: %d %v, want 200 with version 7", got.status, got.body)
	}
}

func TestHandleLimitsTheBody(t *testing.T) {
	t.Parallel()
	_, plain := servers(t, errorsBySKU(nil))
	body := `{"cartId":"c1","sku":"` + strings.Repeat("x", httpjson.MaxBytes) + `","quantity":1}`
	got := send(t, http.MethodPost, plain, "application/json", body)
	if got.status != http.StatusTooManyRequests || got.body["code"] != "resource_exhausted" {
		t.Errorf("a body over MaxBytes: %d %v, want 429 resource_exhausted", got.status, got.body)
	}
}

func TestHandleFillsTheRequestBeforeCheckingIt(t *testing.T) {
	t.Parallel()
	var seen *cartv1.AddItemRequest
	h := func(_ context.Context, r *cartv1.AddItemRequest) (*cartv1.AddItemResponse, error) {
		seen = r
		return cartv1.AddItemResponse_builder{Version: 1}.Build(), nil
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/carts/{id}/items/{sku}", func(w http.ResponseWriter, r *http.Request) {
		httpjson.Handle(w, r, h,
			func(q *cartv1.AddItemRequest) { q.SetCartId(r.PathValue("id")) },
			func(q *cartv1.AddItemRequest) { q.SetSku(r.PathValue("sku")) },
			func(q *cartv1.AddItemRequest) {
				if q.GetQuantity() == 0 {
					q.SetQuantity(1)
				}
			})
	})
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	// A GET has no body: the fill functions make the whole request.
	if got := send(t, http.MethodGet, ts.URL+"/carts/c1/items/apple", "", ""); got.status != http.StatusOK {
		t.Fatalf("GET: %d %v, want 200", got.status, got.body)
	}
	if seen.GetCartId() != "c1" || seen.GetSku() != "apple" || seen.GetQuantity() != 1 {
		t.Errorf("GET made %v, want c1, apple, 1", seen)
	}
	// The path's fields fill in what the body leaves out, in order.
	if got := send(t, http.MethodPost, ts.URL+"/carts/c2/items/pear", "application/json", `{"quantity":3}`); got.status != http.StatusOK {
		t.Fatalf("POST: %d %v, want 200", got.status, got.body)
	}
	if seen.GetCartId() != "c2" || seen.GetSku() != "pear" || seen.GetQuantity() != 3 {
		t.Errorf("POST made %v, want c2, pear, 3", seen)
	}
	// The rules are checked on the filled request.
	got := send(t, http.MethodPost, ts.URL+"/carts/c3/items/pear", "application/json", `{"quantity":-1}`)
	if got.status != http.StatusBadRequest || got.body["code"] != "invalid_argument" {
		t.Errorf("POST breaking a rule: %d %v, want 400 invalid_argument", got.status, got.body)
	}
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
	overConnect, _ := servers(t, errorsBySKU(errs))
	errs["ok"] = nil
	for sku, err := range errs {
		body, _ := json.Marshal(map[string]any{"cartId": "c1", "sku": sku, "quantity": 1})
		res, postErr := http.Post(overConnect, "application/json", bytes.NewReader(body))
		if postErr != nil {
			t.Fatal(postErr)
		}
		_ = res.Body.Close()
		if got := httpjson.Status(err); got != res.StatusCode {
			t.Errorf("Status(%s: %v) = %d, Connect answers %d", sku, err, got, res.StatusCode)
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
