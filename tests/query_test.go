package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// Get answers GetAccount from an account's state.
func (a Account) Get(_ context.Context, q *testv1.GetAccountRequest) (*testv1.GetAccountResponse, error) {
	if !a.Open {
		return nil, connect.Errorf(connect.CodeNotFound, "account %s is not open", q.GetAccountId())
	}
	return testv1.GetAccountResponse_builder{Email: a.Email, Balance: a.Balance}.Build(), nil
}

func getAccountReq(id string) *testv1.GetAccountRequest {
	return testv1.GetAccountRequest_builder{AccountId: id}.Build()
}

func TestStateQueryAnswersFromTheStreamsState(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	get := testv1.NewAccountServiceGetAccountQuery(f.accounts, Account.Get)
	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	deposited, err := f.deposit.Execute(ctx, depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	got, err := get(ctx, getAccountReq("1"))
	if err != nil {
		t.Fatal(err)
	}
	if got.GetEmail() != "a@example.com" || got.GetBalance() != 5 || got.GetVersion() != deposited.Version {
		t.Errorf("GetAccount = %v, want a@example.com with 5 at version %d", got, deposited.Version)
	}

	// No events: NotFound, without reading.
	_, err = get(ctx, getAccountReq("2"))
	wantCode(t, err, connect.CodeNotFound)
	_, err = get(ctx, getAccountReq(""))
	wantCode(t, err, connect.CodeInvalidArgument)

	// A deposit to an account never opened: the state's own NotFound.
	if _, err := f.deposit.Execute(ctx, depositReq("3", 5)); err != nil {
		t.Fatal(err)
	}
	_, err = get(ctx, getAccountReq("3"))
	wantCode(t, err, connect.CodeNotFound)

	// An error that is not a Connect error is Internal.
	failing := urdr.StateQuery(f.accounts, (*testv1.GetAccountRequest).GetAccountId,
		func(Account, context.Context, *testv1.GetAccountRequest) (*testv1.GetAccountResponse, error) {
			return nil, errors.New("the disk is on fire")
		})
	_, err = failing(ctx, getAccountReq("1"))
	wantCode(t, err, connect.CodeInternal)
}

func TestPaginateRefusesAnotherKindOfToken(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	type key struct{ Name, ID string }
	items := []key{{"a", "1"}, {"b", "2"}, {"c", "3"}}
	fetch := func(_ context.Context, after *key, limit int) ([]key, error) {
		var out []key
		for _, k := range items {
			if after == nil || k.Name > after.Name || (k.Name == after.Name && k.ID > after.ID) {
				out = append(out, k)
			}
		}
		return out[:min(limit, len(out))], nil
	}
	id := func(k key) key { return k }
	first, err := urdr.Paginate(ctx, "", 2, fetch, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Items) != 2 || first.Next == "" {
		t.Fatalf("first page = %+v, want 2 items and a token", first)
	}
	second, err := urdr.Paginate(ctx, first.Next, 2, fetch, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Items) != 1 || second.Items[0] != items[2] || second.Next != "" {
		t.Errorf("second page = %+v, want the last item and no token", second)
	}
	// A token of a list keyed by something else.
	other, err := urdr.Paginate(ctx, "", 1, func(context.Context, *int64, int) ([]int64, error) { return []int64{1, 2}, nil },
		func(n int64) int64 { return n })
	if err != nil {
		t.Fatal(err)
	}
	_, err = urdr.Paginate(ctx, other.Next, 2, fetch, id)
	wantCode(t, err, connect.CodeInvalidArgument)
}

func TestPaginateKeysOfSeveralColumns(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	type key struct {
		At time.Time
		ID string
	}
	at := time.Date(2026, 11, 7, 12, 0, 0, 123456789, time.UTC)
	items := []key{{at, "a"}, {at, "b"}, {at.Add(time.Second), "a"}}
	fetch := func(_ context.Context, after *key, limit int) ([]key, error) {
		var out []key
		for _, k := range items {
			if after == nil || k.At.After(after.At) || (k.At.Equal(after.At) && k.ID > after.ID) {
				out = append(out, k)
			}
		}
		// More than asked for: Paginate keeps the page's size.
		return out, nil
	}
	var got []key
	token := ""
	for range len(items) + 1 {
		page, err := urdr.Paginate(ctx, token, 1, fetch, func(k key) key { return k })
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Items) > 1 {
			t.Fatalf("page = %+v, want at most 1 item", page)
		}
		got = append(got, page.Items...)
		if token = page.Next; token == "" {
			break
		}
	}
	if len(got) != 3 || got[1].ID != "b" || !got[2].At.Equal(at.Add(time.Second)) {
		t.Errorf("items = %+v, want all three in order", got)
	}
}

func TestPaginateEdges(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	none := func(context.Context, *string, int) ([]string, error) { return nil, nil }
	id := func(s string) string { return s }
	page, err := urdr.Paginate(ctx, "", 0, none, id)
	if err != nil || len(page.Items) != 0 || page.Next != "" {
		t.Errorf("empty list: %+v, %v, want an empty last page", page, err)
	}
	_, err = urdr.Paginate(ctx, "bnVsbA", 0, none, id) // null
	wantCode(t, err, connect.CodeInvalidArgument)
	var limit int
	_, err = urdr.Paginate(ctx, "", 0, func(_ context.Context, _ *string, n int) ([]string, error) { limit = n; return nil, nil }, id,
		urdr.WithPageSize(10, 20))
	if err != nil || limit != 11 {
		t.Errorf("limit = %d (%v), want 11: the default page and one more", limit, err)
	}
	_, err = urdr.Paginate(ctx, "", 0, func(context.Context, *string, int) ([]string, error) { return nil, context.Canceled }, id)
	wantCode(t, err, connect.CodeCanceled)
	_, err = urdr.Paginate(ctx, "", 0, func(context.Context, *string, int) ([]string, error) { return nil, errors.New("down") }, id)
	wantCode(t, err, connect.CodeInternal)
}

func TestPaginateMisusedPanics(t *testing.T) {
	t.Parallel()
	type hidden struct{ name string }
	_ = hidden{name: "a"}
	type omitted struct {
		Name string `json:"-"`
	}
	for name, call := range map[string]func(){
		"an unexported field": func() {
			_, _ = urdr.Paginate(t.Context(), "", 0, func(context.Context, *hidden, int) ([]hidden, error) { return nil, nil },
				func(h hidden) hidden { return h })
		},
		"an omitted field": func() {
			_, _ = urdr.Paginate(t.Context(), "", 0, func(context.Context, *omitted, int) ([]omitted, error) { return nil, nil },
				func(o omitted) omitted { return o })
		},
		"a pointer": func() {
			_, _ = urdr.Paginate(t.Context(), "", 0, func(context.Context, **int, int) ([]*int, error) { return nil, nil },
				func(p *int) *int { return p })
		},
		"two fields of one JSON name": func() {
			type twice struct {
				A string `json:"x"`
				B string `json:"X"`
			}
			_, _ = urdr.Paginate(t.Context(), "", 0, func(context.Context, *twice, int) ([]twice, error) { return nil, nil },
				func(k twice) twice { return k })
		},
		"an embedded type encoding itself": func() {
			type stamped struct {
				time.Time
				ID string
			}
			_, _ = urdr.Paginate(t.Context(), "", 0, func(context.Context, *stamped, int) ([]stamped, error) { return nil, nil },
				func(k stamped) stamped { return k })
		},
		"a key encoding itself only": func() {
			_, _ = urdr.Paginate(t.Context(), "", 0, func(context.Context, *textOnly, int) ([]textOnly, error) { return nil, nil },
				func(k textOnly) textOnly { return k })
		},
		"no page":            func() { urdr.WithPageSize(0, 10) },
		"a default too big":  func() { urdr.WithPageSize(20, 10) },
		"the most of int32s": func() { urdr.WithPageSize(10, math.MaxInt32) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("no panic")
				}
			}()
			call()
		})
	}
}

func TestQueryErrors(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	// A state query answering no response.
	none := urdr.StateQuery(f.accounts, (*testv1.GetAccountRequest).GetAccountId,
		func(Account, context.Context, *testv1.GetAccountRequest) (*testv1.GetAccountResponse, error) {
			return nil, nil
		},
		urdr.WithResponseVersion((*testv1.GetAccountResponse).SetVersion))
	_, err := none(ctx, getAccountReq("1"))
	wantCode(t, err, connect.CodeInternal)
}

// textOnly encodes itself as text, and does not decode itself.
type textOnly struct{ s string }

func (k textOnly) MarshalText() ([]byte, error) { return []byte(k.s), nil }

// embedded is a key's part an embedding key's JSON flattens.
type embedded struct {
	ID string
}

func TestPaginateKeysEmbeddingStructs(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	type key struct {
		embedded
		Name string
	}
	items := []key{{embedded{"1"}, "a"}, {embedded{"2"}, "a"}}
	fetch := func(_ context.Context, after *key, limit int) ([]key, error) {
		if after == nil {
			return items[:min(limit, 2)], nil
		}
		if after.ID != "1" || after.Name != "a" {
			return nil, fmt.Errorf("after = %+v, want 1 a", *after)
		}
		return items[1:], nil
	}
	first, err := urdr.Paginate(ctx, "", 1, fetch, func(k key) key { return k })
	if err != nil {
		t.Fatal(err)
	}
	second, err := urdr.Paginate(ctx, first.Next, 1, fetch, func(k key) key { return k })
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Items) != 1 || second.Items[0].ID != "2" {
		t.Errorf("second page = %+v, want the item 2", second)
	}
	// A string JSON would change.
	_, err = urdr.Paginate(ctx, "", 1, func(context.Context, *string, int) ([]string, error) { return []string{"\xff", "b"}, nil },
		func(s string) string { return s })
	wantCode(t, err, connect.CodeInternal)
}
