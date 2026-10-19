package urdr_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestGetStreamStateFoldsTheEventsUpToAVersion(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	deposits(t, f, 1, 2, 3)
	srv := httptest.NewServer(f.app.AdminHandler(urdr.AdminStreams(f.accounts)))
	t.Cleanup(srv.Close)
	client := adminClientAt(srv.URL)

	for _, tc := range []struct {
		version, want     uint64
		balance, previous int64
	}{{0, 3, 6, 3}, {2, 2, 3, 1}, {1, 1, 1, 0}} {
		res, err := client.GetStreamState(ctx, urdrv1.GetStreamStateRequest_builder{StreamType: "account", StreamId: "1", Version: tc.version}.Build())
		if err != nil {
			t.Fatal(err)
		}
		var state, previous Account
		if err := json.Unmarshal([]byte(res.GetJson()), &state); err != nil {
			t.Fatalf("json %q: %v", res.GetJson(), err)
		}
		// Before the first event, the state is the initial one.
		if err := json.Unmarshal([]byte(res.GetPreviousJson()), &previous); err != nil {
			t.Fatalf("previous json %q: %v", res.GetPreviousJson(), err)
		}
		if res.GetVersion() != tc.want || state.Balance != tc.balance || previous.Balance != tc.previous {
			t.Errorf("at %d: version %d, balance %d, before %d; want %d, %d and %d",
				tc.version, res.GetVersion(), state.Balance, previous.Balance, tc.want, tc.balance, tc.previous)
		}
	}

	for _, tc := range []struct {
		name string
		req  *urdrv1.GetStreamStateRequest
		code connect.Code
	}{
		{"past the end", urdrv1.GetStreamStateRequest_builder{StreamType: "account", StreamId: "1", Version: 4}.Build(), connect.CodeNotFound},
		{"no events", urdrv1.GetStreamStateRequest_builder{StreamType: "account", StreamId: "2"}.Build(), connect.CodeNotFound},
		{"no stream id", urdrv1.GetStreamStateRequest_builder{StreamType: "account"}.Build(), connect.CodeInvalidArgument},
		{"not readable", urdrv1.GetStreamStateRequest_builder{StreamType: "nope", StreamId: "1"}.Build(), connect.CodeNotFound},
	} {
		_, err := client.GetStreamState(ctx, tc.req)
		if connect.CodeOf(err) != tc.code {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.code)
		}
	}

	bare := httptest.NewServer(f.app.AdminHandler())
	t.Cleanup(bare.Close)
	_, err := adminClientAt(bare.URL).GetStreamState(ctx, urdrv1.GetStreamStateRequest_builder{StreamType: "account", StreamId: "1"}.Build())
	wantCode(t, err, connect.CodeNotFound)

	run(t, f.app)
	standalone := standaloneClient(t, f)
	awaitRecorded(t, standalone)
	_, err = standalone.GetStreamState(ctx, urdrv1.GetStreamStateRequest_builder{StreamType: "account", StreamId: "1"}.Build())
	wantCode(t, err, connect.CodeUnimplemented)
}

func TestGetStreamStateEncodesTheStateAsItsSnapshotsWhenTheyAreJSON(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	balance := func(a Account) ([]byte, error) { return fmt.Appendf(nil, `{"balance": %d}`, a.Balance), nil }
	for _, tc := range []struct {
		name           string
		marshal        func(Account) ([]byte, error)
		version        uint64
		want, previous string
	}{
		{"JSON", balance, 0, `{"balance": 6}`, `{"balance": 3}`},
		{"JSON before the first event", balance, 1, `{"balance": 1}`, `{"balance": 0}`},
		// As encoding/json writes them.
		{"not JSON", func(a Account) ([]byte, error) { return []byte{0x08, byte(a.Balance)}, nil }, 0,
			`{"Open": false, "Email": "", "Balance": 6, "MoneyIns": 0}`, `{"Open": false, "Email": "", "Balance": 3, "MoneyIns": 0}`},
		// Both the same way, so that they compare.
		{"JSON for one state only", func(a Account) ([]byte, error) {
			if a.Balance == 0 {
				return nil, errors.New("no balance")
			}
			return balance(a)
		}, 1, `{"Open": false, "Email": "", "Balance": 1, "MoneyIns": 0}`, `{"Open": false, "Email": "", "Balance": 0, "MoneyIns": 0}`},
	} {
		f := newFixture(t)
		f.accounts.SnapshotWith(tc.marshal, func([]byte) (Account, error) { return Account{}, errors.New("unused") })
		f.migrate(t)
		deposits(t, f, 1, 2, 3)
		srv := httptest.NewServer(f.app.AdminHandler(urdr.AdminStreams(f.accounts)))
		t.Cleanup(srv.Close)
		res, err := adminClientAt(srv.URL).GetStreamState(ctx, urdrv1.GetStreamStateRequest_builder{StreamType: "account", StreamId: "1", Version: tc.version}.Build())
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		wantJSONText(t, res.GetJson(), tc.want)
		wantJSONText(t, res.GetPreviousJson(), tc.previous)
	}
}

func TestGetStreamStateFoldsThePreviousStateFromSnapshotsBeforeIt(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.accounts.SnapshotEvery(2, "v1")
	f.accounts.SnapshotWith(func(a Account) ([]byte, error) { return json.Marshal(a) }, func(data []byte) (Account, error) {
		var a Account
		err := json.Unmarshal(data, &a)
		return a, err
	})
	f.migrate(t)
	deposits(t, f, 1, 2, 3, 4, 5)
	srv := httptest.NewServer(f.app.AdminHandler(urdr.AdminStreams(f.accounts)))
	t.Cleanup(srv.Close)
	client := adminClientAt(srv.URL)
	// A snapshot is at versions 2 and 4: the state before version 3 is the
	// one at 2, and before 2 the one at 1.
	balances := []int64{0, 1, 3, 6, 10, 15}
	for v := uint64(1); v <= 5; v++ {
		res, err := client.GetStreamState(ctx, urdrv1.GetStreamStateRequest_builder{StreamType: "account", StreamId: "1", Version: v}.Build())
		if err != nil {
			t.Fatal(err)
		}
		var state, previous Account
		if err := errors.Join(json.Unmarshal([]byte(res.GetJson()), &state), json.Unmarshal([]byte(res.GetPreviousJson()), &previous)); err != nil {
			t.Fatal(err)
		}
		if state.Balance != balances[v] || previous.Balance != balances[v-1] {
			t.Errorf("at %d: balance %d, before %d; want %d and %d", v, state.Balance, previous.Balance, balances[v], balances[v-1])
		}
	}
}
