package urdr_test

import (
	"context"
	"net/http/httptest"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

func TestRunRecordsWhatTheAppRegistered(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	ledger := urdr.NewView(f.app, "ledger")
	urdr.Observe(ledger, f.accounts, ledgerWriter(f.db))
	bonus := urdr.NewAction(f.app, "bonus", urdr.WithWorkers(2))
	reacting.OnEvery(bonus, f.accounts, "bonus", func(context.Context, reacting.Event[*testv1.AccountEvent]) error { return nil })
	f.migrate(t, ledgerTable)
	s := f.another()
	run(t, f.app)

	var entries []store.RegistryEntry
	eventually(t, "Run records the registry", func() bool {
		var err error
		if entries, err = readRegistry(ctx, s); err != nil {
			t.Fatal(err)
		}
		return len(entries) > 0
	})
	type key struct {
		kind store.Kind
		name string
	}
	var keys []key
	data := map[key][]byte{}
	for _, e := range entries {
		k := key{e.Kind, e.Name}
		keys = append(keys, k)
		data[k] = e.Data
		if e.Digest == "" || e.FirstSeenAt.IsZero() || e.LastSeenAt.IsZero() {
			t.Errorf("entry = %+v, want a digest and times", e)
		}
	}
	want := []key{
		{store.KindCommand, "urdrtest.v1.DepositRequest"}, {store.KindCommand, "urdrtest.v1.OpenRequest"},
		{store.KindCommand, "urdrtest.v1.WithdrawRequest"},
		{store.KindHandlers, "bonus"}, {store.KindHandlers, "ledger"},
		{store.KindReactor, "bonus"}, {store.KindReactor, "ledger"},
		{store.KindStreamType, "account"},
		{store.KindUnion, "urdrtest.v1.AccountEvent"},
	}
	if !slices.Equal(keys, want) {
		t.Fatalf("entries = %v, want %v", keys, want)
	}

	var r urdrv1.Reactor
	if err := proto.Unmarshal(data[key{store.KindReactor, "bonus"}], &r); err != nil || r.GetWorkers() != 2 ||
		!slices.Equal(r.GetStreamTypes(), []string{"account"}) {
		t.Errorf("bonus = %v, %v; want 2 workers reacting to account", &r, err)
	}
	var st urdrv1.StreamType
	if err := proto.Unmarshal(data[key{store.KindStreamType, "account"}], &st); err != nil ||
		st.GetUnion() != "urdrtest.v1.AccountEvent" || !slices.Contains(st.GetCases(), "deposited") {
		t.Errorf("account = %v, %v; want its union and cases", &st, err)
	}

	// The union's files decode its events without the application's code.
	var u urdrv1.EventUnion
	if err := proto.Unmarshal(data[key{store.KindUnion, "urdrtest.v1.AccountEvent"}], &u); err != nil {
		t.Fatal(err)
	}
	files, err := protodesc.NewFiles(u.GetFiles())
	if err != nil {
		t.Fatal(err)
	}
	desc, err := files.FindDescriptorByName(protoreflect.FullName(u.GetName()))
	if err != nil {
		t.Fatal(err)
	}
	event := testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 5}.Build()}.Build()
	raw, err := proto.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	decoded := dynamicpb.NewMessage(desc.(protoreflect.MessageDescriptor))
	if err := proto.Unmarshal(raw, decoded); err != nil {
		t.Fatal(err)
	}
	amount := decoded.Get(decoded.Descriptor().Fields().ByName("deposited")).Message()
	if got := amount.Get(amount.Descriptor().Fields().ByName("amount")).Int(); got != 5 {
		t.Errorf("decoded amount = %d, want 5", got)
	}

	// A command's files are those its fields' types need, without the
	// options' files.
	var c urdrv1.CommandType
	if err := proto.Unmarshal(data[key{store.KindCommand, "urdrtest.v1.DepositRequest"}], &c); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, f := range c.GetFiles().GetFile() {
		names = append(names, f.GetName())
	}
	// A Resend has a timestamp, and another message of decision.proto a duration.
	if !slices.Equal(names, []string{"google/protobuf/duration.proto", "google/protobuf/timestamp.proto", "urdr/v1/decision.proto", "urdrtest/v1/account.proto"}) ||
		!slices.Equal(c.GetStreamTypes(), []string{"account"}) {
		t.Errorf("DepositRequest has the files %v and stream types %v", names, c.GetStreamTypes())
	}
	if files, err := protodesc.NewFiles(c.GetFiles()); err != nil {
		t.Error(err)
	} else if _, err := files.FindDescriptorByName("urdrtest.v1.DepositRequest"); err != nil {
		t.Error(err)
	}

	// GetApplication reports the same, with the stream types AdminStreams
	// names readable, which is not recorded.
	res, err := adminClient(t, f).GetApplication(ctx, &urdrv1.GetApplicationRequest{})
	if err != nil {
		t.Fatal(err)
	}
	app := res.GetApplication()
	if st.GetReadable() {
		t.Error("account was recorded readable")
	}
	st.SetReadable(true)
	if len(app.GetReactors()) != 2 || !proto.Equal(app.GetReactors()[0], &r) ||
		!proto.Equal(app.GetStreamTypes()[0], &st) || !proto.Equal(app.GetUnions()[0], &u) || !proto.Equal(app.GetCommands()[0], &c) {
		t.Errorf("GetApplication = %v, want what Run recorded", app)
	}
}

func TestGetApplicationReadsOnlyTheStreamTypesAdminStreamsNames(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	srv := httptest.NewServer(f.app.AdminHandler())
	t.Cleanup(srv.Close)
	res, err := adminClientAt(srv.URL).GetApplication(awaitCtx(t), &urdrv1.GetApplicationRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if s := res.GetApplication().GetStreamTypes(); len(s) != 1 || s[0].GetName() != "account" || s[0].GetReadable() {
		t.Errorf("stream types = %v, want account, not readable", s)
	}
}

func readRegistry(ctx context.Context, s urdr.Cell) ([]store.RegistryEntry, error) {
	var entries []store.RegistryEntry
	err := cellstate.Walk(ctx, s, 0, "registry/", func(row *urdrv1.StateEntry) error {
		var e store.RegistryEntry
		if err := cellstate.Decode(row, &e); err != nil {
			return err
		}
		entries = append(entries, e)
		return nil
	})
	return entries, err
}

func TestTheRegistryReturnsEveryEntry(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	for range 2 {
		ctx, cancel := context.WithCancel(t.Context())
		old, err := readRegistry(ctx, f.cell)
		if err != nil {
			t.Fatal(err)
		}
		urdrtest.RunContext(ctx, t, f.app)
		eventually(t, "registry refresh", func() bool {
			got, err := readRegistry(ctx, f.cell)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) == 0 {
				return false
			}
			if len(old) > 0 {
				if len(got) != len(old) {
					t.Fatal("duplicate registry entries")
				}
				for i, e := range got {
					if e.FirstSeenAt != old[i].FirstSeenAt || e.Digest != old[i].Digest {
						t.Fatal("registry identity changed")
					}
					if !e.LastSeenAt.After(old[i].LastSeenAt) {
						return false
					}
				}
			}
			return true
		})
		cancel()
	}
}
