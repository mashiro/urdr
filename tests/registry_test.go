package urdr_test

import (
	"context"
	"database/sql"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
)

func TestRunRecordsWhatTheAppRegistered(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	ledger := urdr.NewBackground(f.app, "ledger", urdr.WithReset(func(ctx context.Context, tx *sql.Tx) error { return nil }))
	urdr.On(ledger, f.accounts, projectLedger)
	bonus := urdr.NewReactor(f.app, "bonus", urdr.WithPartitions(2))
	urdr.React(bonus, f.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error { return nil })
	f.migrate(t, ledgerTable)
	s := f.another()
	run(t, f.app)

	var entries []store.RegistryEntry
	eventually(t, "Run records the registry", func() bool {
		var err error
		if entries, err = s.Registry(ctx); err != nil {
			t.Fatal(err)
		}
		return len(entries) > 0
	})
	if err := s.RegistryData(ctx, entries); err != nil {
		t.Fatal(err)
	}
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
		{store.KindProjection, "balances"}, {store.KindProjection, "ledger"},
		{store.KindReactor, "bonus"},
		{store.KindStreamType, "account"},
		{store.KindUnion, "urdrtest.v1.AccountEvent"},
	}
	if !slices.Equal(keys, want) {
		t.Fatalf("entries = %v, want %v", keys, want)
	}

	var p urdrv1.Projection
	if err := proto.Unmarshal(data[key{store.KindProjection, "ledger"}], &p); err != nil || !p.GetBackground() || !p.GetRebuildable() ||
		!slices.Equal(p.GetStreamTypes(), []string{"account"}) {
		t.Errorf("ledger = %v, %v; want a background projection of account that can be rebuilt", &p, err)
	}
	var r urdrv1.Reactor
	if err := proto.Unmarshal(data[key{store.KindReactor, "bonus"}], &r); err != nil || r.GetPartitions() != 2 ||
		!slices.Equal(r.GetStreamTypes(), []string{"account"}) {
		t.Errorf("bonus = %v, %v; want 2 partitions reacting to account", &r, err)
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
	if fs := c.GetFiles().GetFile(); len(fs) != 1 || fs[0].GetName() != "urdrtest/v1/account.proto" || len(fs[0].GetDependency()) != 0 ||
		!slices.Equal(c.GetStreamTypes(), []string{"account"}) {
		t.Errorf("DepositRequest = %v, want its stream type and its own file alone", &c)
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
	if len(app.GetProjections()) != 2 || !proto.Equal(app.GetProjections()[1], &p) || !proto.Equal(app.GetReactors()[0], &r) ||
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

func TestTheRegistryReturnsEveryEntry(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	s := f.another()
	register := func(digest string) {
		t.Helper()
		// Each after the clock moved on, which SQLite's times need.
		time.Sleep(20 * time.Millisecond)
		err := s.Register(ctx, []store.RegistryEntry{
			{Kind: store.KindProjection, Name: "p", Digest: digest, Data: []byte(digest), Version: "v" + digest},
			{Kind: store.KindUnion, Name: "u", Digest: digest, Data: []byte(digest), Version: "v" + digest},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	register("a")
	register("b")
	// An older version recorded again (a rollback, or an old process
	// restarting) is seen again, and first seen as before.
	register("a")
	got, err := s.Registry(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range got {
		if e.Data != nil {
			t.Errorf("entry %s %s has its data", e.Name, e.Digest)
		}
	}
	if err := s.RegistryData(ctx, got); err != nil {
		t.Fatal(err)
	}
	var digests []string
	for _, e := range got {
		digests = append(digests, string(e.Kind)+":"+e.Digest+":"+string(e.Data)+":"+e.Version)
	}
	if want := []string{"projection:a:a:va", "projection:b:b:vb", "union:a:a:va", "union:b:b:vb"}; !slices.Equal(digests, want) {
		t.Fatalf("registry = %v, want %v", digests, want)
	}
	if a, b := got[0], got[1]; !a.FirstSeenAt.Before(b.FirstSeenAt) || !a.LastSeenAt.After(b.LastSeenAt) {
		t.Errorf("a seen %v to %v, b %v to %v; want a first seen first and last seen last", a.FirstSeenAt, a.LastSeenAt, b.FirstSeenAt, b.LastSeenAt)
	}
}
