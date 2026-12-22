package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"

	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/pluginpb"

	cartv1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// run generates the proto urdr's tests use, changed by edit, and returns the
// generated files' content by name.
func run(t *testing.T, edit func(*descriptorpb.FileDescriptorProto)) (map[string]string, error) {
	t.Helper()
	return runWith(t, "module=github.com/mashiro/urdr,default_api_level=API_OPAQUE", edit)
}

// runWith is run with the plugin's parameters.
func runWith(t *testing.T, params string, edit func(*descriptorpb.FileDescriptorProto)) (map[string]string, error) {
	t.Helper()
	return runFile(t, params, testv1.File_urdrtest_v1_account_proto, edit)
}

func runFile(t *testing.T, params string, source protoreflect.FileDescriptor, edit func(*descriptorpb.FileDescriptorProto)) (map[string]string, error) {
	t.Helper()
	var files []*descriptorpb.FileDescriptorProto
	seen := map[string]bool{}
	var add func(protoreflect.FileDescriptor)
	add = func(fd protoreflect.FileDescriptor) {
		if seen[fd.Path()] {
			return
		}
		seen[fd.Path()] = true
		imports := fd.Imports()
		for i := range imports.Len() {
			add(imports.Get(i).FileDescriptor)
		}
		files = append(files, protodesc.ToFileDescriptorProto(fd))
	}
	add(source)
	account := files[len(files)-1]
	edit(account)
	req := &pluginpb.CodeGeneratorRequest{
		FileToGenerate: []string{account.GetName()},
		Parameter:      proto.String(params),
		ProtoFile:      files,
	}
	gen, err := protogen.Options{}.New(req)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range gen.Files {
		if f.Generate {
			if err := generate(gen, f); err != nil {
				return nil, err
			}
		}
	}
	out := map[string]string{}
	for _, f := range gen.Response().GetFile() {
		out[f.GetName()] = f.GetContent()
	}
	return out, nil
}

func message(f *descriptorpb.FileDescriptorProto, name string) *descriptorpb.DescriptorProto {
	for _, m := range f.GetMessageType() {
		if m.GetName() == name {
			return m
		}
	}
	panic("no message " + name)
}

func commandOption(f *descriptorpb.FileDescriptorProto, rpc string) *urdrv1.CommandOptions {
	for _, m := range f.GetService()[0].GetMethod() {
		if m.GetName() == rpc {
			return proto.GetExtension(m.GetOptions(), urdrv1.E_Command).(*urdrv1.CommandOptions)
		}
	}
	panic("no rpc " + rpc)
}

// mark marks a field (urdr.v1.stream) with the options, or unmarks it with nil.
func mark(f *descriptorpb.FileDescriptorProto, msg, field string, o *urdrv1.StreamOptions) {
	for _, d := range message(f, msg).GetField() {
		if d.GetName() != field {
			continue
		}
		d.Options = nil
		if o != nil {
			d.Options = &descriptorpb.FieldOptions{}
			proto.SetExtension(d.Options, urdrv1.E_Stream, o)
		}
		return
	}
	panic("no field " + field)
}

func anyStream() *urdrv1.StreamOptions { return &urdrv1.StreamOptions{} }
func existing() *urdrv1.StreamOptions {
	return urdrv1.StreamOptions_builder{Existing: proto.Bool(true)}.Build()
}
func newStream() *urdrv1.StreamOptions {
	return urdrv1.StreamOptions_builder{New: proto.Bool(true)}.Build()
}

func TestGeneratesTheTestProto(t *testing.T) {
	out, err := run(t, func(*descriptorpb.FileDescriptorProto) {})
	if err != nil {
		t.Fatal(err)
	}
	code := out["internal/gen/urdrtest/v1/account.urdr.go"]
	for _, want := range []string{
		"func BindAccountServiceCommands[s1, s2, s3, s4a, s4b any](",
		"func RespondAccountServiceTransfer[A, B any](urdrCommand *urdr.Command[urdr.Both[A, B], *TransferRequest])",
		"func RespondAccountServiceDeposit[S any](",
		"func NewAccountServiceDepositCommandWith[S urdr.State[S, E], E proto.Message, I any](",
		"urdrOpts ...urdr.CommandOption[*DepositRequest]",
		// Open makes up an id (new_if_empty) and answers with it (account_id).
		"urdr.WithNewID[*OpenRequest](urdr.NewID)",
		"urdrResponse.SetAccountId(urdrResult.ID)",
		"func (b Deposited_builder) AccountEvent() *AccountEvent {",
		"func (x *Withdrawn) AccountEvent() *AccountEvent {",
		// Withdraw names the version it expects (expected_version).
		"urdr.WithExpectedVersion((*WithdrawRequest).GetExpectedVersion)",
		// Transfer decides on two streams, and makes up only the second's id.
		"(*TransferRequest).SetCommandId), urdr.WithNewSecondID[*TransferRequest](urdr.NewID)}, urdrOpts...)",
		"func NewAccountServiceTransferCommand[A urdr.State[A, EA], EA proto.Message, B urdr.State[B, EB], EB proto.Message](" +
			"urdrStreamA *urdr.Stream[A, EA], urdrStreamB *urdr.Stream[B, EB], urdrDecide urdr.Decide2[A, EA, B, EB, *TransferRequest]",
		"return urdr.NewCommand2(urdrStreamA, (*TransferRequest).GetFromId, urdrStreamB, (*TransferRequest).GetToId, urdrDecide,",
		"return urdr.NewCommand2With(urdrStreamA, (*TransferRequest).GetFromId, urdrStreamB, (*TransferRequest).GetToId, urdrLoad, urdrDecide,",
	} {
		if !strings.Contains(code, want) {
			t.Errorf("the generated code has no %q", want)
		}
	}
}

func TestTheExpectedVersionIsARequestsUint64(t *testing.T) {
	for name, tc := range map[string]struct {
		field, want string
	}{
		"not a uint64": {"command_id", "is not a uint64"},
		"missing":      {"version", `no field "version"`},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
				commandOption(f, "Withdraw").SetExpectedVersion(tc.field)
			})
			if err == nil || !strings.Contains(err.Error(), "expected_version") || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err = %v, want one about expected_version saying %q", err, tc.want)
			}
		})
	}
}

func TestAnEventUnionHoldsOnlyMessages(t *testing.T) {
	_, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		u := message(f, "AccountEvent")
		u.Field = append(u.Field, &descriptorpb.FieldDescriptorProto{
			Name: proto.String("note"), Number: proto.Int32(9), JsonName: proto.String("note"),
			Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
			OneofIndex: proto.Int32(0),
		})
	})
	if err == nil || !strings.Contains(err.Error(), "an event is a message") {
		t.Errorf("err = %v, want one saying an event is a message", err)
	}
}

func TestAResponseFieldTheOptionNamesMustExist(t *testing.T) {
	_, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		commandOption(f, "Deposit").SetVersion("account_version")
	})
	if err == nil || !strings.Contains(err.Error(), `no field "account_version"`) {
		t.Errorf("err = %v, want one naming the missing field", err)
	}
}

func TestTheOptionNamesTheResponseFields(t *testing.T) {
	out, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		for _, name := range []string{"OpenResponse", "DepositResponse", "WithdrawResponse"} {
			fields := message(f, name).GetField()
			fields[0].Name, fields[0].JsonName = proto.String("account_version"), proto.String("accountVersion")
		}
		commandOption(f, "Deposit").SetVersion("account_version")
	})
	if err != nil {
		t.Fatal(err)
	}
	code := out["internal/gen/urdrtest/v1/account.urdr.go"]
	if !strings.Contains(code, "urdrResponse.SetAccountVersion(urdrResult.Version)") {
		t.Error("RespondAccountServiceDeposit does not answer with account_version")
	}
	// Withdraw's response has no version field by default, so it gets no
	// Respond, and the service no Bind.
	if strings.Contains(code, "func RespondAccountServiceWithdraw") || strings.Contains(code, "func BindAccountServiceCommands") {
		t.Error("Withdraw was given a Respond without a version field")
	}
}

func TestTheOptionNamesTheResponseIDField(t *testing.T) {
	out, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		fields := message(f, "OpenResponse").GetField()
		fields[2].Name, fields[2].JsonName = proto.String("id"), proto.String("id")
		commandOption(f, "Open").SetId("id")
	})
	if err != nil {
		t.Fatal(err)
	}
	code := out["internal/gen/urdrtest/v1/account.urdr.go"]
	if !strings.Contains(code, "urdrResponse.SetId(urdrResult.ID)") {
		t.Error("RespondOpen does not answer with id")
	}
	// Deposit's response has no account_id, so its Respond answers without one.
	if strings.Contains(code, "urdrResponse.SetAccountId(urdrResult.ID)") {
		t.Error("a Respond answers with an id its response has no field for")
	}
}

func TestEventUnionErrors(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(*descriptorpb.FileDescriptorProto)
		want string
	}{
		"a case message twice": {func(f *descriptorpb.FileDescriptorProto) {
			u := message(f, "AccountEvent")
			again := proto.Clone(u.GetField()[0]).(*descriptorpb.FieldDescriptorProto)
			again.Name, again.JsonName, again.Number = proto.String("again"), proto.String("again"), proto.Int32(9)
			u.Field = append(u.Field, again)
		}, "more than one of its events"},
		"a reserved name": {func(f *descriptorpb.FileDescriptorProto) {
			message(f, "AccountEvent").Name = proto.String("Reset")
		}, "a method of every message"},
		"an event accessor named like the union": {func(f *descriptorpb.FileDescriptorProto) {
			message(f, "AccountEvent").Name = proto.String("GetAmount")
		}, "accessor GetAmount for field urdrtest.v1.Deposited.amount"},
		"an event field named like the union": {func(f *descriptorpb.FileDescriptorProto) {
			m := message(f, "Deposited")
			m.Field = append(m.Field, &descriptorpb.FieldDescriptorProto{
				Name: proto.String("account_event"), Number: proto.Int32(9), JsonName: proto.String("accountEvent"),
				Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
			})
		}, "builder field AccountEvent for field urdrtest.v1.Deposited.account_event"},
		"a version field that is not a uint64": {func(f *descriptorpb.FileDescriptorProto) {
			message(f, "DepositResponse").GetField()[0].Type = descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()
			commandOption(f, "Deposit").SetVersion("version")
		}, "is not a uint64"},
		"an id field that is not a string": {func(f *descriptorpb.FileDescriptorProto) {
			commandOption(f, "Open").SetId("version")
		}, "is not a string"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := run(t, tc.edit)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err = %v, want one saying %q", err, tc.want)
			}
		})
	}
}

func TestTheOpenAPIIsRefused(t *testing.T) {
	_, err := runWith(t, "module=github.com/mashiro/urdr", func(*descriptorpb.FileDescriptorProto) {})
	if err == nil || !strings.Contains(err.Error(), "default_api_level=API_OPAQUE") {
		t.Errorf("err = %v, want one asking for the Opaque API", err)
	}
}

func TestBindNamesItsParameters(t *testing.T) {
	out, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		// A request named like a type parameter, and an RPC starting with an initialism.
		message(f, "OpenRequest").Name = proto.String("S1")
		f.GetService()[0].GetMethod()[0].InputType = proto.String(".urdrtest.v1.S1")
		f.GetService()[0].GetMethod()[0].Name = proto.String("HTTPOpen")
	})
	if err != nil {
		t.Fatal(err)
	}
	want := "func BindAccountServiceCommands[s1, s2, s3, s4a, s4b any](httpOpenCommand *urdr.Command[s1, *S1], "
	if code := out["internal/gen/urdrtest/v1/account.urdr.go"]; !strings.Contains(code, want) {
		t.Errorf("the generated code has no %q", want)
	}
}

func TestCommandHelpersAreScopedByService(t *testing.T) {
	out, err := runFile(t, "module=github.com/mashiro/urdr,default_api_level=API_OPAQUE",
		testv1.File_urdrtest_v1_naming_proto, func(*descriptorpb.FileDescriptorProto) {})
	if err != nil {
		t.Fatal(err)
	}
	code := out["internal/gen/urdrtest/v1/naming.urdr.go"]
	file, err := parser.ParseFile(token.NewFileSet(), "naming.urdr.go", code, 0)
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, decl := range file.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil {
			if names[fn.Name.Name] {
				t.Errorf("duplicate generated function %s", fn.Name.Name)
			}
			names[fn.Name.Name] = true
		}
	}
	for _, service := range []string{"UserService", "OrderService"} {
		for _, prefix := range []string{"New", "Respond"} {
			want := "func " + prefix + service + "Create"
			if !strings.Contains(code, want) {
				t.Errorf("missing %s", want)
			}
		}
	}
}

func TestResponseCoordinatesMustCoexist(t *testing.T) {
	for _, name := range []string{"same field", "same oneof"} {
		t.Run(name, func(t *testing.T) {
			_, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
				if name == "same field" {
					commandOption(f, "Open").SetToken("account_id")
					return
				}
				response := message(f, "OpenResponse")
				response.OneofDecl = []*descriptorpb.OneofDescriptorProto{{Name: proto.String("coordinate")}}
				for _, field := range response.Field {
					field.OneofIndex = proto.Int32(0)
				}
			})
			if err == nil || !strings.Contains(err.Error(), "distinct fields outside the same oneof") {
				t.Fatalf("error = %v, want incompatible response coordinates", err)
			}
		})
	}
}

func queryOption(f *descriptorpb.FileDescriptorProto, rpc string) *urdrv1.QueryOptions {
	for _, m := range f.GetService()[0].GetMethod() {
		if m.GetName() == rpc {
			return proto.GetExtension(m.GetOptions(), urdrv1.E_Query).(*urdrv1.QueryOptions)
		}
	}
	panic("no rpc " + rpc)
}

func TestGeneratesTheQueries(t *testing.T) {
	out, err := run(t, func(*descriptorpb.FileDescriptorProto) {})
	if err != nil {
		t.Fatal(err)
	}
	code := out["internal/gen/urdrtest/v1/account.urdr.go"]
	for _, want := range []string{
		"return urdr.StateQuery(urdrStream, (*GetAccountRequest).GetAccountId, urdrRead, urdr.WithResponseVersion((*GetAccountResponse).SetVersion))",
		"func NewAccountServiceListLedgerQuery(urdrAwaiter urdr.Awaiter,",
		"return urdr.AwaitQuery(urdrAwaiter, (*ListLedgerRequest).GetAfter, urdrQuery)",
		"func BindAccountServiceQueries(getAccountQuery urdr.Handler[*GetAccountRequest, *GetAccountResponse], listLedgerQuery urdr.Handler[*ListLedgerRequest, *ListLedgerResponse]) AccountServiceQueries {",
		"func (q AccountServiceQueries) ListLedger(ctx context.Context, req *ListLedgerRequest) (*ListLedgerResponse, error) {",
	} {
		if !strings.Contains(code, want) {
			t.Errorf("the generated code has no %q", want)
		}
	}
}

func TestAStateQueryWithoutAVersionFieldAnswersWithoutIt(t *testing.T) {
	out, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		fields := message(f, "GetAccountResponse").GetField()
		fields[2].Name, fields[2].JsonName = proto.String("revision"), proto.String("revision")
	})
	if err != nil {
		t.Fatal(err)
	}
	code := out["internal/gen/urdrtest/v1/account.urdr.go"]
	if !strings.Contains(code, "return urdr.StateQuery(urdrStream, (*GetAccountRequest).GetAccountId, urdrRead)\n") {
		t.Error("GetAccount answers with a version field it has not")
	}
	out, err = run(t, func(f *descriptorpb.FileDescriptorProto) {
		fields := message(f, "GetAccountResponse").GetField()
		fields[2].Name, fields[2].JsonName = proto.String("revision"), proto.String("revision")
		queryOption(f, "GetAccount").SetVersion("revision")
	})
	if err != nil {
		t.Fatal(err)
	}
	if code := out["internal/gen/urdrtest/v1/account.urdr.go"]; !strings.Contains(code, "urdr.WithResponseVersion((*GetAccountResponse).SetRevision)") {
		t.Error("GetAccount does not answer with the version field its option names")
	}
}

func TestQueryOptionErrors(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(*descriptorpb.FileDescriptorProto)
		want string
	}{
		"neither": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "GetAccountRequest", "account_id", nil)
		}, "marks a field (urdr.v1.stream) or has a field named after"},
		"both": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "ListLedgerRequest", "account_id", anyStream())
			queryOption(f, "ListLedger").SetAfter("after")
		}, "after is for a query without a stream"},
		"two streams": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "ListLedgerRequest", "account_id", anyStream())
			mark(f, "ListLedgerRequest", "after", anyStream())
		}, "marks 2"},
		"a rule": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "GetAccountRequest", "account_id", existing())
		}, "takes no rule"},
		"a stream id that is not a string": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "ListLedgerRequest", "page_size", anyStream())
		}, "is not a string"},
		"an after that is not a string": {func(f *descriptorpb.FileDescriptorProto) {
			queryOption(f, "ListLedger").SetAfter("page_size")
		}, "is not a string"},
		"a missing after": {func(f *descriptorpb.FileDescriptorProto) {
			queryOption(f, "ListLedger").SetAfter("token")
		}, `no field "token"`},
		"a version without a stream": {func(f *descriptorpb.FileDescriptorProto) {
			queryOption(f, "ListLedger").SetVersion("version")
		}, "version is for a query on a stream's state"},
		"a command and a query": {func(f *descriptorpb.FileDescriptorProto) {
			for _, m := range f.GetService()[0].GetMethod() {
				if m.GetName() == "Deposit" {
					proto.SetExtension(m.GetOptions(), urdrv1.E_Query, &urdrv1.QueryOptions{})
				}
			}
		}, "a command or a query, not both"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := run(t, tc.edit)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err = %v, want one saying %q", err, tc.want)
			}
		})
	}
}

func TestAnRPCNamedAfterAnotherRPCsHandlerIsRefused(t *testing.T) {
	_, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		for _, m := range f.GetService()[0].GetMethod() {
			if m.GetName() == "ListLedger" {
				m.Name = proto.String("GetAccountHandler")
			}
		}
	})
	if err == nil || !strings.Contains(err.Error(), "GetAccountHandler takes the name of the field serving GetAccount") {
		t.Errorf("err = %v, want one naming the clash", err)
	}
}

func TestAServiceWithOnlyQueries(t *testing.T) {
	out, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		svc := f.GetService()[0]
		var queries []*descriptorpb.MethodDescriptorProto
		for _, m := range svc.GetMethod() {
			if proto.HasExtension(m.GetOptions(), urdrv1.E_Query) {
				queries = append(queries, m)
			}
		}
		svc.Method = queries
	})
	if err != nil {
		t.Fatal(err)
	}
	code := out["internal/gen/urdrtest/v1/account.urdr.go"]
	if strings.Contains(code, "AccountServiceCommands") || !strings.Contains(code, "func BindAccountServiceQueries(") {
		t.Error("a service with only queries gets the commands' struct, or no queries' struct")
	}
	if _, err := parser.ParseFile(token.NewFileSet(), "account.urdr.go", code, 0); err != nil {
		t.Errorf("the generated code does not parse: %v", err)
	}
}

func TestAnUnmarkedRPCNamedAfterAHandlerIsLeftAlone(t *testing.T) {
	_, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		for _, m := range f.GetService()[0].GetMethod() {
			if m.GetName() == "ListLedger" {
				m.Name, m.Options = proto.String("GetAccountHandler"), nil
			}
		}
	})
	if err != nil {
		t.Error(err)
	}
}

func TestACommandMarksOneOrTwoStreams(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(*descriptorpb.FileDescriptorProto)
		want string
	}{
		"none": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "DepositRequest", "account_id", nil)
		}, "urdrtest.v1.DepositRequest marks 0"},
		"three": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "TransferRequest", "command_id", anyStream())
		}, "urdrtest.v1.TransferRequest marks 3"},
		"not a string": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "DepositRequest", "amount", anyStream())
		}, "is not a string"},
		"same oneof": {func(f *descriptorpb.FileDescriptorProto) {
			request := message(f, "TransferRequest")
			request.OneofDecl = []*descriptorpb.OneofDescriptorProto{{Name: proto.String("accounts")}}
			for _, field := range request.GetField()[:2] {
				field.OneofIndex = proto.Int32(0)
			}
		}, "in the same oneof"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := run(t, tc.edit)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err = %v, want one saying %q", err, tc.want)
			}
		})
	}
}

func TestTheSecondStreamsIDIsAnswered(t *testing.T) {
	out, err := run(t, func(*descriptorpb.FileDescriptorProto) {})
	if err != nil {
		t.Fatal(err)
	}
	if code := out["internal/gen/urdrtest/v1/account.urdr.go"]; !strings.Contains(code, "urdrResponse.SetToId(urdrResult.IDs[1])") {
		t.Error("Transfer does not answer with the second stream's id in to_id")
	}
	// The id option may not take the second stream's field.
	_, err = run(t, func(f *descriptorpb.FileDescriptorProto) {
		commandOption(f, "Transfer").SetId("to_id")
	})
	if err == nil || !strings.Contains(err.Error(), "distinct fields") {
		t.Errorf("err = %v, want one about the id fields being distinct", err)
	}
}

func TestRemoteConstructorsUseDeclaredCommandID(t *testing.T) {
	files, err := run(t, func(*descriptorpb.FileDescriptorProto) {})
	if err != nil {
		t.Fatal(err)
	}
	var all strings.Builder
	for _, text := range files {
		all.WriteString(text)
	}
	for _, want := range []string{"func NewAccountServiceDepositRemote(", "(*DepositRequest).SetCommandId", "urdrtest.v1.AccountService.Deposit"} {
		if !strings.Contains(all.String(), want) {
			t.Errorf("missing generated remote binding %q", want)
		}
	}
}

// Batch reads remain ordinary typed RPCs: GetMany needs no new annotation.
func TestBatchQueryRemainsAnApplicationHandler(t *testing.T) {
	out, err := runFile(t, "module=github.com/mashiro/urdr,default_api_level=API_OPAQUE", cartv1.File_cart_v1_cart_proto, func(*descriptorpb.FileDescriptorProto) {})
	if err != nil {
		t.Fatal(err)
	}
	for name, code := range out {
		if strings.Contains(code, "GetCartsHandler") || strings.Contains(code, "NewCartServiceGetCartsQuery") {
			t.Fatalf("%s generated special batch wiring", name)
		}
	}
}

func TestRepeatedResponseTokenIsIgnoredOnlyWhenImplicit(t *testing.T) {
	for _, explicit := range []bool{false, true} {
		out, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
			for _, field := range message(f, "DepositResponse").GetField() {
				if field.GetName() == "token" {
					field.Label = descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
				}
			}
			if explicit {
				commandOption(f, "Deposit").SetToken("token")
			}
		})
		if explicit {
			if err == nil || !strings.Contains(err.Error(), "DepositResponse.token is not a string") {
				t.Fatalf("explicit token error = %v", err)
			}
		} else if err != nil || strings.Contains(out["internal/gen/urdrtest/v1/account.urdr.go"], "func RespondAccountServiceDeposit[") {
			t.Fatalf("expected no generated responder for an implicit repeated token, err = %v", err)
		}
	}
}

// The request fields command_id and expected_version need no option.
func TestRequestFieldsAreFoundByName(t *testing.T) {
	out, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		if o := commandOption(f, "Withdraw"); o.GetCommandId() != "" || o.GetExpectedVersion() != "" {
			t.Fatal("the test proto names the fields")
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	code := out["internal/gen/urdrtest/v1/account.urdr.go"]
	for _, want := range []string{
		"urdr.WithCommandID((*WithdrawRequest).GetCommandId, (*WithdrawRequest).SetCommandId)",
		"urdr.WithExpectedVersion((*WithdrawRequest).GetExpectedVersion)",
		"func NewAccountServiceWithdrawRemote(",
	} {
		if !strings.Contains(code, want) {
			t.Errorf("the generated code has no %q", want)
		}
	}
}

// A field that would silently not work is an error, unless it is the
// stream's id.
func TestARequestFieldFoundByNameHasItsType(t *testing.T) {
	for _, field := range []string{"command_id", "expected_version"} {
		_, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
			for _, d := range message(f, "WithdrawRequest").GetField() {
				if d.GetName() == field {
					d.Type = descriptorpb.FieldDescriptorProto_TYPE_BYTES.Enum()
				}
			}
		})
		if err == nil || !strings.Contains(err.Error(), "WithdrawRequest."+field+" is not a") {
			t.Errorf("%s: err = %v, want one about its type", field, err)
		}
	}
	out, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		mark(f, "DepositRequest", "account_id", nil)
		mark(f, "DepositRequest", "command_id", anyStream())
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out["internal/gen/urdrtest/v1/account.urdr.go"], "(*DepositRequest).SetCommandId") {
		t.Error("the stream's id is also the command's")
	}
}

func TestARuleSaysWhichStreamsACommandTakes(t *testing.T) {
	out, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		mark(f, "OpenRequest", "account_id", newStream())
		mark(f, "WithdrawRequest", "account_id", existing())
		mark(f, "TransferRequest", "from_id", existing())
		mark(f, "TransferRequest", "to_id", newStream())
	})
	if err != nil {
		t.Fatal(err)
	}
	code := out["internal/gen/urdrtest/v1/account.urdr.go"]
	for _, want := range []string{
		"urdr.WithNewID[*OpenRequest](urdr.NewID), urdr.WithNewStream[*OpenRequest]}, urdrOpts...)",
		"urdr.WithExistingStream[*WithdrawRequest]}, urdrOpts...)",
		"urdr.WithExistingStream[*TransferRequest], urdr.WithNewSecondID[*TransferRequest](urdr.NewID), urdr.WithNewSecondStream[*TransferRequest]}, urdrOpts...)",
	} {
		if !strings.Contains(code, want) {
			t.Errorf("the generated code has no %q", want)
		}
	}
	for _, not := range []string{
		"urdr.WithExistingStream[*DepositRequest]", "urdr.WithNewStream[*DepositRequest]", "urdr.WithNewID[*DepositRequest]",
		"urdr.WithNewID[*WithdrawRequest]", "urdr.WithNewID[*TransferRequest]",
	} {
		if strings.Contains(code, not) {
			t.Errorf("the generated code has %q, which no rule asks for", not)
		}
	}
}

func eventsOption(f *descriptorpb.FileDescriptorProto, name string) *urdrv1.EventsOptions {
	return proto.GetExtension(message(f, name).GetOptions(), urdrv1.E_Events).(*urdrv1.EventsOptions)
}

func TestTheStreamTypeIsRegisteredByName(t *testing.T) {
	out, err := run(t, func(*descriptorpb.FileDescriptorProto) {})
	if err != nil {
		t.Fatal(err)
	}
	code := out["internal/gen/urdrtest/v1/account.urdr.go"]
	for _, want := range []string{
		`const AccountStreamType = "account"`,
		`= "account.money_in"`,
		"func NewAccountStream[S urdr.State[S, *AccountEvent]](urdrApp *urdr.App) *urdr.Stream[S, *AccountEvent] {",
		"return urdr.NewStream[S, *AccountEvent](urdrApp, AccountStreamType)",
	} {
		if !strings.Contains(code, want) {
			t.Errorf("the generated code has no %q", want)
		}
	}
	// Without a stream type, only the wrapping methods are written.
	out, err = run(t, func(f *descriptorpb.FileDescriptorProto) { eventsOption(f, "AccountEvent").SetStreamType("") })
	if err != nil {
		t.Fatal(err)
	}
	code = out["internal/gen/urdrtest/v1/account.urdr.go"]
	if strings.Contains(code, "AccountStream") || !strings.Contains(code, "func (b Opened_builder) AccountEvent()") {
		t.Error("a union without a stream type has one, or has no wrapping methods")
	}
	_, err = run(t, func(f *descriptorpb.FileDescriptorProto) {
		eventsOption(f, "AccountEvent").SetStreamType("a\x00b")
	})
	if err == nil || !strings.Contains(err.Error(), "invalid stream_type") {
		t.Errorf("err = %v, want one about the stream type", err)
	}
	_, err = run(t, func(f *descriptorpb.FileDescriptorProto) {
		same := proto.Clone(message(f, "AccountEvent")).(*descriptorpb.DescriptorProto)
		same.Name = proto.String("Account")
		f.MessageType = append(f.MessageType, same)
	})
	if err == nil || !strings.Contains(err.Error(), "both stream types take the Go name Account") {
		t.Errorf("err = %v, want one about the shared name", err)
	}
}
