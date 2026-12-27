package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/runtime/protoimpl"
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

func field(f *descriptorpb.FileDescriptorProto, msg, name string) *descriptorpb.FieldDescriptorProto {
	for _, d := range message(f, msg).GetField() {
		if d.GetName() == name {
			return d
		}
	}
	panic("no field " + msg + "." + name)
}

func drop(f *descriptorpb.FileDescriptorProto, msg, name string) {
	m, d := message(f, msg), field(f, msg, name)
	m.Field = slices.DeleteFunc(m.Field, func(other *descriptorpb.FieldDescriptorProto) bool { return other == d })
}

func rename(d *descriptorpb.FieldDescriptorProto, name string) {
	d.Name, d.JsonName = proto.String(name), proto.String(name)
}

// markRPC marks an RPC of the first service.
func markRPC(f *descriptorpb.FileDescriptorProto, rpc string, mark *protoimpl.ExtensionInfo) {
	for _, m := range f.GetService()[0].GetMethod() {
		if m.GetName() == rpc {
			proto.SetExtension(m.GetOptions(), mark, true)
			return
		}
	}
	panic("no rpc " + rpc)
}

// mark marks a field (urdr.v1.stream) with the options, or unmarks it with nil.
func mark(f *descriptorpb.FileDescriptorProto, msg, name string, o *urdrv1.StreamOptions) {
	d := field(f, msg, name)
	d.Options = nil
	if o != nil {
		d.Options = &descriptorpb.FieldOptions{}
		proto.SetExtension(d.Options, urdrv1.E_Stream, o)
	}
}

// flag sets one of the other field marks, a bool, or removes it with nil.
func flag(f *descriptorpb.FileDescriptorProto, msg, name string, mark *protoimpl.ExtensionInfo, on *bool) {
	d := field(f, msg, name)
	if d.Options == nil {
		d.Options = &descriptorpb.FieldOptions{}
	}
	if on == nil {
		proto.ClearExtension(d.Options, mark)
	} else {
		proto.SetExtension(d.Options, mark, *on)
	}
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
		// A client knows only the command service, and a server names each RPC.
		"func NewAccountServiceDepositClient(commands urdrv1connect.CommandServiceClient)",
		"func ServeAccountServiceDeposit[S any](command *urdr.Command[S, *DepositRequest], handler urdr.Handler[*DepositRequest, *DepositResponse]) urdr.CommandRPC {",
		"func ForwardAccountServiceDeposit(commands urdrv1connect.CommandServiceClient, authorize func(context.Context, *DepositRequest) *v2.Error) urdr.CommandRPC {",
		"func (b Deposited_builder) AccountEvent() *AccountEvent {",
		"func (x *Withdrawn) AccountEvent() *AccountEvent {",
		// Withdraw names the version it expects (expected_version).
		"urdr.WithExpectedVersion((*WithdrawRequest).GetExpectedVersion)",
		// Transfer decides on two streams, and makes up only the second's id.
		"(*TransferRequest).SetCommandId), urdr.WithTargetRules[*TransferRequest](\"field 1,2\"), urdr.WithNewSecondID[*TransferRequest](urdr.NewID)}, urdrOpts...)",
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

// unmark leaves the fields of a message without marks, named as no mark is.
func unmark(f *descriptorpb.FileDescriptorProto, msg string) {
	for i, d := range message(f, msg).GetField() {
		name := fmt.Sprintf("plain%d", i)
		d.Name, d.JsonName, d.Options = proto.String(name), proto.String(name), nil
	}
}

func TestMarkedResponseFieldsAnswer(t *testing.T) {
	out, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		rename(field(f, "OpenResponse", "version"), "revision")
		rename(field(f, "OpenResponse", "token"), "position")
		rename(field(f, "OpenResponse", "account_id"), "id")
		unmark(f, "WithdrawResponse")
	})
	if err != nil {
		t.Fatal(err)
	}
	code := out["internal/gen/urdrtest/v1/account.urdr.go"]
	for _, want := range []string{
		"urdrResponse.SetRevision(urdrResult.Version)", "urdrResponse.SetPosition(urdrResult.Token)", "urdrResponse.SetId(urdrResult.ID)",
	} {
		if !strings.Contains(code, want) {
			t.Errorf("the generated code has no %q", want)
		}
	}
	// Withdraw's response marks nothing, so it gets no Respond, and the
	// service no Bind.
	if strings.Contains(code, "func RespondAccountServiceWithdraw") || strings.Contains(code, "func BindAccountServiceCommands") {
		t.Error("Withdraw was given a Respond without marked fields")
	}
}

func TestMarksInAnUnmarkedRPCAreRefused(t *testing.T) {
	for _, rpc := range []string{"Deposit", "GetAccount", "ListLedger"} {
		_, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
			for _, m := range f.GetService()[0].GetMethod() {
				if m.GetName() == rpc {
					m.Options = nil
				}
			}
		})
		if err == nil || !strings.Contains(err.Error(), "marked neither (urdr.v1.command) nor (urdr.v1.query)") {
			t.Errorf("%s: err = %v, want one about the RPC's missing mark", rpc, err)
		}
	}
}

func TestARuleThatSaysNothingIsRefused(t *testing.T) {
	for name, rule := range map[string]*urdrv1.StreamOptions{
		"existing":     urdrv1.StreamOptions_builder{Existing: proto.Bool(false)}.Build(),
		"new":          urdrv1.StreamOptions_builder{New: proto.Bool(false)}.Build(),
		"new_if_empty": urdrv1.StreamOptions_builder{NewIfEmpty: proto.Bool(false)}.Build(),
	} {
		_, err := run(t, func(f *descriptorpb.FileDescriptorProto) { mark(f, "DepositRequest", "account_id", rule) })
		if err == nil || !strings.Contains(err.Error(), "DepositRequest.account_id: "+name+" = false says nothing") {
			t.Errorf("%s: err = %v, want one about the rule", name, err)
		}
	}
}

func TestANewStreamHasNoExpectedVersion(t *testing.T) {
	_, err := run(t, func(f *descriptorpb.FileDescriptorProto) { mark(f, "WithdrawRequest", "account_id", newStream()) })
	if err == nil || !strings.Contains(err.Error(), "WithdrawRequest.expected_version is the version of a stream that account_id says is new") {
		t.Errorf("err = %v, want one about the expected version", err)
	}
}

func TestMarksOutsideAnRPCsMessagesAreRefused(t *testing.T) {
	for name, edit := range map[string]func(*descriptorpb.FileDescriptorProto){
		"a message of no RPC": func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "NoopRequest", "account_id", anyStream())
		},
		"a message in a message": func(f *descriptorpb.FileDescriptorProto) {
			inner := proto.Clone(message(f, "DepositRequest")).(*descriptorpb.DescriptorProto)
			inner.Name = proto.String("Inner")
			message(f, "DepositRequest").NestedType = append(message(f, "DepositRequest").NestedType, inner)
		},
	} {
		_, err := run(t, edit)
		if err == nil || !strings.Contains(err.Error(), "is not the request or response of a command or a query") {
			t.Errorf("%s: err = %v, want one about a mark without effect", name, err)
		}
	}
	// A file without services may hold the messages of another's.
	if _, err := run(t, func(f *descriptorpb.FileDescriptorProto) { f.Service = nil }); err != nil {
		t.Error(err)
	}
}

func TestResponseMarkErrors(t *testing.T) {
	on := proto.Bool(true)
	for name, tc := range map[string]struct {
		edit func(*descriptorpb.FileDescriptorProto)
		want string
	}{
		"a version without its mark": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "DepositResponse", "version", urdrv1.E_Version, nil)
		}, "DepositResponse.version has no effect without (urdr.v1.version) = true"},
		"a token without its mark": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "DepositResponse", "token", urdrv1.E_Token, nil)
		}, "DepositResponse.token has no effect without (urdr.v1.token) = true"},
		"a stream's id without its mark": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "OpenResponse", "account_id", nil)
		}, "OpenResponse.account_id stays empty without (urdr.v1.stream) = {}"},
		"a version alone": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "DepositResponse", "token", urdrv1.E_Token, proto.Bool(false))
		}, "together"},
		"an id alone": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "OpenResponse", "version", urdrv1.E_Version, proto.Bool(false))
			flag(f, "OpenResponse", "token", urdrv1.E_Token, proto.Bool(false))
		}, "together"},
		"a version that is not a uint64": {func(f *descriptorpb.FileDescriptorProto) {
			field(f, "DepositResponse", "version").Type = descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()
		}, "DepositResponse.version is not a uint64"},
		"a repeated token": {func(f *descriptorpb.FileDescriptorProto) {
			field(f, "DepositResponse", "token").Label = descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
		}, "DepositResponse.token is not a string"},
		"a rule": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "OpenResponse", "account_id", newStream())
		}, "a response's stream takes no rule"},
		"one id of two": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "TransferResponse", "to_id", nil)
			rename(field(f, "TransferResponse", "to_id"), "other")
		}, "TransferResponse marks 1 fields (urdr.v1.stream), and the request 2"},
		"one oneof": {func(f *descriptorpb.FileDescriptorProto) {
			response := message(f, "OpenResponse")
			response.OneofDecl = []*descriptorpb.OneofDescriptorProto{{Name: proto.String("coordinate")}}
			for _, field := range response.Field {
				if field.GetName() != "decision" {
					field.OneofIndex = proto.Int32(0)
				}
			}
		}, "two marked fields are in the oneof coordinate"},
		"a request's mark": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "DepositResponse", "token", urdrv1.E_CommandId, on)
		}, "(urdr.v1.command_id) is for a request"},
		"a response's mark in a request": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "DepositRequest", "command_id", urdrv1.E_Token, on)
		}, "(urdr.v1.token) is for a response"},
		"a query's version without its mark": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "GetAccountResponse", "version", urdrv1.E_Version, nil)
		}, "GetAccountResponse.version has no effect without (urdr.v1.version) = true"},
		"a query's token": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "GetAccountResponse", "email", urdrv1.E_Token, on)
		}, "(urdr.v1.token) is for a command"},
		"a query's stream": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "GetAccountResponse", "email", anyStream())
		}, "GetAccountResponse marks a stream"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := run(t, tc.edit)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err = %v, want one saying %q", err, tc.want)
			}
		})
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
		"an event encoded as a group": {func(f *descriptorpb.FileDescriptorProto) {
			f.Syntax, f.Edition = proto.String("editions"), descriptorpb.Edition_EDITION_2023.Enum()
			message(f, "AccountEvent").GetField()[0].Options = &descriptorpb.FieldOptions{
				Features: &descriptorpb.FeatureSet{MessageEncoding: descriptorpb.FeatureSet_DELIMITED.Enum()}}
		}, "message_encoding"},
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

// TestAServiceServesItsCommandsForResending names each RPC once: the commands
// remember what Bind got, and the server's own methods handle them.
func TestAServiceServesItsCommandsForResending(t *testing.T) {
	generated := func(edit func(*descriptorpb.FileDescriptorProto)) (code, connectCode string) {
		t.Helper()
		out, err := run(t, edit)
		if err != nil {
			t.Fatal(err)
		}
		return out["internal/gen/urdrtest/v1/account.urdr.go"], out["internal/gen/urdrtest/v1/urdrtestv1connect/account.urdr.go"]
	}
	const with = "func ServeAccountServiceWithResend("
	code, connectCode := generated(func(*descriptorpb.FileDescriptorProto) {})
	if want := "ServeAccountServiceOpen(openCommand, openHandler)"; !strings.Contains(code, want) {
		t.Errorf("the generated code has no %q", want)
	}
	for _, want := range []string{with, "svc.AccountServiceCommandRPCs(svc.Open, svc.Deposit, svc.Withdraw, svc.Transfer)"} {
		if !strings.Contains(connectCode, want) {
			t.Errorf("the generated Connect code has no %q", want)
		}
	}
	// Without a Bind, nothing knows all of the commands.
	code, connectCode = generated(func(f *descriptorpb.FileDescriptorProto) {
		flag(f, "OpenResponse", "version", urdrv1.E_Version, proto.Bool(false))
		flag(f, "OpenResponse", "token", urdrv1.E_Token, proto.Bool(false))
		mark(f, "OpenResponse", "account_id", nil)
		rename(field(f, "OpenResponse", "account_id"), "opened")
	})
	if strings.Contains(code, "AccountServiceCommandRPCs") || strings.Contains(connectCode, with) {
		t.Error("a service without a Bind serves its commands for resending")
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
		"func BindAccountServiceQueries(getAccountQuery urdr.Handler[*GetAccountRequest, *GetAccountResponse], listLedgerQuery urdr.Handler[*ListLedgerRequest, *ListLedgerResponse], listAccountsQuery urdr.Handler[*ListAccountsRequest, *ListAccountsResponse]) AccountServiceQueries {",
		"func (q AccountServiceQueries) ListLedger(ctx context.Context, req *ListLedgerRequest) (*ListLedgerResponse, error) {",
	} {
		if !strings.Contains(code, want) {
			t.Errorf("the generated code has no %q", want)
		}
	}
}

func TestAQueryThatNeedsEvidenceTakesATrackedView(t *testing.T) {
	out, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		// Its field may keep the name of the other mark.
		flag(f, "ListLedgerRequest", "after", urdrv1.E_After, nil)
		flag(f, "ListLedgerRequest", "after", urdrv1.E_Applied, proto.Bool(true))
	})
	if err != nil {
		t.Fatal(err)
	}
	code := out["internal/gen/urdrtest/v1/account.urdr.go"]
	for _, want := range []string{
		"func NewAccountServiceListLedgerQuery[Tx any](urdrView *urdr.TrackedView[Tx], urdrRead func(ctx context.Context, tx Tx, q *ListLedgerRequest) (*ListLedgerResponse, error), urdrOptions ...urdr.AppliedOption[Tx, *ListLedgerRequest, *ListLedgerResponse]) urdr.AppliedHandler[*ListLedgerRequest, *ListLedgerResponse] {",
		"return urdr.AppliedQuery(urdrView, (*ListLedgerRequest).GetAfter, urdrRead, urdrOptions...)",
		"ListLedgerHandler   urdr.AppliedHandler[*ListLedgerRequest, *ListLedgerResponse]",
		"listLedgerQuery urdr.AppliedHandler[*ListLedgerRequest, *ListLedgerResponse], ",
	} {
		if !strings.Contains(code, want) {
			t.Errorf("the generated code has no %q", want)
		}
	}
	if strings.Contains(code, "urdr.AwaitQuery") {
		t.Error("the query can be served without the evidence")
	}
}

func TestAStateQueryAnswersWithTheVersionItsResponseMarks(t *testing.T) {
	out, err := run(t, func(f *descriptorpb.FileDescriptorProto) { unmark(f, "GetAccountResponse") })
	if err != nil {
		t.Fatal(err)
	}
	code := out["internal/gen/urdrtest/v1/account.urdr.go"]
	if !strings.Contains(code, "return urdr.StateQuery(urdrStream, (*GetAccountRequest).GetAccountId, urdrRead)\n") {
		t.Error("GetAccount answers with a version its response does not mark")
	}
	out, err = run(t, func(f *descriptorpb.FileDescriptorProto) {
		rename(field(f, "GetAccountResponse", "version"), "revision")
		// A query on a stream has nothing to await, whatever a name says.
		message(f, "GetAccountRequest").Field = append(message(f, "GetAccountRequest").Field, &descriptorpb.FieldDescriptorProto{
			Name: proto.String("after"), Number: proto.Int32(9), JsonName: proto.String("after"),
			Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	if code := out["internal/gen/urdrtest/v1/account.urdr.go"]; !strings.Contains(code, "urdr.WithResponseVersion((*GetAccountResponse).SetRevision)") {
		t.Error("GetAccount does not answer with the version field its response marks")
	}
}

func TestQueryOptionErrors(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(*descriptorpb.FileDescriptorProto)
		want string
	}{
		"neither": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "GetAccountRequest", "account_id", nil)
		}, "marks a field (urdr.v1.stream), (urdr.v1.after) or (urdr.v1.applied)"},
		"evidence and passage": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "ListLedgerRequest", "account_id", urdrv1.E_Applied, proto.Bool(true))
		}, "ListLedgerRequest marks both (urdr.v1.after) and (urdr.v1.applied)"},
		"evidence twice": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "ListLedgerRequest", "after", urdrv1.E_Applied, proto.Bool(true))
		}, "ListLedgerRequest marks both (urdr.v1.after) and (urdr.v1.applied)"},
		"evidence for a stream": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "GetAccountRequest", "account_id", urdrv1.E_Applied, proto.Bool(true))
		}, "(urdr.v1.applied) is for a query without a stream"},
		"both": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "ListLedgerRequest", "account_id", anyStream())
		}, "(urdr.v1.after) is for a query without a stream"},
		"two streams": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "ListLedgerRequest", "account_id", anyStream())
			mark(f, "ListLedgerRequest", "after", anyStream())
		}, "marks 2"},
		"no rule": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "GetAccountRequest", "account_id", anyStream())
		}, "GetAccountRequest.account_id must set (urdr.v1.stream).existing = true: a query"},
		"another rule": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "GetAccountRequest", "account_id", newStream())
		}, "GetAccountRequest.account_id must set (urdr.v1.stream).existing = true: a query"},
		"a stream id that is not a string": {func(f *descriptorpb.FileDescriptorProto) {
			field(f, "ListLedgerRequest", "account_id").Type = descriptorpb.FieldDescriptorProto_TYPE_INT32.Enum()
			mark(f, "ListLedgerRequest", "account_id", anyStream())
		}, "is not a string"},
		"an after that is not a string": {func(f *descriptorpb.FileDescriptorProto) {
			field(f, "ListLedgerRequest", "after").Type = descriptorpb.FieldDescriptorProto_TYPE_INT32.Enum()
		}, "is not a string"},
		"an after without its mark": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "ListLedgerRequest", "after", urdrv1.E_After, nil)
		}, "ListLedgerRequest.after has no effect without (urdr.v1.after) = true"},
		"a command's mark": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "ListLedgerRequest", "account_id", urdrv1.E_CommandId, proto.Bool(true))
		}, "(urdr.v1.command_id) is for a command"},
		"a version without a stream": {func(f *descriptorpb.FileDescriptorProto) {
			version := proto.Clone(field(f, "GetAccountResponse", "version")).(*descriptorpb.FieldDescriptorProto)
			version.Number = proto.Int32(9)
			response := message(f, "ListLedgerResponse")
			response.Field = append(response.Field, version)
		}, "(urdr.v1.version) is for a query on a stream"},
		"a value without rows": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "ListLedgerRequest", "account_id", urdrv1.E_By, proto.Bool(true))
		}, "(urdr.v1.by) is for a query whose response marks (urdr.v1.rows)"},
		"rows that are no messages": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "ListLedgerResponse", "amounts", urdrv1.E_Rows, proto.Bool(true))
			flag(f, "ListLedgerRequest", "account_id", urdrv1.E_By, proto.Bool(true))
			drop(f, "ListLedgerRequest", "after")
		}, "the rows of a list are a repeated message"},
		"a filter that nothing reads": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "ListAccountsRequest", "email", urdrv1.E_By, nil)
		}, "ListAccountsRequest.email: the request for a page of a list has"},
		"a list without a next page": {func(f *descriptorpb.FileDescriptorProto) {
			drop(f, "ListAccountsResponse", "next_page_token")
		}, "needs page_size and page_token in the request and next_page_token in the response"},
		"a list with a token to await": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "ListAccountsRequest", "email", urdrv1.E_By, proto.Bool(true))
			flag(f, "ListAccountsRequest", "email", urdrv1.E_After, proto.Bool(true))
		}, "ListAccountsRequest.email has a mark that a query with (urdr.v1.rows) does not take"},
		"rows of a command": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "DepositResponse", "decision", urdrv1.E_Rows, proto.Bool(true))
		}, "(urdr.v1.rows) is for a query's response"},
		"a command and a query": {func(f *descriptorpb.FileDescriptorProto) {
			markRPC(f, "Deposit", urdrv1.E_Query)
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

func TestAListQueryTakesTheListOfItsRows(t *testing.T) {
	enum := descriptorpb.FieldDescriptorProto_TYPE_INT64
	for name, tc := range map[string]struct {
		edit func(*descriptorpb.FileDescriptorProto)
		want []string
	}{
		"by a string": {func(*descriptorpb.FileDescriptorProto) {}, []string{
			"func NewAccountServiceListAccountsQuery(urdrList *urdr.Index[*ListedAccount, string], urdrOptions ...urdr.PageOption) urdr.Handler[*ListAccountsRequest, *ListAccountsResponse] {",
			"page, err := urdrList.Page(ctx, q.GetEmail(), q.GetPageToken(), q.GetPageSize(), urdrOptions...)",
			"r.SetAccounts(page.Items)",
			"r.SetNextPageToken(page.Next)",
		}},
		"by a number": {func(f *descriptorpb.FileDescriptorProto) { field(f, "ListAccountsRequest", "email").Type = &enum }, []string{
			"urdrList *urdr.Index[*ListedAccount, int64]",
		}},
		"the whole list": {func(f *descriptorpb.FileDescriptorProto) { drop(f, "ListAccountsRequest", "email") }, []string{
			"func NewAccountServiceListAccountsQuery(urdrList *urdr.List[*ListedAccount], urdrOptions ...urdr.PageOption)",
			"page, err := urdrList.Page(ctx, q.GetPageToken(), q.GetPageSize(), urdrOptions...)",
		}},
	} {
		out, err := run(t, tc.edit)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		for _, want := range tc.want {
			if !strings.Contains(out["internal/gen/urdrtest/v1/account.urdr.go"], want) {
				t.Errorf("%s: the generated code has no %q", name, want)
			}
		}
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
				continue
			}
			unmark(f, strings.TrimPrefix(m.GetInputType(), ".urdrtest.v1."))
			unmark(f, strings.TrimPrefix(m.GetOutputType(), ".urdrtest.v1."))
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
				unmark(f, "ListLedgerRequest")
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
			for _, name := range []string{"from_id", "to_id"} {
				field(f, "TransferRequest", name).OneofIndex = proto.Int32(0)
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
	for _, want := range []string{"func NewAccountServiceDepositRemote(", "func NewAccountServiceDepositClient(", "(*DepositRequest).SetCommandId", "urdrtest.v1.AccountService.Deposit"} {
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

// A mark, not a name, makes a field the command's.
func TestMarkedRequestFieldsAreTheCommands(t *testing.T) {
	out, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		rename(field(f, "WithdrawRequest", "command_id"), "request_key")
		// The application's own fields, whatever their names say.
		flag(f, "DepositRequest", "command_id", urdrv1.E_CommandId, proto.Bool(false))
		drop(f, "DepositRequest", "resend")
	})
	if err != nil {
		t.Fatal(err)
	}
	code := out["internal/gen/urdrtest/v1/account.urdr.go"]
	for _, want := range []string{
		"urdr.WithCommandID((*WithdrawRequest).GetRequestKey, (*WithdrawRequest).SetRequestKey)",
		"urdr.WithExpectedVersion((*WithdrawRequest).GetExpectedVersion)",
		"func NewAccountServiceWithdrawRemote(",
	} {
		if !strings.Contains(code, want) {
			t.Errorf("the generated code has no %q", want)
		}
	}
	if strings.Contains(code, "(*DepositRequest).SetCommandId") {
		t.Error("a field marked false is the command's id")
	}
}

func TestRequestMarkErrors(t *testing.T) {
	on := proto.Bool(true)
	for name, tc := range map[string]struct {
		edit func(*descriptorpb.FileDescriptorProto)
		want string
	}{
		"a command_id without its mark": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "WithdrawRequest", "command_id", urdrv1.E_CommandId, nil)
		}, "WithdrawRequest.command_id has no effect without (urdr.v1.command_id) = true"},
		"an expected_version without its mark": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "WithdrawRequest", "expected_version", urdrv1.E_ExpectedVersion, nil)
		}, "WithdrawRequest.expected_version has no effect without (urdr.v1.expected_version) = true"},
		"a command id that is not a string": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "DepositRequest", "command_id", urdrv1.E_CommandId, nil)
			flag(f, "DepositRequest", "amount", urdrv1.E_CommandId, on)
		}, "DepositRequest.amount is not a string"},
		"an expected version that is not a uint64": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "DepositRequest", "amount", urdrv1.E_ExpectedVersion, on)
		}, "DepositRequest.amount is not a uint64"},
		"two command ids": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "WithdrawRequest", "amount", urdrv1.E_CommandId, on)
		}, "WithdrawRequest marks two fields (urdr.v1.command_id)"},
		"a stream's id": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "DepositRequest", "command_id", urdrv1.E_CommandId, nil)
			flag(f, "DepositRequest", "account_id", urdrv1.E_CommandId, on)
		}, "marked both (urdr.v1.stream) and (urdr.v1.command_id)"},
		"a query's mark": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "DepositRequest", "command_id", urdrv1.E_After, on)
		}, "(urdr.v1.after) is for a query"},
		"a query's evidence": {func(f *descriptorpb.FileDescriptorProto) {
			flag(f, "DepositRequest", "command_id", urdrv1.E_Applied, on)
		}, "(urdr.v1.applied) is for a query"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := run(t, tc.edit)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err = %v, want one saying %q", err, tc.want)
			}
		})
	}
	// A stream's id may have any name.
	if _, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		drop(f, "DepositRequest", "resend")
		mark(f, "DepositRequest", "account_id", nil)
		mark(f, "DepositRequest", "command_id", anyStream())
	}); err != nil {
		t.Error(err)
	}
}

// A command with an id can only be sent again safely with both records.
func TestACommandWithAnIDNeedsAResendAndADecision(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(*descriptorpb.FileDescriptorProto)
		want string
	}{
		"no resend": {func(f *descriptorpb.FileDescriptorProto) {
			drop(f, "DepositRequest", "resend")
		}, "urdrtest.v1.DepositRequest has a command id, so it needs a field of the type urdr.v1.Resend"},
		"no decision": {func(f *descriptorpb.FileDescriptorProto) {
			drop(f, "DepositResponse", "decision")
		}, "urdrtest.v1.DepositResponse answers a command with an id, so it needs a field of the type urdr.v1.Decision"},
		"no command id": {func(f *descriptorpb.FileDescriptorProto) {
			drop(f, "DepositRequest", "command_id")
		}, "urdrtest.v1.DepositRequest has a urdr.v1.Resend, which needs a field (urdr.v1.command_id)"},
		"a list": {func(f *descriptorpb.FileDescriptorProto) {
			field(f, "DepositRequest", "resend").Label = descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
		}, "DepositRequest.resend: a command's message has one plain field of the type urdr.v1.Resend"},
		"two": {func(f *descriptorpb.FileDescriptorProto) {
			m := message(f, "DepositResponse")
			second := proto.CloneOf(field(f, "DepositResponse", "decision"))
			rename(second, "again")
			second.Number = proto.Int32(100)
			m.Field = append(m.Field, second)
		}, "DepositResponse.again: a command's message has one plain field of the type urdr.v1.Decision"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := run(t, tc.edit)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err = %v, want one saying %q", err, tc.want)
			}
		})
	}
}

// The rules follow the numbers of the fields, which a request keeps when a
// field is renamed.
func TestTargetRulesFollowTheStreamFields(t *testing.T) {
	const rules = `urdr.WithTargetRules[*DepositRequest]("field 1")`
	for name, tc := range map[string]struct {
		edit func(*descriptorpb.FileDescriptorProto)
		same bool
	}{
		"renamed": {func(f *descriptorpb.FileDescriptorProto) { rename(field(f, "DepositRequest", "account_id"), "account") }, true},
		"another field": {func(f *descriptorpb.FileDescriptorProto) {
			mark(f, "DepositRequest", "account_id", nil)
			rename(field(f, "DepositRequest", "account_id"), "former")
			other := proto.CloneOf(field(f, "DepositRequest", "former"))
			rename(other, "account_id")
			other.Number = proto.Int32(100)
			m := message(f, "DepositRequest")
			m.Field = append(m.Field, other)
			mark(f, "DepositRequest", "account_id", anyStream())
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			out, err := run(t, tc.edit)
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Contains(out["internal/gen/urdrtest/v1/account.urdr.go"], rules); got != tc.same {
				t.Errorf("has %q: %v, want %v", rules, got, tc.same)
			}
		})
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

func TestAStreamTypeHasOneUnion(t *testing.T) {
	_, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		other := proto.Clone(message(f, "AccountEvent")).(*descriptorpb.DescriptorProto)
		other.Name = proto.String("LedgerEvent")
		f.MessageType = append(f.MessageType, other)
	})
	if err == nil || !strings.Contains(err.Error(), `AccountEvent and urdrtest.v1.LedgerEvent: both have the stream_type "account"`) {
		t.Errorf("err = %v, want one about the shared stream type", err)
	}
}
