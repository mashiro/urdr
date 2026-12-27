// Command protoc-gen-urdr writes the line urdr asks for each command RPC,
// and the methods that serve them. Mark a command RPC, and the field of its
// request that holds the stream's id:
//
//	rpc AddItem(AddItemRequest) returns (AddItemResponse) {
//	  option (urdr.v1.command) = true;
//	}
//	message AddItemRequest {
//	  string cart_id = 1 [(urdr.v1.stream) = {}];
//	}
//
// The field's rule says which streams the command takes: existing ones
// (urdr.WithExistingStream), new ones (urdr.WithNewStream), or, without a
// rule, any. With new and new_if_empty, an empty id makes a new one
// (urdr.WithNewID). A command on two streams marks two fields, and the
// first in the message is the first stream.
//
// The request also marks the string field holding the command id
// (urdr.v1.command_id) and the uint64 field holding the version the client
// expects the stream at (urdr.v1.expected_version). A field named as a mark
// but without it is an error, unless the mark is false.
//
// A request with a command id also has a field of the type urdr.v1.Resend, and
// its response one of the type urdr.v1.Decision, under any name:
//
//	message AddItemRequest {
//	  string cart_id = 1 [(urdr.v1.stream) = {}];
//	  string command_id = 2 [(urdr.v1.command_id) = true];
//	  urdr.v1.Resend resend = 3;
//	}
//	message AddItemResponse {
//	  urdr.v1.Decision decision = 1;
//	}
//
// The generated client fills in the first and checks the second, so that a
// request sent again never runs twice or on other streams.
//
// For each service with commands it writes, in the service's Go package,
// for each command:
//
//   - New<Service><RPC>Command, binding the request to a stream and a handler, with
//     the urdr options for the request's fields and the stream's rule, and
//     New<Service><RPC>CommandWith for a handler with an input
//     (urdr.NewCommandWith); both take the command's other options. When
//     the request marks two streams, they take two streams and a handler
//     deciding on both (urdr.NewCommand2, urdr.NewCommand2With);
//   - Respond<Service><RPC>, when the response marks the fields for the
//     stream's version (urdr.v1.version) and the command token
//     (urdr.v1.token): the RPC, answering with them, and with the stream's
//     id when the response marks a field (urdr.v1.stream). For a command on
//     two streams the version is the first stream's, and the response marks
//     a field for each id, in the request's order, or none;
//   - New<Service><RPC>Client, when the request has a command id: the client
//     of the RPC that can safely send a request again (urdr.CommandClient). It
//     takes the client of the server's urdr.v1.CommandService;
//   - New<Service><RPC>Remote, for the same RPCs: the command as an Action of
//     another application sends it (urdr.RemoteCommand);
//   - Serve<Service><RPC>, for the same RPCs: lets a server's CommandService
//     serve the RPC (urdr.ServeCommands), and Forward<Service><RPC>, the same
//     for a gateway in front of that server;
//
// and <Service>Commands, a struct of handlers whose methods serve the
// command RPCs, to embed in the service's implementation beside its
// queries, with Bind<Service>Commands filling it from the commands when
// each has a Respond<Service><RPC>. For a message marked (urdr.v1.events), a
// stream type's event union, it writes on each event and its builder a
// method named after the union wrapping the event in it, e.g.
// ItemAdded_builder{...}.CartEvent(), and, when the mark names a
// stream_type, New<Stream>Stream registering it, <Stream>StreamType and each
// event's name as <Union>_<Event>_name, <Stream> being the union's name
// without its ending "Event"; an event whose message is in another
// Go package gets none, as Go adds methods only in a type's own package. It
// writes code for the Opaque API: pass it default_api_level=API_OPAQUE too. For every service, with commands or not, it writes
// Serve<Service>(implementation) in the service's Connect package
// (<package>connect, as protoc-gen-connect-go names it), for App.Serve. When
// Bind<Service>Commands is there and a command has an id, it also writes
// Serve<Service>WithResend, which does what ServeCommands and each
// Serve<Service><RPC> do together.
//
// A query RPC is marked too. Its request marks the stream whose state
// answers it, or the string field holding the command token to wait for:
//
//	rpc GetCart(GetCartRequest) returns (GetCartResponse) {
//	  option (urdr.v1.query) = true;
//	}
//	message GetCartRequest {
//	  string cart_id = 1 [(urdr.v1.stream).existing = true];
//	}
//	rpc GetSkuTotals(GetSkuTotalsRequest) returns (GetSkuTotalsResponse) {
//	  option (urdr.v1.query) = true;
//	}
//	message GetSkuTotalsRequest {
//	  string sku = 1;
//	  string after = 2 [(urdr.v1.after) = true];
//	}
//
// A token marked (urdr.v1.after) waits until a View or an Action has passed the
// command's events, and one marked (urdr.v1.applied) until a tracked View has
// the evidence that it applied them.
//
// A query that reads a page of a list marks the rows in its response, and the
// value to find them by, if any, in its request:
//
//	message ListOrdersRequest {
//	  string email = 1 [(urdr.v1.by) = true];
//	  int32 page_size = 2;
//	  string page_token = 3;
//	}
//	message ListOrdersResponse {
//	  repeated Order orders = 1 [(urdr.v1.rows) = true];
//	  string next_page_token = 2;
//	}
//
// For each, it writes New<Service><RPC>Query (urdr.StateQuery, setting the
// response's version field when it has one, urdr.AwaitQuery or
// urdr.AppliedQuery, or the Page of a urdr.List or urdr.Index), and for the service <Service>Queries, a struct of handlers whose methods serve
// the query RPCs, with Bind<Service>Queries filling it.
//
// Use it with buf as a local plugin, next to protoc-gen-go:
//
//   - local: ["go", "run", "github.com/mashiro/urdr/cmd/protoc-gen-urdr"]
//     out: .
//     opt: [module=example.com/app, default_api_level=API_OPAQUE]
package main

import (
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/runtime/protoimpl"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/gofeaturespb"
	"google.golang.org/protobuf/types/pluginpb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

const (
	urdrPkg    = protogen.GoImportPath("github.com/mashiro/urdr")
	connectPkg = protogen.GoImportPath("github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect")
	contextPkg = protogen.GoImportPath("context")
	errorPkg   = protogen.GoImportPath("connectrpc.com/connect/v2")
	protoPkg   = protogen.GoImportPath("google.golang.org/protobuf/proto")
)

func main() {
	protogen.Options{}.Run(func(gen *protogen.Plugin) error {
		gen.SupportedFeatures = uint64(pluginpb.CodeGeneratorResponse_FEATURE_PROTO3_OPTIONAL) |
			uint64(pluginpb.CodeGeneratorResponse_FEATURE_SUPPORTS_EDITIONS)
		gen.SupportedEditionsMinimum = descriptorpb.Edition_EDITION_PROTO2
		gen.SupportedEditionsMaximum = descriptorpb.Edition_EDITION_2024
		for _, f := range gen.Files {
			if f.Generate {
				if err := generate(gen, f); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// command is a command RPC and its options.
type command struct {
	service *protogen.Service
	method  *protogen.Method
	// streamID is the request's field naming the stream; second the one
	// naming a second stream, for a command on two, if it has one.
	streamID, second *protogen.Field
	// rule and secondRule say which streams the command takes.
	rule, secondRule *urdrv1.StreamOptions
	commandID        *protogen.Field
	// expected is the request's field for the version the client expects
	// the stream at, if it has one.
	expected *protogen.Field
	// version (uint64) and token (string) are the response's fields, both or
	// neither.
	version, token *protogen.Field
	// id is the response's field for the stream id, if it has one;
	// secondID the one for the second stream's.
	id, secondID *protogen.Field
}

// newID is whether an empty id makes a new one.
func newID(rule *urdrv1.StreamOptions) bool { return rule.GetNew() || rule.GetNewIfEmpty() }

// streamsOf returns the request's fields marked (urdr.v1.stream), in the
// order the message declares them.
func streamsOf(msg *protogen.Message) ([]*protogen.Field, error) {
	var fields []*protogen.Field
	for _, f := range msg.Fields {
		if !proto.HasExtension(f.Desc.Options(), urdrv1.E_Stream) {
			continue
		}
		if _, err := scalarField(msg, string(f.Desc.Name()), protoreflect.StringKind); err != nil {
			return nil, err
		}
		if rule := streamRule(f); rule.HasRule() && !rule.GetExisting() && !newID(rule) {
			return nil, fmt.Errorf("%s: %s = false says nothing: leave the rule out", f.Desc.FullName(),
				rule.ProtoReflect().WhichOneof(rule.ProtoReflect().Descriptor().Oneofs().ByName("rule")).Name())
		}
		fields = append(fields, f)
	}
	return fields, nil
}

// streamRule returns the options of a field marked (urdr.v1.stream).
func streamRule(f *protogen.Field) *urdrv1.StreamOptions {
	return proto.GetExtension(f.Desc.Options(), urdrv1.E_Stream).(*urdrv1.StreamOptions)
}

func commandsOf(s *protogen.Service) ([]command, error) {
	var commands []command
	for _, m := range s.Methods {
		if !marked(m.Desc, urdrv1.E_Command) {
			continue
		}
		if m.Desc.IsStreamingClient() || m.Desc.IsStreamingServer() {
			return nil, fmt.Errorf("%s: a command is a unary RPC", m.Desc.FullName())
		}
		c := command{service: s, method: m}
		streams, err := streamsOf(m.Input)
		if err != nil {
			return nil, fmt.Errorf("%s: (urdr.v1.stream): %w", m.Desc.FullName(), err)
		}
		if len(streams) == 0 || len(streams) > 2 {
			return nil, fmt.Errorf("%s: a command's request marks one or two fields (urdr.v1.stream), and %s marks %d",
				m.Desc.FullName(), m.Input.Desc.FullName(), len(streams))
		}
		c.streamID, c.rule = streams[0], streamRule(streams[0])
		if len(streams) == 2 {
			c.second, c.secondRule = streams[1], streamRule(streams[1])
			if c.second.Oneof != nil && c.second.Oneof == c.streamID.Oneof {
				return nil, fmt.Errorf("%s: its two streams are in the same oneof", m.Desc.FullName())
			}
		}
		if c.commandID, err = markedField(m.Input, urdrv1.E_CommandId, protoreflect.StringKind); err != nil {
			return nil, fmt.Errorf("%s: %w", m.Desc.FullName(), err)
		}
		if err := c.checkResend(); err != nil {
			return nil, fmt.Errorf("%s: %w", m.Desc.FullName(), err)
		}
		if c.expected, err = markedField(m.Input, urdrv1.E_ExpectedVersion, protoreflect.Uint64Kind); err != nil {
			return nil, fmt.Errorf("%s: %w", m.Desc.FullName(), err)
		}
		if c.expected != nil && c.rule.GetNew() {
			return nil, fmt.Errorf("%s: %s is the version of a stream that %s says is new, and a new one has none",
				m.Desc.FullName(), c.expected.Desc.FullName(), c.streamID.Desc.Name())
		}
		if err := onlyFor(m.Input, "a query's request", urdrv1.E_After, urdrv1.E_Applied, urdrv1.E_By); err != nil {
			return nil, fmt.Errorf("%s: %w", m.Desc.FullName(), err)
		}
		if err := onlyFor(m.Input, "a response", urdrv1.E_Version, urdrv1.E_Token, urdrv1.E_Rows); err != nil {
			return nil, fmt.Errorf("%s: %w", m.Desc.FullName(), err)
		}
		if err := c.readResponse(); err != nil {
			return nil, fmt.Errorf("%s: %w", m.Desc.FullName(), err)
		}
		commands = append(commands, c)
	}
	return commands, nil
}

// checkResend requires the fields that make a command with an id safe to send
// again: the client's record in the request, and the server's in the response.
func (c *command) checkResend() error {
	in, out := c.method.Input, c.method.Output
	resend, err := onlyField(in, (*urdrv1.Resend)(nil))
	if err != nil {
		return err
	}
	answer, err := onlyField(out, (*urdrv1.Decision)(nil))
	if err != nil {
		return err
	}
	switch {
	case c.commandID == nil && resend:
		return fmt.Errorf("%s has a urdr.v1.Resend, which needs a field (urdr.v1.command_id)", in.Desc.FullName())
	case c.commandID != nil && !resend:
		return fmt.Errorf("%s has a command id, so it needs a field of the type urdr.v1.Resend (import \"urdr/v1/decision.proto\")", in.Desc.FullName())
	case c.commandID != nil && !answer:
		return fmt.Errorf("%s answers a command with an id, so it needs a field of the type urdr.v1.Decision (import \"urdr/v1/decision.proto\")", out.Desc.FullName())
	}
	return nil
}

// onlyField reports whether a message has a field of the type, which urdr
// finds by it. Another field of the type, a list or a member of a oneof would
// leave the one that urdr sets in doubt.
func onlyField(msg *protogen.Message, typ proto.Message) (bool, error) {
	name := typ.ProtoReflect().Descriptor().FullName()
	found := false
	for _, f := range msg.Fields {
		if f.Message == nil || f.Message.Desc.FullName() != name {
			continue
		}
		if found || f.Desc.IsList() || f.Oneof != nil && !f.Oneof.Desc.IsSynthetic() {
			return false, fmt.Errorf("%s: a command's message has one plain field of the type %s", f.Desc.FullName(), name)
		}
		found = true
	}
	return found, nil
}

// readResponse finds the response's marked fields. They are set together, by
// Respond<Service><RPC>, so a response marks none, or its version and token
// and perhaps its ids.
func (c *command) readResponse() error {
	msg := c.method.Output
	if err := onlyFor(msg, "a request", urdrv1.E_CommandId, urdrv1.E_ExpectedVersion, urdrv1.E_After, urdrv1.E_Applied, urdrv1.E_By); err != nil {
		return err
	}
	if err := onlyFor(msg, "a query's response", urdrv1.E_Rows); err != nil {
		return err
	}
	var err error
	if c.version, err = markedField(msg, urdrv1.E_Version, protoreflect.Uint64Kind); err != nil {
		return err
	}
	if c.token, err = markedField(msg, urdrv1.E_Token, protoreflect.StringKind); err != nil {
		return err
	}
	asked := []*protogen.Field{c.streamID}
	if c.second != nil {
		asked = append(asked, c.second)
	}
	ids, err := streamsOf(msg)
	if err != nil {
		return fmt.Errorf("(urdr.v1.stream): %w", err)
	}
	for _, f := range ids {
		if streamRule(f).HasRule() {
			return fmt.Errorf("%s: a response's stream takes no rule", f.Desc.FullName())
		}
	}
	for _, f := range msg.Fields {
		for _, a := range asked {
			if f.Desc.Name() == a.Desc.Name() && f.Desc.Kind() == protoreflect.StringKind && !slices.Contains(ids, f) {
				return fmt.Errorf("%s stays empty without (urdr.v1.stream) = {}", f.Desc.FullName())
			}
		}
	}
	switch {
	case len(ids) != 0 && len(ids) != len(asked):
		return fmt.Errorf("%s marks %d fields (urdr.v1.stream), and the request %d", msg.Desc.FullName(), len(ids), len(asked))
	case (c.version == nil) != (c.token == nil), len(ids) != 0 && c.version == nil:
		return fmt.Errorf("%s marks its fields (urdr.v1.version) and (urdr.v1.token) together", msg.Desc.FullName())
	}
	if len(ids) != 0 {
		c.id = ids[0]
	}
	if len(ids) == 2 {
		c.secondID = ids[1]
	}
	oneofs := map[*protogen.Oneof]bool{}
	for _, f := range append(ids, c.version, c.token) {
		if f == nil || f.Oneof == nil || f.Oneof.Desc.IsSynthetic() {
			continue
		}
		if oneofs[f.Oneof] {
			return fmt.Errorf("%s: two marked fields are in the oneof %s", msg.Desc.FullName(), f.Oneof.Desc.Name())
		}
		oneofs[f.Oneof] = true
	}
	return nil
}

// query is a query RPC and its options.
type query struct {
	service *protogen.Service
	method  *protogen.Method
	// streamID is the request's field naming the stream, for a query on
	// its state; after the request's token field, for a query that waits.
	streamID, after *protogen.Field
	// applied is whether the token waits for a tracked View's evidence, and
	// not for a View to pass.
	applied bool
	// version is the response's field for the stream's version, if it has
	// one.
	version *protogen.Field
	// rows is the response's field for the rows of a list, and by the request's
	// for the value to find them by, if it has one. The others make the page.
	rows, by                  *protogen.Field
	pageToken, size, nextPage *protogen.Field
}

func queriesOf(s *protogen.Service) ([]query, error) {
	var queries []query
	for _, m := range s.Methods {
		if !marked(m.Desc, urdrv1.E_Query) {
			continue
		}
		if marked(m.Desc, urdrv1.E_Command) {
			return nil, fmt.Errorf("%s: an RPC is a command or a query, not both", m.Desc.FullName())
		}
		if m.Desc.IsStreamingClient() || m.Desc.IsStreamingServer() {
			return nil, fmt.Errorf("%s: a query is a unary RPC", m.Desc.FullName())
		}
		q := query{service: s, method: m}
		if slices.ContainsFunc(m.Output.Fields, func(f *protogen.Field) bool { return marked(f.Desc, urdrv1.E_Rows) }) {
			if err := q.readList(); err != nil {
				return nil, fmt.Errorf("%s: %w", m.Desc.FullName(), err)
			}
			queries = append(queries, q)
			continue
		}
		if err := onlyFor(m.Input, "a query whose response marks (urdr.v1.rows)", urdrv1.E_By); err != nil {
			return nil, fmt.Errorf("%s: %w", m.Desc.FullName(), err)
		}
		streams, err := streamsOf(m.Input)
		if err != nil {
			return nil, fmt.Errorf("%s: (urdr.v1.stream): %w", m.Desc.FullName(), err)
		}
		if len(streams) == 0 {
			q.after, q.applied, err = tokenField(m.Input)
		} else {
			err = onlyFor(m.Input, "a query without a stream", urdrv1.E_After, urdrv1.E_Applied)
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", m.Desc.FullName(), err)
		}
		if err := onlyFor(m.Input, "a command's request", urdrv1.E_CommandId, urdrv1.E_ExpectedVersion); err != nil {
			return nil, fmt.Errorf("%s: %w", m.Desc.FullName(), err)
		}
		if err := onlyFor(m.Input, "a response", urdrv1.E_Version, urdrv1.E_Token, urdrv1.E_Rows); err != nil {
			return nil, fmt.Errorf("%s: %w", m.Desc.FullName(), err)
		}
		if err := onlyFor(m.Output, "a command", urdrv1.E_CommandId, urdrv1.E_ExpectedVersion, urdrv1.E_Token); err != nil {
			return nil, fmt.Errorf("%s: %w", m.Desc.FullName(), err)
		}
		if err := onlyFor(m.Output, "a request", urdrv1.E_After, urdrv1.E_Applied, urdrv1.E_By); err != nil {
			return nil, fmt.Errorf("%s: %w", m.Desc.FullName(), err)
		}
		if answered, err := streamsOf(m.Output); err != nil || len(answered) != 0 {
			return nil, fmt.Errorf("%s: %s marks a stream, which a query does not answer with", m.Desc.FullName(), m.Output.Desc.FullName())
		}
		switch {
		case len(streams) > 1:
			return nil, fmt.Errorf("%s: a query answers from one stream, and %s marks %d", m.Desc.FullName(), m.Input.Desc.FullName(), len(streams))
		case len(streams) == 1:
			q.streamID = streams[0]
			if !streamRule(q.streamID).GetExisting() {
				return nil, fmt.Errorf("%s: %s must set (urdr.v1.stream).existing = true: a query answers NotFound for any other stream",
					m.Desc.FullName(), q.streamID.Desc.FullName())
			}
			if q.version, err = markedField(m.Output, urdrv1.E_Version, protoreflect.Uint64Kind); err != nil {
				return nil, fmt.Errorf("%s: %w", m.Desc.FullName(), err)
			}
		case q.after == nil:
			return nil, fmt.Errorf("%s: a query's request marks a field (urdr.v1.stream), (urdr.v1.after) or (urdr.v1.applied), or its response the rows of a list (urdr.v1.rows)", m.Desc.FullName())
		default:
			if err := onlyFor(m.Output, "a query on a stream", urdrv1.E_Version); err != nil {
				return nil, fmt.Errorf("%s: %w", m.Desc.FullName(), err)
			}
		}
		queries = append(queries, q)
	}
	return queries, nil
}

// readList finds the fields of a query that reads a page of a list. It refuses
// all others, which nothing would read or set.
func (q *query) readList() error {
	in, out := q.method.Input, q.method.Output
	for _, f := range in.Fields {
		switch name := f.Desc.Name(); {
		case marked(f.Desc, urdrv1.E_By):
			if q.by != nil {
				return fmt.Errorf("%s marks two fields %s: an index has one value", in.Desc.FullName(), markName(urdrv1.E_By))
			}
			if f.Desc.IsList() || f.Desc.IsMap() || f.Enum == nil && goKinds[f.Desc.Kind()] == "" {
				return fmt.Errorf("%s: rows are found by a string, a bool, an integer or an enum", f.Desc.FullName())
			}
			q.by = f
		case name == "page_size" && plain(f, protoreflect.Int32Kind):
			q.size = f
		case name == "page_token" && plain(f, protoreflect.StringKind):
			q.pageToken = f
		default:
			return fmt.Errorf("%s: the request for a page of a list has page_size (int32), page_token (string) and at most one field %s", f.Desc.FullName(), markName(urdrv1.E_By))
		}
	}
	for _, f := range out.Fields {
		switch {
		case marked(f.Desc, urdrv1.E_Rows):
			if q.rows != nil {
				return fmt.Errorf("%s marks two fields %s", out.Desc.FullName(), markName(urdrv1.E_Rows))
			}
			if !f.Desc.IsList() || f.Message == nil {
				return fmt.Errorf("%s: the rows of a list are a repeated message", f.Desc.FullName())
			}
			q.rows = f
		case f.Desc.Name() == "next_page_token" && plain(f, protoreflect.StringKind):
			q.nextPage = f
		default:
			return fmt.Errorf("%s: a page of a list has its rows and next_page_token (string)", f.Desc.FullName())
		}
	}
	if q.size == nil || q.pageToken == nil || q.nextPage == nil {
		return fmt.Errorf("a query with %s needs page_size and page_token in the request and next_page_token in the response", markName(urdrv1.E_Rows))
	}
	for _, f := range slices.Concat(in.Fields, out.Fields) {
		if proto.HasExtension(f.Desc.Options(), urdrv1.E_Stream) || slices.ContainsFunc(fieldMarks, func(mark *protoimpl.ExtensionInfo) bool {
			return mark != urdrv1.E_Rows && mark != urdrv1.E_By && marked(f.Desc, mark)
		}) {
			return fmt.Errorf("%s has a mark that a query with %s does not take", f.Desc.FullName(), markName(urdrv1.E_Rows))
		}
	}
	return nil
}

// goKinds are the Go types of the kinds of a urdr.ListValue but enums.
var goKinds = map[protoreflect.Kind]string{
	protoreflect.StringKind: "string", protoreflect.BoolKind: "bool",
	protoreflect.Int32Kind: "int32", protoreflect.Sint32Kind: "int32", protoreflect.Sfixed32Kind: "int32",
	protoreflect.Int64Kind: "int64", protoreflect.Sint64Kind: "int64", protoreflect.Sfixed64Kind: "int64",
	protoreflect.Uint32Kind: "uint32", protoreflect.Fixed32Kind: "uint32",
	protoreflect.Uint64Kind: "uint64", protoreflect.Fixed64Kind: "uint64",
}

func plain(f *protogen.Field, kind protoreflect.Kind) bool {
	return f.Desc.Kind() == kind && !f.Desc.IsList()
}

// tokenField returns the field for the token that a query waits for, or nil,
// and whether it needs the evidence that the events were applied.
func tokenField(msg *protogen.Message) (field *protogen.Field, applied bool, err error) {
	field, err = markedField(msg, urdrv1.E_Applied, protoreflect.StringKind)
	if err != nil {
		return nil, false, err
	}
	if field == nil {
		field, err = markedField(msg, urdrv1.E_After, protoreflect.StringKind)
		return field, false, err
	}
	if slices.ContainsFunc(msg.Fields, func(f *protogen.Field) bool { return marked(f.Desc, urdrv1.E_After) }) {
		return nil, false, fmt.Errorf("%s marks both %s and %s: a query waits for one of them", msg.Desc.FullName(), markName(urdrv1.E_After), markName(urdrv1.E_Applied))
	}
	return field, true, nil
}

func scalarField(msg *protogen.Message, name string, kind protoreflect.Kind) (*protogen.Field, error) {
	for _, f := range msg.Fields {
		if string(f.Desc.Name()) != name {
			continue
		}
		if f.Desc.Kind() != kind || f.Desc.IsList() || f.Desc.IsMap() {
			return nil, fmt.Errorf("%s.%s is not a %s", msg.Desc.FullName(), name, kind)
		}
		return f, nil
	}
	return nil, fmt.Errorf("%s has no field %q", msg.Desc.FullName(), name)
}

// fieldMarks are the field options that are plain marks.
var fieldMarks = []*protoimpl.ExtensionInfo{
	urdrv1.E_CommandId, urdrv1.E_ExpectedVersion, urdrv1.E_After, urdrv1.E_Applied, urdrv1.E_Version, urdrv1.E_Token,
	urdrv1.E_Rows, urdrv1.E_By,
}

// markName is a field option as a proto writes it, e.g. (urdr.v1.after).
func markName(mark *protoimpl.ExtensionInfo) string {
	return "(" + string(mark.TypeDescriptor().FullName()) + ")"
}

// marked is whether an RPC or a field has the mark, a bool option, set.
func marked(d protoreflect.Descriptor, mark *protoimpl.ExtensionInfo) bool {
	return proto.GetExtension(d.Options(), mark).(bool)
}

// markedField returns the message's field with the mark, or nil without one.
// A field named as the mark but without it is an error, as the message would
// silently lose what the field promises. One that marks a stream, or sets the
// mark to false, means something else.
func markedField(msg *protogen.Message, mark *protoimpl.ExtensionInfo, kind protoreflect.Kind) (*protogen.Field, error) {
	var found, forgotten *protogen.Field
	for _, f := range msg.Fields {
		stream := proto.HasExtension(f.Desc.Options(), urdrv1.E_Stream)
		switch {
		case !marked(f.Desc, mark):
			if f.Desc.Name() == mark.TypeDescriptor().Name() && !stream && !proto.HasExtension(f.Desc.Options(), mark) {
				forgotten = f
			}
		case found != nil:
			return nil, fmt.Errorf("%s marks two fields %s", msg.Desc.FullName(), markName(mark))
		case stream:
			return nil, fmt.Errorf("%s is marked both (urdr.v1.stream) and %s", f.Desc.FullName(), markName(mark))
		default:
			found = f
		}
	}
	if found != nil {
		return scalarField(msg, string(found.Desc.Name()), kind)
	}
	if forgotten != nil {
		return nil, fmt.Errorf("%s has no effect without %s = true; set it to false for a field of the application's own",
			forgotten.Desc.FullName(), markName(mark))
	}
	return nil, nil
}

// onlyFor refuses marks that have no effect in this message, being for what.
func onlyFor(msg *protogen.Message, what string, marks ...*protoimpl.ExtensionInfo) error {
	for _, f := range msg.Fields {
		for _, mark := range marks {
			if marked(f.Desc, mark) {
				return fmt.Errorf("%s: %s is for %s", f.Desc.FullName(), markName(mark), what)
			}
		}
	}
	return nil
}

// checkMarkedRPCs refuses an RPC that is neither a command nor a query but
// whose request or response marks a field: the marks would have no effect.
// A message that a command or a query of the service uses too may.
func checkMarkedRPCs(s *protogen.Service) error {
	bound := map[*protogen.Message]bool{}
	for _, m := range s.Methods {
		if marked(m.Desc, urdrv1.E_Command) || marked(m.Desc, urdrv1.E_Query) {
			bound[m.Input], bound[m.Output] = true, true
		}
	}
	for _, m := range s.Methods {
		for _, msg := range []*protogen.Message{m.Input, m.Output} {
			if bound[msg] {
				continue
			}
			if f := anyMarked(msg); f != nil {
				return fmt.Errorf("%s: %s is marked, and the RPC is marked neither (urdr.v1.command) nor (urdr.v1.query)", m.Desc.FullName(), f.Desc.FullName())
			}
		}
	}
	return nil
}

// anyMarked returns a field of the message with a mark, or nil.
func anyMarked(msg *protogen.Message) *protogen.Field {
	for _, f := range msg.Fields {
		if proto.HasExtension(f.Desc.Options(), urdrv1.E_Stream) || slices.ContainsFunc(fieldMarks, func(mark *protoimpl.ExtensionInfo) bool { return marked(f.Desc, mark) }) {
			return f
		}
	}
	return nil
}

// checkMarkedMessages refuses marks in the file's messages that are not the
// request or response of a command or a query of the package, where they
// would have no effect. A package that shows no service may hold the
// messages of one that was not given to this run, so its marks stay.
func checkMarkedMessages(gen *protogen.Plugin, file *protogen.File) error {
	bound, services := map[protoreflect.FullName]bool{}, false
	for _, f := range gen.Files {
		if f.Desc.Package() != file.Desc.Package() {
			continue
		}
		for _, s := range f.Services {
			services = true
			for _, m := range s.Methods {
				if marked(m.Desc, urdrv1.E_Command) || marked(m.Desc, urdrv1.E_Query) {
					bound[m.Input.Desc.FullName()], bound[m.Output.Desc.FullName()] = true, true
				}
			}
		}
	}
	if !services {
		return nil
	}
	var walk func([]*protogen.Message) error
	walk = func(msgs []*protogen.Message) error {
		for _, m := range msgs {
			if f := anyMarked(m); f != nil && !bound[m.Desc.FullName()] {
				return fmt.Errorf("%s is marked, and %s is not the request or response of a command or a query of its package", f.Desc.FullName(), m.Desc.FullName())
			}
			if err := walk(m.Messages); err != nil {
				return err
			}
		}
		return nil
	}
	return walk(file.Messages)
}

// checkHandlerNames checks the command and query bindings together.
func checkHandlerNames(s *protogen.Service, commands []command, queries []query) error {
	// <RPC>Handler names a field of the structs serving the
	// commands and queries, beside their methods.
	bound := make([]*protogen.Method, 0, len(commands)+len(queries))
	for _, c := range commands {
		bound = append(bound, c.method)
	}
	for _, q := range queries {
		bound = append(bound, q.method)
	}
	names := map[string]bool{}
	for _, m := range bound {
		names[m.GoName] = true
	}
	for _, m := range bound {
		if names[m.GoName+"Handler"] {
			return fmt.Errorf("%s: an RPC named %sHandler takes the name of the field serving %s; rename one of them",
				s.Desc.FullName(), m.GoName, m.GoName)
		}
	}
	return nil
}

func generate(gen *protogen.Plugin, file *protogen.File) error {
	type service struct {
		s        *protogen.Service
		commands []command
		queries  []query
	}
	var services []service
	resendable := map[*protogen.Service][]command{}
	for _, s := range file.Services {
		if err := checkMarkedRPCs(s); err != nil {
			return err
		}
		commands, err := commandsOf(s)
		if err != nil {
			return err
		}
		queries, err := queriesOf(s)
		if err != nil {
			return err
		}
		if len(commands) == 0 && len(queries) == 0 {
			continue
		}
		if err := checkHandlerNames(s, commands, queries); err != nil {
			return err
		}
		services = append(services, service{s, commands, queries})
		if bindable(commands) {
			resendable[s] = withID(commands)
		}
	}
	// urdr's own services are served by urdr (ServeEvents, AdminServer),
	// whose package the Connect package would import back.
	if len(file.Services) > 0 && file.Desc.Package() != "urdr.v1" {
		genServe(gen, file, resendable)
	}
	if err := checkMarkedMessages(gen, file); err != nil {
		return err
	}
	unions, err := unionsOf(file)
	if err != nil {
		return err
	}
	if len(services) == 0 && len(unions) == 0 {
		return nil
	}
	if file.APILevel == gofeaturespb.GoFeatures_API_OPEN {
		return fmt.Errorf("%s: protoc-gen-urdr writes code for the Opaque API (builders and setters); "+
			"pass it default_api_level=API_OPAQUE, as protoc-gen-go", file.Desc.Path())
	}
	g := gen.NewGeneratedFile(file.GeneratedFilenamePrefix+".urdr.go", file.GoImportPath)
	g.P("// Code generated by protoc-gen-urdr. DO NOT EDIT.")
	g.P("// source: ", file.Desc.Path())
	g.P()
	g.P("package ", file.GoPackageName)
	g.P()
	for _, sv := range services {
		if len(sv.commands) > 0 {
			for _, c := range sv.commands {
				genCommand(g, c)
			}
			genCommands(g, sv.s, sv.commands)
		}
		if len(sv.queries) > 0 {
			for _, q := range sv.queries {
				genQuery(g, q)
			}
			genQueries(g, sv.s, sv.queries)
		}
	}
	for _, u := range unions {
		genUnion(g, file, u)
		genStream(g, u)
	}
	return nil
}

// streamType returns the name of the stream type a union holds the events
// of (stream_type), or empty.
func streamType(u *protogen.Message) string {
	return proto.GetExtension(u.Desc.Options(), urdrv1.E_Events).(*urdrv1.EventsOptions).GetStreamType()
}

// streamName is the Go name of a union's stream type: the union's without
// its ending "Event", e.g. Cart for CartEvent.
func streamName(u *protogen.Message) string {
	if name := strings.TrimSuffix(u.GoIdent.GoName, "Event"); name != "" {
		return name
	}
	return u.GoIdent.GoName
}

// genStream writes, for a union with a stream type, the function registering
// it and the constants for its name and its events' names.
func genStream(g *protogen.GeneratedFile, u *protogen.Message) {
	typ := streamType(u)
	if typ == "" {
		return
	}
	name, union := streamName(u), g.QualifiedGoIdent(u.GoIdent)
	g.P("// ", name, "StreamType is the stream type of the events in ", union, ".")
	g.P("const ", name, "StreamType = ", strconv.Quote(typ))
	g.P()
	g.P("// The events of ", union, " by the names a subscriber asks for them with")
	g.P("// (subscriber.Events).")
	g.P("const (")
	for _, f := range u.Fields {
		g.P(f.GoIdent.GoName, "_name = ", strconv.Quote(typ+"."+string(f.Desc.Name())))
	}
	g.P(")")
	g.P()
	stream := g.QualifiedGoIdent(urdrPkg.Ident("Stream"))
	g.P("// New", name, "Stream registers the stream type ", strconv.Quote(typ), " with the state S (urdr.NewStream).")
	g.P("func New", name, "Stream[S ", urdrPkg.Ident("State"), "[S, *", union, "]](urdrApp *", urdrPkg.Ident("App"), ") *", stream, "[S, *", union, "] {")
	g.P("return ", urdrPkg.Ident("NewStream"), "[S, *", union, "](urdrApp, ", name, "StreamType)")
	g.P("}")
	g.P()
}

// unionsOf returns the file's messages marked (urdr.v1.events), checking
// that each is an event union: one oneof holding every field, each a
// message of its own type.
func unionsOf(file *protogen.File) ([]*protogen.Message, error) {
	var unions []*protogen.Message
	streams, types := map[string]*protogen.Message{}, map[string]*protogen.Message{}
	var walk func([]*protogen.Message) error
	walk = func(msgs []*protogen.Message) error {
		for _, m := range msgs {
			if err := walk(m.Messages); err != nil {
				return err
			}
			opts, ok := m.Desc.Options().(*descriptorpb.MessageOptions)
			if !ok || !proto.HasExtension(opts, urdrv1.E_Events) {
				continue
			}
			if len(m.Oneofs) != 1 || m.Oneofs[0].Desc.IsSynthetic() || len(m.Oneofs[0].Fields) != len(m.Fields) {
				return fmt.Errorf("%s: an event union holds its events in one oneof and nothing else", m.Desc.FullName())
			}
			seen := map[protoreflect.FullName]bool{}
			for _, f := range m.Fields {
				if f.Message == nil {
					return fmt.Errorf("%s.%s: an event is a message", m.Desc.FullName(), f.Desc.Name())
				}
				if f.Desc.Kind() == protoreflect.GroupKind {
					return fmt.Errorf("%s.%s: an event is a message without message_encoding = DELIMITED", m.Desc.FullName(), f.Desc.Name())
				}
				if seen[f.Message.Desc.FullName()] {
					return fmt.Errorf("%s: %s is more than one of its events", m.Desc.FullName(), f.Message.Desc.FullName())
				}
				seen[f.Message.Desc.FullName()] = true
				name := m.GoIdent.GoName
				if reserved[name] {
					return fmt.Errorf("%s: its Go name %s is a method of every message", m.Desc.FullName(), name)
				}
				if f.Message.GoIdent.GoImportPath == file.GoImportPath {
					if conflict := wrappingNameConflict(f.Message, name); conflict != "" {
						return fmt.Errorf("%s: wrapping method %s conflicts with %s", m.Desc.FullName(), name, conflict)
					}
				}
			}
			if typ := streamType(m); typ != "" {
				if !cellatomic.ValidName(typ) {
					return fmt.Errorf("%s: invalid stream_type %q", m.Desc.FullName(), typ)
				}
				if other := streams[streamName(m)]; other != nil {
					return fmt.Errorf("%s and %s: both stream types take the Go name %s", other.Desc.FullName(), m.Desc.FullName(), streamName(m))
				}
				streams[streamName(m)] = m
				if other := types[typ]; other != nil {
					return fmt.Errorf("%s and %s: both have the stream_type %q, which an App registers once", other.Desc.FullName(), m.Desc.FullName(), typ)
				}
				types[typ] = m
			}
			unions = append(unions, m)
		}
		return nil
	}
	return unions, walk(file.Messages)
}

// wrappingNameConflict describes the generated field or method that takes
// name, or returns an empty string when the wrapping method can use it.
func wrappingNameConflict(message *protogen.Message, name string) string {
	for _, field := range message.Fields {
		if field.BuilderFieldName() == name {
			return fmt.Sprintf("builder field %s for field %s", name, field.Desc.FullName())
		}
		methods := []string{"Get", "Set"}
		if field.Desc.HasPresence() {
			methods = append(methods, "Has", "Clear")
		}
		for _, method := range methods {
			primary, compat := field.MethodName(method)
			if name == primary || name == compat {
				return fmt.Sprintf("accessor %s for field %s", name, field.Desc.FullName())
			}
		}
	}
	for _, oneof := range message.Oneofs {
		if oneof.Desc.IsSynthetic() {
			continue
		}
		for _, method := range []string{"Has", "Clear", "Which"} {
			if name == oneof.MethodName(method) {
				return fmt.Sprintf("method %s for oneof %s", name, oneof.Desc.FullName())
			}
		}
	}
	return ""
}

// reserved are the methods every generated message, or its builder, has.
var reserved = map[string]bool{"Reset": true, "String": true, "ProtoMessage": true, "ProtoReflect": true, "Build": true}

// genUnion writes, for each event of the union generated in this Go
// package, the methods wrapping it in the union: on the event, and on its
// builder.
func genUnion(g *protogen.GeneratedFile, file *protogen.File, u *protogen.Message) {
	name := u.GoIdent.GoName
	for _, f := range u.Fields {
		e := f.Message
		if e.GoIdent.GoImportPath != file.GoImportPath {
			continue // another package's message takes no methods here
		}
		g.P("// ", name, " wraps the event in a ", name, ".")
		g.P("// It panics on a nil event, which would make a union with no event set.")
		g.P("func (x *", e.GoIdent, ") ", name, "() *", u.GoIdent, " {")
		g.P("if x == nil {")
		g.P(`panic("`, e.Desc.FullName(), ` is nil: no event to wrap in a `, u.Desc.FullName(), `")`)
		g.P("}")
		g.P("return ", u.GoIdent.GoName, "_builder{", f.BuilderFieldName(), ": x}.Build()")
		g.P("}")
		g.P()
		g.P("// ", name, " builds the event and wraps it in a ", name, ".")
		g.P("func (b ", e.GoIdent.GoName, "_builder) ", name, "() *", u.GoIdent, " {")
		g.P("return b.Build().", name, "()")
		g.P("}")
		g.P()
	}
}

// genServe writes Serve<Service> for each service, beside the service's
// Connect code (protoc-gen-connect-go's <package>connect package), whose
// Register function it calls. A service with resendable commands also gets
// Serve<Service>WithResend.
func genServe(gen *protogen.Plugin, file *protogen.File, resendable map[*protogen.Service][]command) {
	pkg := string(file.GoPackageName) + "connect"
	dir, base := path.Split(file.GeneratedFilenamePrefix)
	g := gen.NewGeneratedFile(path.Join(dir, pkg, base+".urdr.go"), protogen.GoImportPath(path.Join(string(file.GoImportPath), pkg)))
	g.P("// Code generated by protoc-gen-urdr. DO NOT EDIT.")
	g.P("// source: ", file.Desc.Path())
	g.P()
	g.P("package ", pkg)
	g.P()
	for _, s := range file.Services {
		handler := s.GoName + "Handler"
		g.P("// Serve", s.GoName, " serves ", s.GoName, " with the implementation, for urdr's")
		g.P("// App.Serve and App.Handler, or its admin server.")
		g.P("func Serve", s.GoName, "(svc ", handler, ") ", urdrPkg.Ident("HandlerOption"), " {")
		g.P("return ", urdrPkg.Ident("Service"), "(Register", handler, ", svc)")
		g.P("}")
		g.P()
		if commands := resendable[s]; len(commands) > 0 {
			genServeWithResend(g, s, commands)
		}
	}
}

// genServeWithResend writes Serve<Service>WithResend. It asks the
// implementation for its own methods, which may add to the embedded ones.
func genServeWithResend(g *protogen.GeneratedFile, s *protogen.Service, commands []command) {
	var types, methods []string
	for _, c := range commands {
		types = append(types, c.handlerType(g))
		methods = append(methods, "svc."+c.method.GoName)
	}
	rpcs := s.GoName + "CommandRPCs"
	g.P("// Serve", s.GoName, "WithResend is Serve", s.GoName, " that also lets the generated clients")
	g.P("// send a command again after they lost the response (urdr.ServeCommands). The")
	g.P("// implementation embeds ", s.GoName, "Commands from Bind", s.GoName, "Commands. Every command")
	g.P("// with a command id needs urdr.WithAuthorization, or this panics: requests")
	g.P("// arrive on the path of urdr's CommandService, so a check of the path in HTTP")
	g.P("// middleware does not protect them.")
	g.P("func Serve", s.GoName, "WithResend(svc interface {")
	g.P(s.GoName, "Handler")
	g.P(rpcs, "(", strings.Join(types, ", "), ") []", urdrPkg.Ident("CommandRPC"))
	g.P("}) ", urdrPkg.Ident("HandlerOption"), " {")
	g.P("return ", urdrPkg.Ident("Service"), "[", s.GoName, "Handler](Register", s.GoName, "Handler, svc, svc.", rpcs, "(", strings.Join(methods, ", "), ")...)")
	g.P("}")
	g.P()
}

// handlerType is the Go type that serves the command's RPC.
func (c command) handlerType(g *protogen.GeneratedFile) string {
	return g.QualifiedGoIdent(urdrPkg.Ident("Handler")) + "[*" + g.QualifiedGoIdent(c.method.Input.GoIdent) + ", *" + g.QualifiedGoIdent(c.method.Output.GoIdent) + "]"
}

// bindable is whether Bind<Service>Commands can serve all the commands, as
// each has a Respond<Service><RPC>.
func bindable(commands []command) bool {
	return !slices.ContainsFunc(commands, func(c command) bool { return c.version == nil || c.token == nil })
}

// withID returns the commands that a client can send again.
func withID(commands []command) []command {
	return slices.DeleteFunc(slices.Clone(commands), func(c command) bool { return c.commandID == nil })
}

func genCommand(g *protogen.GeneratedFile, c command) {
	req := g.QualifiedGoIdent(c.method.Input.GoIdent)
	option := g.QualifiedGoIdent(urdrPkg.Ident("CommandOption"))
	idOf := func(f *protogen.Field, rule *urdrv1.StreamOptions) string {
		if newID(rule) {
			return "its " + string(f.Desc.Name()) + " (a new one when it is empty)"
		}
		return "its " + string(f.Desc.Name())
	}
	parts := []string{idOf(c.streamID, c.rule)}
	if c.second != nil {
		parts[0] += ", the second's " + idOf(c.second, c.secondRule)
	}
	if c.commandID != nil {
		parts = append(parts, "its command id is its "+string(c.commandID.Desc.Name()))
	}
	if c.expected != nil {
		stream := "stream"
		if c.second != nil {
			stream = "first stream"
		}
		parts = append(parts, "the version it expects the "+stream+" at is its "+string(c.expected.Desc.Name()))
	}
	rules := []struct {
		*urdrv1.StreamOptions
		stream, option, newID string
	}{
		{c.rule, "the stream", "Stream", "WithNewID"},
		{c.secondRule, "the second stream", "SecondStream", "WithNewSecondID"},
	}
	for _, r := range rules {
		switch {
		case r.GetExisting():
			parts = append(parts, r.stream+" must exist")
		case r.GetNew():
			parts = append(parts, r.stream+" must not exist")
		}
	}
	idDoc := "// " + strings.Join(parts[:len(parts)-1], ", ")
	if len(parts) > 1 {
		idDoc += " and "
	}
	idDoc += parts[len(parts)-1]
	streamGetter, _ := c.streamID.MethodName("Get")
	var given []string
	if c.commandID != nil {
		commandGetter, _ := c.commandID.MethodName("Get")
		commandSetter, _ := c.commandID.MethodName("Set")
		given = append(given, g.QualifiedGoIdent(urdrPkg.Ident("WithCommandID"))+"((*"+req+")."+commandGetter+", (*"+req+")."+commandSetter+")",
			g.QualifiedGoIdent(urdrPkg.Ident("WithTargetRules"))+"[*"+req+"]("+strconv.Quote(targetRules(c))+")")
	}
	if c.expected != nil {
		expectedGetter, _ := c.expected.MethodName("Get")
		given = append(given, g.QualifiedGoIdent(urdrPkg.Ident("WithExpectedVersion"))+"((*"+req+")."+expectedGetter+")")
	}
	for _, r := range rules {
		if newID(r.StreamOptions) {
			given = append(given, g.QualifiedGoIdent(urdrPkg.Ident(r.newID))+"[*"+req+"]("+g.QualifiedGoIdent(urdrPkg.Ident("NewID"))+")")
		}
		switch {
		case r.GetExisting():
			given = append(given, g.QualifiedGoIdent(urdrPkg.Ident("WithExisting"+r.option))+"[*"+req+"]")
		case r.GetNew():
			given = append(given, g.QualifiedGoIdent(urdrPkg.Ident("WithNew"+r.option))+"[*"+req+"]")
		}
	}
	opts := "urdrOpts"
	if len(given) > 0 {
		opts = "append([]" + option + "[*" + req + "]{" + strings.Join(given, ", ") + "}, urdrOpts...)"
	}
	if c.second != nil {
		genCommand2(g, c, idDoc, streamGetter, opts)
	} else {
		genCommand1(g, c, idDoc, streamGetter, opts)
	}
	genRespond(g, c)
	genRemote(g, c)
}

// genCommand1 writes the constructors of a command on one stream.
func genCommand1(g *protogen.GeneratedFile, c command, idDoc, streamGetter, opts string) {
	m := c.method
	req := g.QualifiedGoIdent(m.Input.GoIdent)
	state := g.QualifiedGoIdent(urdrPkg.Ident("State"))
	msg := g.QualifiedGoIdent(protoPkg.Ident("Message"))
	option := g.QualifiedGoIdent(urdrPkg.Ident("CommandOption"))
	g.P("// New", c.service.GoName, m.GoName, "Command binds ", m.Input.GoIdent.GoName, " to the stream and the handler: the stream id is")
	g.P(idDoc, ". urdrOpts are the command's other options.")
	g.P("// The same binding works with urdr.New. Supply a stable stream ID for retries.")
	g.P("// Use ExecuteSpeculative only for pure decisions that can be discarded on replay.")
	g.P("func New", c.service.GoName, m.GoName, "Command[S ", state, "[S, E], E ", msg, "](urdrStream *", urdrPkg.Ident("Stream"), "[S, E], urdrDecide ",
		urdrPkg.Ident("Decide"), "[S, E, *", req, "], urdrOpts ...", option, "[*", req, "]) *", urdrPkg.Ident("Command"), "[S, *", req, "] {")
	g.P("return ", urdrPkg.Ident("NewCommand"), "(urdrStream, (*", req, ").", streamGetter, ", urdrDecide, ", opts, "...)")
	g.P("}")
	g.P()
	g.P("// New", c.service.GoName, m.GoName, "CommandWith is New", c.service.GoName, m.GoName, "Command for a handler with an input, which load loads")
	g.P("// before the command is decided (urdr.NewCommandWith).")
	g.P("func New", c.service.GoName, m.GoName, "CommandWith[S ", state, "[S, E], E ", msg, ", I any](urdrStream *", urdrPkg.Ident("Stream"), "[S, E], urdrLoad ",
		urdrPkg.Ident("Load"), "[*", req, ", I], urdrDecide ", urdrPkg.Ident("DecideWith"), "[S, E, *", req, ", I], urdrOpts ...", option, "[*", req, "]) *", urdrPkg.Ident("Command"), "[S, *", req, "] {")
	g.P("return ", urdrPkg.Ident("NewCommandWith"), "(urdrStream, (*", req, ").", streamGetter, ", urdrLoad, urdrDecide, ", opts, "...)")
	g.P("}")
	g.P()
}

// genCommand2 writes the constructors of a command on two streams.
func genCommand2(g *protogen.GeneratedFile, c command, idDoc, streamGetter, opts string) {
	m := c.method
	req := g.QualifiedGoIdent(m.Input.GoIdent)
	state := g.QualifiedGoIdent(urdrPkg.Ident("State"))
	msg := g.QualifiedGoIdent(protoPkg.Ident("Message"))
	option := g.QualifiedGoIdent(urdrPkg.Ident("CommandOption"))
	stream := g.QualifiedGoIdent(urdrPkg.Ident("Stream"))
	secondGetter, _ := c.second.MethodName("Get")
	types := "A " + state + "[A, EA], EA " + msg + ", B " + state + "[B, EB], EB " + msg
	streams := "urdrStreamA *" + stream + "[A, EA], urdrStreamB *" + stream + "[B, EB]"
	result := g.QualifiedGoIdent(urdrPkg.Ident("Command")) + "[" + g.QualifiedGoIdent(urdrPkg.Ident("Both")) + "[A, B], *" + req + "]"
	g.P("// New", c.service.GoName, m.GoName, "Command binds ", m.Input.GoIdent.GoName, " to two streams and the handler, deciding on")
	g.P("// both in one transaction (urdr.NewCommand2): the first stream's id is")
	g.P(idDoc, ". urdrOpts are the command's other options.")
	g.P("func New", c.service.GoName, m.GoName, "Command[", types, "](", streams, ", urdrDecide ",
		urdrPkg.Ident("Decide2"), "[A, EA, B, EB, *", req, "], urdrOpts ...", option, "[*", req, "]) *", result, " {")
	g.P("return ", urdrPkg.Ident("NewCommand2"), "(urdrStreamA, (*", req, ").", streamGetter, ", urdrStreamB, (*", req, ").", secondGetter,
		", urdrDecide, ", opts, "...)")
	g.P("}")
	g.P()
	g.P("// New", c.service.GoName, m.GoName, "CommandWith is New", c.service.GoName, m.GoName, "Command for a handler with an input, which load loads")
	g.P("// before the command is decided (urdr.NewCommand2With).")
	g.P("func New", c.service.GoName, m.GoName, "CommandWith[", types, ", I any](", streams, ", urdrLoad ",
		urdrPkg.Ident("Load"), "[*", req, ", I], urdrDecide ", urdrPkg.Ident("Decide2With"), "[A, EA, B, EB, *", req, ", I], urdrOpts ...", option, "[*", req, "]) *", result, " {")
	g.P("return ", urdrPkg.Ident("NewCommand2With"), "(urdrStreamA, (*", req, ").", streamGetter, ", urdrStreamB, (*", req, ").", secondGetter,
		", urdrLoad, urdrDecide, ", opts, "...)")
	g.P("}")
	g.P()
}

// genRespond writes Respond<Service><RPC>, when the response has fields for
// the stream's version and the command's position.
func genRespond(g *protogen.GeneratedFile, c command) {
	m := c.method
	req, resp := g.QualifiedGoIdent(m.Input.GoIdent), g.QualifiedGoIdent(m.Output.GoIdent)
	if c.version == nil || c.token == nil {
		return
	}
	stream := "stream's"
	if c.second != nil {
		stream = "first stream's"
	}
	g.P("// Respond", c.service.GoName, m.GoName, " makes the command the ", m.GoName, " RPC, answering with the ", stream, " version")
	switch {
	case c.id != nil && c.secondID != nil:
		g.P("// and id, the second stream's id, and the command token.")
	case c.id != nil:
		g.P("// and id, and the command token.")
	case c.secondID != nil:
		g.P("// and the second stream's id, and the command token.")
	default:
		g.P("// and the command token.")
	}
	types, state := "S any", "S"
	if c.second != nil {
		types, state = "A, B any", g.QualifiedGoIdent(urdrPkg.Ident("Both"))+"[A, B]"
	}
	g.P("func Respond", c.service.GoName, m.GoName, "[", types, "](urdrCommand *", urdrPkg.Ident("Command"), "[", state, ", *", req, "]) ", urdrPkg.Ident("Handler"), "[*", req, ", *", resp, "] {")
	g.P("return ", urdrPkg.Ident("Respond"), "(urdrCommand, func(urdrResult ", urdrPkg.Ident("Result"), "[", state, "]) *", resp, " {")
	g.P("urdrResponse := new(", resp, ")")
	if c.id != nil {
		idSetter, _ := c.id.MethodName("Set")
		g.P("urdrResponse.", idSetter, "(urdrResult.ID)")
	}
	if c.secondID != nil {
		secondSetter, _ := c.secondID.MethodName("Set")
		g.P("urdrResponse.", secondSetter, "(urdrResult.IDs[1])")
	}
	versionSetter, _ := c.version.MethodName("Set")
	g.P("urdrResponse.", versionSetter, "(urdrResult.Version)")
	tokenSetter, _ := c.token.MethodName("Set")
	g.P("urdrResponse.", tokenSetter, "(urdrResult.Token)")
	g.P("return urdrResponse")
	g.P("})")
	g.P("}")
	g.P()
}

func genCommands(g *protogen.GeneratedFile, s *protogen.Service, commands []command) {
	name := s.GoName + "Commands"
	g.P("// ", name, " serves the command RPCs of ", s.GoName, " with their handlers")
	g.P("// (from Respond<Service><RPC>, or urdr.Respond). Embed it in the service's")
	g.P("// implementation, which adds the queries.")
	g.P("type ", name, " struct {")
	for _, c := range commands {
		m := c.method
		g.P(m.GoName, "Handler ", c.handlerType(g))
	}
	resendable := withID(commands)
	resend := bindable(commands) && len(resendable) > 0
	var params, args []string
	for _, c := range resendable {
		param := lowerInitial(c.method.GoName) + "Handler"
		params = append(params, param+" "+c.handlerType(g))
		args = append(args, param)
	}
	rpcs := g.QualifiedGoIdent(urdrPkg.Ident("CommandRPC"))
	if resend {
		g.P()
		g.P("// commandRPCs is set by Bind", name, ".")
		g.P("commandRPCs func(", strings.Join(params, ", "), ") []", rpcs)
	}
	g.P("}")
	g.P()
	if bindable(commands) {
		genBind(g, s, commands, params)
	}
	if resend {
		g.P("// ", s.GoName, "CommandRPCs returns the RPCs for urdr.ServeCommands, served by the")
		g.P("// handlers. Serve", s.GoName, "WithResend calls it with the methods of the service's")
		g.P("// implementation. It panics without Bind", name, ".")
		g.P("func (c ", name, ") ", s.GoName, "CommandRPCs(", strings.Join(params, ", "), ") []", rpcs, " {")
		g.P("if c.commandRPCs == nil {")
		g.P(`panic("urdr: `, name, ` does not come from Bind`, name, `")`)
		g.P("}")
		g.P("return c.commandRPCs(", strings.Join(args, ", "), ")")
		g.P("}")
		g.P()
	}
	for _, c := range commands {
		m := c.method
		g.P("// ", m.GoName, " serves the ", m.GoName, " RPC.")
		g.P("func (c ", name, ") ", m.GoName, "(ctx ", contextPkg.Ident("Context"), ", req *", m.Input.GoIdent, ") (*", m.Output.GoIdent, ", error) {")
		g.P("return c.", m.GoName, "Handler(ctx, req)")
		g.P("}")
		g.P()
	}
}

// genBind writes Bind<Service>Commands, serving every command RPC with
// Respond<Service><RPC>. handlers are the parameters of commandRPCs, for the
// commands with an id.
func genBind(g *protogen.GeneratedFile, s *protogen.Service, commands []command, handlers []string) {
	name := s.GoName + "Commands"
	var types, params, fields []string
	for i, c := range commands {
		m := c.method
		// Lowercase type parameters, which no message's Go name can take.
		param := lowerInitial(m.GoName) + "Command"
		state := fmt.Sprintf("s%d", i+1)
		if c.second != nil {
			types = append(types, state+"a", state+"b")
			state = fmt.Sprintf("%s[%sa, %sb]", g.QualifiedGoIdent(urdrPkg.Ident("Both")), state, state)
		} else {
			types = append(types, state)
		}
		params = append(params, fmt.Sprintf("%s *%s[%s, *%s]", param, g.QualifiedGoIdent(urdrPkg.Ident("Command")), state, g.QualifiedGoIdent(m.Input.GoIdent)))
		fields = append(fields, fmt.Sprintf("%sHandler: Respond%s(%s),", m.GoName, s.GoName+m.GoName, param))
	}
	g.P("// Bind", name, " serves the command RPCs of ", s.GoName, " with the commands,")
	g.P("// each answering with Respond<Service><RPC>.")
	g.P("func Bind", name, "[", strings.Join(types, ", "), " any](", strings.Join(params, ", "), ") ", name, " {")
	g.P("return ", name, "{")
	for _, f := range fields {
		g.P(f)
	}
	if len(handlers) > 0 {
		rpcs := g.QualifiedGoIdent(urdrPkg.Ident("CommandRPC"))
		g.P("commandRPCs: func(", strings.Join(handlers, ", "), ") []", rpcs, " {")
		g.P("return []", rpcs, "{")
		for _, c := range withID(commands) {
			param := lowerInitial(c.method.GoName)
			g.P("Serve", s.GoName, c.method.GoName, "(", param, "Command, ", param, "Handler),")
		}
		g.P("}")
		g.P("},")
	}
	g.P("}")
	g.P("}")
	g.P()
}

// handler is the Go type that answers the query.
func (q query) handler(g *protogen.GeneratedFile) string {
	typ := "Handler"
	if q.applied {
		typ = "AppliedHandler"
	}
	return g.QualifiedGoIdent(urdrPkg.Ident(typ)) + "[*" + g.QualifiedGoIdent(q.method.Input.GoIdent) + ", *" + g.QualifiedGoIdent(q.method.Output.GoIdent) + "]"
}

func genQuery(g *protogen.GeneratedFile, q query) {
	m := q.method
	req, resp := g.QualifiedGoIdent(m.Input.GoIdent), g.QualifiedGoIdent(m.Output.GoIdent)
	handler := q.handler(g)
	name := "New" + q.service.GoName + m.GoName + "Query"
	if q.rows != nil {
		row := "*" + g.QualifiedGoIdent(q.rows.Message.GoIdent)
		list, value := g.QualifiedGoIdent(urdrPkg.Ident("List"))+"["+row+"]", ""
		if q.by == nil {
			g.P("// ", name, " answers ", m.GoName, " with a page of a list")
			g.P("// (urdr.List.Page).")
		} else {
			getter, _ := q.by.MethodName("Get")
			typ := goKinds[q.by.Desc.Kind()]
			if q.by.Enum != nil {
				typ = g.QualifiedGoIdent(q.by.Enum.GoIdent)
			}
			list = g.QualifiedGoIdent(urdrPkg.Ident("Index")) + "[" + row + ", " + typ + "]"
			value = "q." + getter + "(), "
			g.P("// ", name, " answers ", m.GoName, " with a page of the rows")
			g.P("// that have the request's ", q.by.Desc.Name(), " (urdr.Index.Page).")
		}
		token, _ := q.pageToken.MethodName("Get")
		size, _ := q.size.MethodName("Get")
		g.P("func ", name, "(urdrList *", list, ", urdrOptions ...", urdrPkg.Ident("PageOption"), ") ", handler, " {")
		g.P("return func(ctx ", contextPkg.Ident("Context"), ", q *", req, ") (*", resp, ", error) {")
		g.P("page, err := urdrList.Page(ctx, ", value, "q.", token, "(), q.", size, "(), urdrOptions...)")
		g.P("if err != nil {")
		g.P("return nil, err")
		g.P("}")
		rows, _ := q.rows.MethodName("Set")
		next, _ := q.nextPage.MethodName("Set")
		g.P("r := new(", resp, ")")
		g.P("r.", rows, "(page.Items)")
		g.P("r.", next, "(page.Next)")
		g.P("return r, nil")
		g.P("}")
		g.P("}")
		g.P()
		return
	}
	if q.applied {
		getter, _ := q.after.MethodName("Get")
		g.P("// ", name, " answers ", m.GoName, " from the public generation of a tracked")
		g.P("// View, once it has applied the command whose token is in its ", q.after.Desc.Name())
		g.P("// (urdr.AppliedQuery).")
		g.P("func ", name, "[Tx any](urdrView *", urdrPkg.Ident("TrackedView"), "[Tx], urdrRead func(ctx ", contextPkg.Ident("Context"),
			", tx Tx, q *", req, ") (*", resp, ", error), urdrOptions ...", urdrPkg.Ident("AppliedOption"), "[Tx, *", req, ", *", resp, "]) ", handler, " {")
		g.P("return ", urdrPkg.Ident("AppliedQuery"), "(urdrView, (*", req, ").", getter, ", urdrRead, urdrOptions...)")
		g.P("}")
		g.P()
		return
	}
	if q.after != nil {
		getter, _ := q.after.MethodName("Get")
		g.P("// ", name, " answers ", m.GoName, " after the View or Action")
		g.P("// has reached the command token in its ", q.after.Desc.Name(), " (urdr.AwaitQuery).")
		g.P("func ", name, "(urdrAwaiter ", urdrPkg.Ident("Awaiter"), ", urdrQuery ", handler, ") ", handler, " {")
		g.P("return ", urdrPkg.Ident("AwaitQuery"), "(urdrAwaiter, (*", req, ").", getter, ", urdrQuery)")
		g.P("}")
		g.P()
		return
	}
	getter, _ := q.streamID.MethodName("Get")
	opts := ""
	g.P("// ", name, " answers ", m.GoName, " from the state of the stream its ", q.streamID.Desc.Name(), " names, with")
	if q.version != nil {
		setter, _ := q.version.MethodName("Set")
		opts = ", " + g.QualifiedGoIdent(urdrPkg.Ident("WithResponseVersion")) + "((*" + resp + ")." + setter + ")"
		g.P("// read, and the stream's version in its ", q.version.Desc.Name(), " (urdr.StateQuery).")
	} else {
		g.P("// read (urdr.StateQuery).")
	}
	g.P("func ", name, "[S ", urdrPkg.Ident("State"), "[S, E], E ", protoPkg.Ident("Message"), "](urdrStream *", urdrPkg.Ident("Stream"), "[S, E], urdrRead ",
		urdrPkg.Ident("Read"), "[S, *", req, ", *", resp, "]) ", handler, " {")
	g.P("return ", urdrPkg.Ident("StateQuery"), "(urdrStream, (*", req, ").", getter, ", urdrRead", opts, ")")
	g.P("}")
	g.P()
}

func genQueries(g *protogen.GeneratedFile, s *protogen.Service, queries []query) {
	name := s.GoName + "Queries"
	g.P("// ", name, " serves the query RPCs of ", s.GoName, " marked (urdr.v1.query) with")
	g.P("// their handlers (from New<Service><RPC>Query). Embed it in the service's")
	g.P("// implementation, which adds the other RPCs.")
	g.P("type ", name, " struct {")
	for _, q := range queries {
		g.P(q.method.GoName, "Handler ", q.handler(g))
	}
	g.P("}")
	g.P()
	var params, fields []string
	for _, q := range queries {
		m := q.method
		param := lowerInitial(m.GoName) + "Query"
		params = append(params, param+" "+q.handler(g))
		fields = append(fields, fmt.Sprintf("%sHandler: %s,", m.GoName, param))
	}
	g.P("// Bind", name, " serves the query RPCs of ", s.GoName, " with the queries.")
	g.P("func Bind", name, "(", strings.Join(params, ", "), ") ", name, " {")
	g.P("return ", name, "{")
	for _, f := range fields {
		g.P(f)
	}
	g.P("}")
	g.P("}")
	g.P()
	for _, q := range queries {
		m := q.method
		g.P("// ", m.GoName, " serves the ", m.GoName, " RPC.")
		g.P("func (q ", name, ") ", m.GoName, "(ctx ", contextPkg.Ident("Context"), ", req *", m.Input.GoIdent, ") (*", m.Output.GoIdent, ", error) {")
		g.P("return q.", m.GoName, "Handler(ctx, req)")
		g.P("}")
		g.P()
	}
}

// lowerInitial lowercases a Go name's first word, an initialism whole:
// AddItem is addItem, HTTPAdd is httpAdd.
func lowerInitial(name string) string {
	n := 0
	for n < len(name) && 'A' <= name[n] && name[n] <= 'Z' {
		n++
	}
	if n > 1 && n < len(name) && 'a' <= name[n] && name[n] <= 'z' {
		n-- // the last capital starts the next word
	}
	if n == 0 {
		return name
	}
	return strings.ToLower(name[:n]) + name[n:]
}

// targetRules names the request's fields that hold the stream ids. A field
// keeps its number when it is renamed.
func targetRules(c command) string {
	rules := "field " + strconv.Itoa(int(c.streamID.Desc.Number()))
	if c.second != nil {
		rules += "," + strconv.Itoa(int(c.second.Desc.Number()))
	}
	return rules
}

// genRemote binds the clients of a command to the proto's declared command-id
// field.
func genRemote(g *protogen.GeneratedFile, c command) {
	if c.commandID == nil {
		return
	}
	m := c.method
	getter, _ := c.commandID.MethodName("Get")
	setter, _ := c.commandID.MethodName("Set")
	procedure := strconv.Quote(fmt.Sprintf("/%s/%s", c.service.Desc.FullName(), m.Desc.Name()))
	request, response := []any{"*", m.Input.GoIdent}, []any{"*", m.Output.GoIdent}
	types := slices.Concat([]any{"["}, request, []any{", "}, response, []any{"]"})
	line := func(parts ...any) {
		var out []any
		for _, p := range parts {
			if list, ok := p.([]any); ok {
				out = append(out, list...)
			} else {
				out = append(out, p)
			}
		}
		g.P(out...)
	}
	accessors := []any{"(*", m.Input.GoIdent, ").", getter, ", (*", m.Input.GoIdent, ").", setter}
	rpc := c.service.GoName + m.GoName
	name := "New" + rpc + "Client"
	g.P("// ", name, " returns the client of the RPC that can send a request")
	g.P("// again without running it twice. commands is the client of the server's")
	g.P("// CommandService, which has to serve this RPC (Serve", rpc, ").")
	line("func ", name, "(commands ", connectPkg.Ident("CommandServiceClient"), ") *", urdrPkg.Ident("CommandClient"), types, " {")
	line("return ", urdrPkg.Ident("NewCommandClient"), types, "(", procedure, ", commands, ", accessors, ")")
	g.P("}")
	g.P()
	name = "New" + rpc + "Remote"
	g.P("// ", name, " sends this command from the app's Actions with durable")
	g.P("// retries. Keep it while sends of an earlier release may be open, also if")
	g.P("// no handler uses it (urdr.NewRemoteCommand).")
	g.P("// commands is as for New", rpc, "Client.")
	line("func ", name, "(app *", urdrPkg.Ident("App"), ", commands ", connectPkg.Ident("CommandServiceClient"), ", opts ...", urdrPkg.Ident("RemoteOption"), ") *", urdrPkg.Ident("RemoteCommand"), types, " {")
	line("return ", urdrPkg.Ident("NewRemoteCommand"), types, "(app, ", strconv.Quote(string(m.Desc.FullName())), ", ", procedure, ", commands, ", accessors, ", opts...)")
	g.P("}")
	g.P()
	name = "Serve" + rpc
	g.P("// ", name, " lets the clients of the RPC send a request again. Pass it")
	g.P("// to urdr.ServeCommands. handler is what serves the RPC and has to run")
	g.P("// command, which needs urdr.WithAuthorization.")
	line("func ", name, "[S any](command *", urdrPkg.Ident("Command"), "[S, ", request, "], handler ", urdrPkg.Ident("Handler"), types, ") ", urdrPkg.Ident("CommandRPC"), " {")
	line("return ", urdrPkg.Ident("ServeCommand"), "(", procedure, ", command, handler)")
	g.P("}")
	g.P()
	name = "Forward" + rpc
	g.P("// ", name, " is Serve", rpc, " for a gateway. commands is the client of")
	g.P("// the CommandService of the server that has the command. authorize checks the")
	g.P("// callers of the gateway.")
	line("func ", name, "(commands ", connectPkg.Ident("CommandServiceClient"), ", authorize func(", contextPkg.Ident("Context"), ", ", request, ") *", errorPkg.Ident("Error"), ") ", urdrPkg.Ident("CommandRPC"), " {")
	line("return ", urdrPkg.Ident("ForwardCommand"), types, "(", procedure, ", commands, authorize)")
	g.P("}")
}
