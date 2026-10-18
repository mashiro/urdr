// Command protoc-gen-urdr writes the line urdr asks for each command RPC,
// and the methods that serve them. Mark a command RPC with its stream id
// field (and its command id field, if any):
//
//	rpc AddItem(AddItemRequest) returns (AddItemResponse) {
//	  option (urdr.v1.command) = {stream_id: "cart_id", command_id: "command_id"};
//	}
//
// For each service with commands it writes, in the service's Go package,
// for each command:
//
//   - New<Service><RPC>Command, binding the request to a stream and a handler, with
//     the id fields the option names (and urdr.WithNewID when the option
//     says new_id), and New<Service><RPC>CommandWith for a handler with an input
//     (urdr.NewCommandWith); both take the command's other options;
//   - Respond<Service><RPC>, when the response has uint64 fields for the stream's
//     version and the command's position (named version and position, or
//     as the option's version and position say): the RPC, answering with
//     them, and with the stream's id when the response has a string field
//     named as the request's stream id field (or as the option's id says);
//
// and <Service>Commands, a struct of handlers whose methods serve the
// command RPCs, to embed in the service's implementation beside its
// queries, with Bind<Service>Commands filling it from the commands when
// each has a Respond<Service><RPC>. For a message marked (urdr.v1.events) = true, a
// stream type's event union, it writes on each event and its builder a
// method named after the union wrapping the event in it, e.g.
// ItemAdded_builder{...}.CartEvent(); an event whose message is in another
// Go package gets none, as Go adds methods only in a type's own package. It
// writes code for the Opaque API: pass it default_api_level=API_OPAQUE too. For every service, with commands or not, it writes
// Serve<Service>(implementation) in the service's Connect package
// (<package>connect, as protoc-gen-connect-go names it), for App.Serve.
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
	"strings"

	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/gofeaturespb"
	"google.golang.org/protobuf/types/pluginpb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
)

const (
	urdrPkg    = protogen.GoImportPath("github.com/mashiro/urdr")
	contextPkg = protogen.GoImportPath("context")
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
	service   *protogen.Service
	method    *protogen.Method
	streamID  *protogen.Field
	commandID *protogen.Field
	// version and position are the response's fields, if it has both.
	version, position *protogen.Field
	// id is the response's field for the stream id, if it has one.
	id *protogen.Field
	// newID is whether a request naming no stream id creates a stream.
	newID bool
}

func commandsOf(s *protogen.Service) ([]command, error) {
	var commands []command
	for _, m := range s.Methods {
		opts, ok := m.Desc.Options().(*descriptorpb.MethodOptions)
		if !ok || !proto.HasExtension(opts, urdrv1.E_Command) {
			continue
		}
		o := proto.GetExtension(opts, urdrv1.E_Command).(*urdrv1.CommandOptions)
		if m.Desc.IsStreamingClient() || m.Desc.IsStreamingServer() {
			return nil, fmt.Errorf("%s: a command is a unary RPC", m.Desc.FullName())
		}
		c := command{service: s, method: m, newID: o.GetNewId()}
		var err error
		if c.streamID, err = stringField(m.Input, o.GetStreamId()); err != nil {
			return nil, fmt.Errorf("%s: stream_id: %w", m.Desc.FullName(), err)
		}
		if o.GetCommandId() != "" {
			if c.commandID, err = stringField(m.Input, o.GetCommandId()); err != nil {
				return nil, fmt.Errorf("%s: command_id: %w", m.Desc.FullName(), err)
			}
		}
		if c.version, err = responseField(m.Output, o.GetVersion(), "version"); err != nil {
			return nil, fmt.Errorf("%s: version: %w", m.Desc.FullName(), err)
		}
		if c.position, err = responseField(m.Output, o.GetPosition(), "position"); err != nil {
			return nil, fmt.Errorf("%s: position: %w", m.Desc.FullName(), err)
		}
		if c.version != nil && c.position != nil && (c.version == c.position ||
			(c.version.Oneof != nil && c.version.Oneof == c.position.Oneof)) {
			return nil, fmt.Errorf("%s: version and position must be distinct fields outside the same oneof", m.Desc.FullName())
		}
		if c.id, err = responseIDField(m.Output, o.GetId(), string(c.streamID.Desc.Name())); err != nil {
			return nil, fmt.Errorf("%s: id: %w", m.Desc.FullName(), err)
		}
		commands = append(commands, c)
	}
	return commands, nil
}

func stringField(msg *protogen.Message, name string) (*protogen.Field, error) {
	for _, f := range msg.Fields {
		if string(f.Desc.Name()) == name {
			if f.Desc.Kind() != protoreflect.StringKind || f.Desc.IsList() || f.Desc.IsMap() {
				return nil, fmt.Errorf("%s.%s is not a string", msg.Desc.FullName(), name)
			}
			return f, nil
		}
	}
	return nil, fmt.Errorf("%s has no field %q", msg.Desc.FullName(), name)
}

// responseField is the response's uint64 field the option names, or the
// one named by default when the option names none (nil if there is none).
func responseField(msg *protogen.Message, named, byDefault string) (*protogen.Field, error) {
	name := named
	if name == "" {
		name = byDefault
	}
	for _, f := range msg.Fields {
		if string(f.Desc.Name()) != name {
			continue
		}
		if f.Desc.Kind() != protoreflect.Uint64Kind || f.Desc.IsList() {
			if named == "" {
				return nil, nil
			}
			return nil, fmt.Errorf("%s.%s is not a uint64", msg.Desc.FullName(), name)
		}
		return f, nil
	}
	if named == "" {
		return nil, nil
	}
	return nil, fmt.Errorf("%s has no field %q", msg.Desc.FullName(), name)
}

// responseIDField is the response's string field the option names for the
// stream id, or the one named as the request's stream id field when the
// option names none (nil if there is none).
func responseIDField(msg *protogen.Message, named, byDefault string) (*protogen.Field, error) {
	name := named
	if name == "" {
		name = byDefault
	}
	for _, f := range msg.Fields {
		if string(f.Desc.Name()) != name {
			continue
		}
		if f.Desc.Kind() != protoreflect.StringKind || f.Desc.IsList() || f.Desc.IsMap() {
			if named == "" {
				return nil, nil
			}
			return nil, fmt.Errorf("%s.%s is not a string", msg.Desc.FullName(), name)
		}
		return f, nil
	}
	if named == "" {
		return nil, nil
	}
	return nil, fmt.Errorf("%s has no field %q", msg.Desc.FullName(), name)
}

func generate(gen *protogen.Plugin, file *protogen.File) error {
	type service struct {
		s        *protogen.Service
		commands []command
	}
	// urdr's own services are served by urdr (ServeEvents, AdminServer),
	// whose package the Connect package would import back.
	if len(file.Services) > 0 && file.Desc.Package() != "urdr.v1" {
		genServe(gen, file)
	}
	var services []service
	for _, s := range file.Services {
		commands, err := commandsOf(s)
		if err != nil {
			return err
		}
		if len(commands) > 0 {
			services = append(services, service{s, commands})
		}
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
		for _, c := range sv.commands {
			genCommand(g, c)
		}
		genCommands(g, sv.s, sv.commands)
	}
	for _, u := range unions {
		genUnion(g, file, u)
	}
	return nil
}

// unionsOf returns the file's messages marked (urdr.v1.events), checking
// that each is an event union: one oneof holding every field, each a
// message of its own type.
func unionsOf(file *protogen.File) ([]*protogen.Message, error) {
	var unions []*protogen.Message
	var walk func([]*protogen.Message) error
	walk = func(msgs []*protogen.Message) error {
		for _, m := range msgs {
			if err := walk(m.Messages); err != nil {
				return err
			}
			opts, ok := m.Desc.Options().(*descriptorpb.MessageOptions)
			if !ok || !proto.GetExtension(opts, urdrv1.E_Events).(bool) {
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
// Register function it calls.
func genServe(gen *protogen.Plugin, file *protogen.File) {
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
	}
}

func genCommand(g *protogen.GeneratedFile, c command) {
	m := c.method
	req, resp := g.QualifiedGoIdent(m.Input.GoIdent), g.QualifiedGoIdent(m.Output.GoIdent)
	state := g.QualifiedGoIdent(urdrPkg.Ident("State"))
	msg := g.QualifiedGoIdent(protoPkg.Ident("Message"))
	option := g.QualifiedGoIdent(urdrPkg.Ident("CommandOption"))
	idDoc := "// its " + string(c.streamID.Desc.Name())
	if c.newID {
		idDoc += " (a new one when it is empty)"
	}
	if c.commandID != nil {
		idDoc += " and its command id is its " + string(c.commandID.Desc.Name())
	}
	streamGetter, _ := c.streamID.MethodName("Get")
	var given []string
	if c.commandID != nil {
		commandGetter, _ := c.commandID.MethodName("Get")
		given = append(given, g.QualifiedGoIdent(urdrPkg.Ident("WithCommandID"))+"((*"+req+")."+commandGetter+")")
	}
	if c.newID {
		given = append(given, g.QualifiedGoIdent(urdrPkg.Ident("WithNewID"))+"[*"+req+"]("+g.QualifiedGoIdent(urdrPkg.Ident("NewID"))+")")
	}
	opts := "opts"
	if len(given) > 0 {
		opts = "append([]" + option + "[*" + req + "]{" + strings.Join(given, ", ") + "}, opts...)"
	}
	g.P("// New", c.service.GoName, m.GoName, "Command binds ", m.Input.GoIdent.GoName, " to the stream and the handler: the stream id is")
	g.P(idDoc, ". opts are the command's other options.")
	g.P("func New", c.service.GoName, m.GoName, "Command[S ", state, "[S, E], E ", msg, "](stream *", urdrPkg.Ident("Stream"), "[S, E], decide ",
		urdrPkg.Ident("Decide"), "[S, E, *", req, "], opts ...", option, "[*", req, "]) *", urdrPkg.Ident("Command"), "[S, *", req, "] {")
	g.P("return ", urdrPkg.Ident("NewCommand"), "(stream, (*", req, ").", streamGetter, ", decide, ", opts, "...)")
	g.P("}")
	g.P()
	g.P("// New", c.service.GoName, m.GoName, "CommandWith is New", c.service.GoName, m.GoName, "Command for a handler with an input, which load loads")
	g.P("// once per run of the command (urdr.NewCommandWith).")
	g.P("func New", c.service.GoName, m.GoName, "CommandWith[S ", state, "[S, E], E ", msg, ", I any](stream *", urdrPkg.Ident("Stream"), "[S, E], load ",
		urdrPkg.Ident("Load"), "[*", req, ", I], decide ", urdrPkg.Ident("DecideWith"), "[S, E, *", req, ", I], opts ...", option, "[*", req, "]) *", urdrPkg.Ident("Command"), "[S, *", req, "] {")
	g.P("return ", urdrPkg.Ident("NewCommandWith"), "(stream, (*", req, ").", streamGetter, ", load, decide, ", opts, "...)")
	g.P("}")
	g.P()
	if c.version == nil || c.position == nil {
		return
	}
	g.P("// Respond", c.service.GoName, m.GoName, " makes the command the ", m.GoName, " RPC, answering with the stream's version")
	if c.id != nil {
		g.P("// and id, and the position of its last event.")
	} else {
		g.P("// and the position of its last event.")
	}
	g.P("func Respond", c.service.GoName, m.GoName, "[S any](c *", urdrPkg.Ident("Command"), "[S, *", req, "]) ", urdrPkg.Ident("Handler"), "[*", req, ", *", resp, "] {")
	g.P("return ", urdrPkg.Ident("Respond"), "(c, func(r ", urdrPkg.Ident("Result"), "[S]) *", resp, " {")
	g.P("res := new(", resp, ")")
	if c.id != nil {
		idSetter, _ := c.id.MethodName("Set")
		g.P("res.", idSetter, "(r.ID)")
	}
	versionSetter, _ := c.version.MethodName("Set")
	g.P("res.", versionSetter, "(r.Version)")
	positionSetter, _ := c.position.MethodName("Set")
	g.P("res.", positionSetter, "(r.Position)")
	g.P("return res")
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
		g.P(m.GoName, "Handler ", urdrPkg.Ident("Handler"), "[*", m.Input.GoIdent, ", *", m.Output.GoIdent, "]")
	}
	g.P("}")
	g.P()
	genBind(g, s, commands)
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
// Respond<Service><RPC>, when each has one.
func genBind(g *protogen.GeneratedFile, s *protogen.Service, commands []command) {
	for _, c := range commands {
		if c.version == nil || c.position == nil {
			return
		}
	}
	name := s.GoName + "Commands"
	var types, params, fields []string
	for i, c := range commands {
		m := c.method
		// Lowercase type parameters, which no message's Go name can take.
		param := lowerInitial(m.GoName) + "Command"
		types = append(types, fmt.Sprintf("s%d", i+1))
		params = append(params, fmt.Sprintf("%s *%s[s%d, *%s]", param, g.QualifiedGoIdent(urdrPkg.Ident("Command")), i+1, g.QualifiedGoIdent(m.Input.GoIdent)))
		fields = append(fields, fmt.Sprintf("%sHandler: Respond%s(%s),", m.GoName, s.GoName+m.GoName, param))
	}
	g.P("// Bind", name, " serves the command RPCs of ", s.GoName, " with the commands,")
	g.P("// each answering with Respond<Service><RPC>.")
	g.P("func Bind", name, "[", strings.Join(types, ", "), " any](", strings.Join(params, ", "), ") ", name, " {")
	g.P("return ", name, "{")
	for _, f := range fields {
		g.P(f)
	}
	g.P("}")
	g.P("}")
	g.P()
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
