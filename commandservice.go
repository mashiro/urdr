package urdr

import (
	"context"
	"fmt"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/decision"
)

// CommandService answers a CommandClient or a RemoteCommand in the process of
// the App. It prepares requests and looks up decisions and never decides a
// command. App.Handler and App.Serve serve it for the commands of their
// services, behind the interceptors for those.
type CommandService struct{ app *App }

var (
	_ urdrv1connect.CommandServiceClient  = (*CommandService)(nil)
	_ urdrv1connect.CommandServiceHandler = (*CommandService)(nil)
)

// NewCommandService returns the service for the commands of app, to pass to a
// generated client together with the command's handler (Respond).
func NewCommandService(app *App) *CommandService { return &CommandService{app} }

// ForwardCommands lets a gateway answer for commands of its services that
// another server decides, such as with Forward. The server's answers come
// from client. The interceptors for the command's RPC run in the gateway too.
func ForwardCommands(client urdrv1connect.CommandServiceClient) HandlerOption {
	if client == nil {
		panic("urdr: ForwardCommands requires a client")
	}
	return func(c *serveConfig) { c.forwardCommands = client }
}

// askable answers questions about a command without deciding it.
type askable interface {
	askContract(ctx context.Context, request proto.Message) (*v.CommandContract, error)
	askDecision(ctx context.Context, request proto.Message) (*v.LookupCommandResponse, error)
}

func (c *Command[S, C]) askContract(ctx context.Context, request proto.Message) (*v.CommandContract, error) {
	return c.contractOf(ctx, request.(C))
}

func (c *Command[S, C]) askDecision(ctx context.Context, request proto.Message) (*v.LookupCommandResponse, error) {
	d, err := c.Lookup(ctx, request.(C))
	if err != nil {
		return nil, err
	}
	if d != nil {
		return v.LookupCommandResponse_builder{Decision: d}.Build(), nil
	}
	r := decision.Resend(request)
	return v.LookupCommandResponse_builder{Undecided: v.UndecidedCommand_builder{
		Source: r.GetSource(), Epoch: r.GetEpoch(), Operation: r.GetOperation(), CommandId: r.GetCommandId(),
	}.Build()}.Build(), nil
}

// question is a request of the CommandService.
type question interface {
	GetProcedure() string
	GetOperation() string
	GetRequest() []byte
}

func (s *CommandService) command(q question) (askable, proto.Message, error) {
	c, ok := s.app.commands[q.GetOperation()]
	if !ok {
		return nil, nil, unknownCommand(q)
	}
	request, err := decodeQuestion(c.msg, q)
	return c.command, request, err
}

func decodeQuestion(typ protoreflect.MessageType, q question) (proto.Message, error) {
	m := typ.New().Interface()
	if err := proto.Unmarshal(q.GetRequest(), m); err != nil {
		return nil, connect.Errorf(connect.CodeInvalidArgument, "the request is no %s", q.GetOperation())
	}
	return m, nil
}

func unknownCommand(q question) error {
	return connect.Errorf(connect.CodeUnimplemented, "this server has no command %s behind %q", q.GetOperation(), q.GetProcedure())
}

// PrepareCommand returns what the Resend of a new request must hold.
func (s *CommandService) PrepareCommand(ctx context.Context, q *v.PrepareCommandRequest) (*v.PrepareCommandResponse, error) {
	c, request, err := s.command(q)
	if err != nil {
		return nil, err
	}
	contract, err := c.askContract(ctx, request)
	if err != nil {
		return nil, err
	}
	return v.PrepareCommandResponse_builder{Contract: contract}.Build(), nil
}

// LookupCommand returns the recorded decision of a prepared request.
func (s *CommandService) LookupCommand(ctx context.Context, q *v.LookupCommandRequest) (*v.LookupCommandResponse, error) {
	c, request, err := s.command(q)
	if err != nil {
		return nil, err
	}
	return c.askDecision(ctx, request)
}

// commandServer serves the CommandService beside the RPCs of a connect.Server.
// A question passes the interceptors as the RPC of its command, so that what
// guards the command guards its decisions too, but it ends in the
// CommandService and not in the RPC's handler.
type commandServer struct {
	local   *CommandService
	forward urdrv1connect.CommandServiceClient
	// rpcs are the command RPCs of the server by their procedure.
	rpcs map[string]connect.Spec
}

type asked struct {
	request proto.Message
	answer  func(ctx context.Context, request proto.Message) error
	done    bool
}

type askedKey struct{}

// intercept hands a question on as the RPC that it is about.
func (s *commandServer) intercept(next connect.ServerFunc) connect.ServerFunc {
	return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
		if s.rpcs == nil {
			return next(ctx, spec, stream)
		}
		switch spec.Procedure {
		case urdrv1connect.CommandServicePrepareCommandProcedure:
			q := new(v.PrepareCommandRequest)
			return s.pass(ctx, stream, next, q, func(ctx context.Context, to urdrv1connect.CommandServiceClient, request []byte) (proto.Message, error) {
				q.SetRequest(request)
				return to.PrepareCommand(ctx, q)
			})
		case urdrv1connect.CommandServiceLookupCommandProcedure:
			q := new(v.LookupCommandRequest)
			return s.pass(ctx, stream, next, q, func(ctx context.Context, to urdrv1connect.CommandServiceClient, request []byte) (proto.Message, error) {
				q.SetRequest(request)
				return to.LookupCommand(ctx, q)
			})
		default:
			return next(ctx, spec, stream)
		}
	}
}

func (s *commandServer) pass(ctx context.Context, stream connect.ServerStream, next connect.ServerFunc, q interface {
	question
	proto.Message
}, send func(ctx context.Context, to urdrv1connect.CommandServiceClient, request []byte) (proto.Message, error)) error {
	if err := stream.Receive(q); err != nil {
		return err
	}
	rpc, ok := s.rpcs[q.GetProcedure()]
	if !ok || inputOf(rpc) == nil || string(inputOf(rpc).FullName()) != q.GetOperation() {
		return unknownCommand(q)
	}
	var to urdrv1connect.CommandServiceClient = s.local
	if _, ok := s.local.app.commands[q.GetOperation()]; !ok {
		if to = s.forward; to == nil {
			return unknownCommand(q)
		}
	}
	typ, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(q.GetOperation()))
	if err != nil {
		return unknownCommand(q)
	}
	request, err := decodeQuestion(typ, q)
	if err != nil {
		return err
	}
	var response proto.Message
	a := &asked{request: request, answer: func(ctx context.Context, request proto.Message) error {
		data, err := proto.Marshal(request)
		if err != nil {
			return err
		}
		if response, err = send(ctx, to, data); err != nil {
			return decision.Undecided(localVerdict(err))
		}
		return nil
	}}
	if err := next(context.WithValue(ctx, askedKey{}, a), rpc, &askedStream{a.request}); err != nil {
		return err
	}
	if !a.done {
		return connect.NewError(connect.CodeInternal, "an interceptor answered in place of the command service")
	}
	return stream.Send(response)
}

// handle ends every question.
func (s *commandServer) handle(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
	a, ok := ctx.Value(askedKey{}).(*asked)
	if !ok {
		return connect.NewError(connect.CodeUnimplemented, "the command service has no command to answer for")
	}
	request := a.request.ProtoReflect().New().Interface()
	if err := stream.Receive(request); err != nil {
		return err
	}
	if err := a.answer(ctx, request); err != nil {
		return err
	}
	a.done = true
	return nil
}

// askedStream gives the interceptors and handle the request in a question.
type askedStream struct{ request proto.Message }

func (s *askedStream) Receive(into any) error {
	m, ok := into.(proto.Message)
	if !ok || m.ProtoReflect().Descriptor() != s.request.ProtoReflect().Descriptor() {
		return connect.NewError(connect.CodeInternal, fmt.Sprintf("a question about %s was read as %T", s.request.ProtoReflect().Descriptor().FullName(), into))
	}
	proto.Reset(m)
	proto.Merge(m, s.request)
	return nil
}

func (*askedStream) SendHeaders() error { return nil }

func (*askedStream) Send(any) error {
	return connect.NewError(connect.CodeInternal, "an interceptor answered in place of the command service")
}

func inputOf(spec connect.Spec) protoreflect.MessageDescriptor {
	method, ok := spec.Schema.(protoreflect.MethodDescriptor)
	if !ok || method.IsStreamingClient() || method.IsStreamingServer() {
		return nil
	}
	return method.Input()
}

// serve registers the service when the server has an RPC whose request can be
// prepared and the application does not serve a CommandService of its own.
func (s *commandServer) serve(srv *connect.Server) {
	rpcs := map[string]connect.Spec{}
	for spec := range srv.Specs() {
		if spec.Procedure == urdrv1connect.CommandServicePrepareCommandProcedure {
			return
		}
		if in := inputOf(spec); in != nil && decision.HasResend(in) {
			rpcs[spec.Procedure] = spec
		}
	}
	if len(rpcs) == 0 {
		return
	}
	s.rpcs = rpcs
	methods := v.File_urdr_v1_command_proto.Services().ByName("CommandService").Methods()
	for name, procedure := range map[protoreflect.Name]string{
		"PrepareCommand": urdrv1connect.CommandServicePrepareCommandProcedure,
		"LookupCommand":  urdrv1connect.CommandServiceLookupCommandProcedure,
	} {
		srv.Register(connect.Method{
			Spec:    connect.Spec{StreamType: connect.StreamTypeUnary, Schema: methods.ByName(name), Procedure: procedure},
			Handler: s.handle,
		})
	}
}
