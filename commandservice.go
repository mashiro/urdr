package urdr

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/decision"
)

// CommandRPC is one command RPC that a CommandService serves. The generated
// Serve<Service><RPC> and Forward<Service><RPC> make one.
type CommandRPC struct {
	spec  connect.Spec
	input protoreflect.MessageType
	// local tells that this process decides the command.
	local bool
	// The three calls authorize the caller first.
	prepare func(ctx context.Context, q *v.PrepareCommandRequest, request proto.Message) (*v.PrepareCommandResponse, error)
	lookup  func(ctx context.Context, q *v.LookupCommandRequest, request proto.Message) (*v.LookupCommandResponse, error)
	execute func(ctx context.Context, request proto.Message) (proto.Message, error)
}

// ServeCommand lets a CommandService prepare, look up and execute requests of
// the RPC at procedure, such as /cart.v1.CartService/AddItem. handle is what
// serves the RPC. It has to run command with the request it gets and to return
// the Decision, as Respond does. Prefer the generated Serve<Service><RPC>.
//
// The command needs WithAuthorization, because a question does not run handle
// and says whether a command was decided. ServeCommand panics without it, and
// when the RPC, the command and the handler do not belong together. Use
// WithoutAuthorization for a command that every caller of the server may run.
func ServeCommand[S any, C, R proto.Message](procedure string, command *Command[S, C], handle Handler[C, R]) CommandRPC {
	rpc := newCommandRPC[C, R](procedure)
	if command == nil || handle == nil {
		panic("urdr: ServeCommand needs a command and a handler for " + procedure)
	}
	if command.commandID == nil {
		panic(fmt.Sprintf("urdr: %s has no command id, so %s cannot be sent again (WithCommandID)", command.name, procedure))
	}
	if command.authorize == nil {
		panic(fmt.Sprintf("urdr: %s tells its callers whether %s was decided, so the command needs WithAuthorization", procedure, command.name))
	}
	rpc.local = true
	rpc.prepare = func(ctx context.Context, _ *v.PrepareCommandRequest, request proto.Message) (*v.PrepareCommandResponse, error) {
		contract, err := command.contractOf(ctx, request.(C))
		if err != nil {
			return nil, err
		}
		return v.PrepareCommandResponse_builder{Contract: contract}.Build(), nil
	}
	rpc.lookup = func(ctx context.Context, _ *v.LookupCommandRequest, request proto.Message) (*v.LookupCommandResponse, error) {
		d, err := command.Lookup(ctx, request.(C))
		if err != nil {
			return nil, err
		}
		if d != nil {
			return v.LookupCommandResponse_builder{Decision: d}.Build(), nil
		}
		return v.LookupCommandResponse_builder{Undecided: undecidedCommand(decision.Resend(request))}.Build(), nil
	}
	rpc.execute = func(ctx context.Context, request proto.Message) (proto.Message, error) {
		response, err := handle(executing(ctx, request), request.(C))
		if err != nil {
			return nil, err
		}
		return response, nil
	}
	return rpc
}

// ForwardCommand is ServeCommand for a gateway. The CommandService of the
// server behind to answers for the RPC. authorize checks the callers of the
// gateway before anything is forwarded, because the server behind it may only
// see the gateway's own credentials. Prefer the generated
// Forward<Service><RPC>.
func ForwardCommand[C, R proto.Message](procedure string, to urdrv1connect.CommandServiceClient, authorize func(context.Context, C) *connect.Error) CommandRPC {
	rpc := newCommandRPC[C, R](procedure)
	if to == nil || authorize == nil {
		panic("urdr: ForwardCommand needs a client and an authorization for " + procedure)
	}
	allowed := func(ctx context.Context, request proto.Message) error {
		if denied := authorize(ctx, request.(C)); denied != nil {
			return decision.Undecided(denied)
		}
		return nil
	}
	rpc.prepare = func(ctx context.Context, q *v.PrepareCommandRequest, request proto.Message) (*v.PrepareCommandResponse, error) {
		if err := allowed(ctx, request); err != nil {
			return nil, err
		}
		answer, err := to.PrepareCommand(ctx, q)
		return answer, decision.Undecided(localVerdict(err))
	}
	rpc.lookup = func(ctx context.Context, q *v.LookupCommandRequest, request proto.Message) (*v.LookupCommandResponse, error) {
		if err := allowed(ctx, request); err != nil {
			return nil, err
		}
		answer, err := to.LookupCommand(ctx, q)
		return answer, decision.Undecided(localVerdict(err))
	}
	send := Forward(func(ctx context.Context, request C) (R, error) {
		return executePrepared[C, R](ctx, to, procedure, request)
	})
	rpc.execute = func(ctx context.Context, request proto.Message) (proto.Message, error) {
		if err := allowed(ctx, request); err != nil {
			return nil, err
		}
		response, err := send(ctx, request.(C))
		if err != nil {
			return nil, err
		}
		return response, nil
	}
	return rpc
}

// WithoutAuthorization is WithAuthorization with a check that allows every
// caller. Pass it by name. Use it when everyone who reaches the server may run
// the command and learn what was decided.
func WithoutAuthorization[C proto.Message](o *CommandOptions[C]) {
	WithAuthorization(func(context.Context, C) *connect.Error { return nil })(o)
}

// newCommandRPC finds the RPC among the compiled protos.
func newCommandRPC[C, R proto.Message](procedure string) CommandRPC {
	var request C
	var response R
	in, out := request.ProtoReflect().Descriptor(), response.ProtoReflect().Descriptor()
	if !decision.HasResend(in) || !decision.HasDecision(out) {
		panic(fmt.Sprintf("urdr: %s needs a urdr.v1.Resend in %s and a urdr.v1.Decision in %s", procedure, in.FullName(), out.FullName()))
	}
	name := protoreflect.FullName(strings.ReplaceAll(strings.TrimPrefix(procedure, "/"), "/", "."))
	found, err := protoregistry.GlobalFiles.FindDescriptorByName(name)
	method, ok := found.(protoreflect.MethodDescriptor)
	if err != nil || !ok || method.IsStreamingClient() || method.IsStreamingServer() || method.Input() != in || method.Output() != out {
		panic(fmt.Sprintf("urdr: %s is no RPC from %s to %s", procedure, in.FullName(), out.FullName()))
	}
	return CommandRPC{spec: connect.Spec{StreamType: connect.StreamTypeUnary, Schema: method, Procedure: procedure}, input: request.ProtoReflect().Type()}
}

func undecidedCommand(r *v.Resend) *v.UndecidedCommand {
	return v.UndecidedCommand_builder{
		Source: r.GetSource(), Epoch: r.GetEpoch(), Operation: r.GetOperation(), CommandId: r.GetCommandId(),
	}.Build()
}

// CommandService serves the requests of a CommandClient and a RemoteCommand:
// it prepares them, looks up their decisions and executes them. It knows only
// the RPCs that it was made for.
//
// ServeCommands adds one to App.Handler and App.Serve. In the server's process,
// pass it to a generated client.
type CommandService struct{ rpcs map[string]CommandRPC }

var (
	_ urdrv1connect.CommandServiceClient  = (*CommandService)(nil)
	_ urdrv1connect.CommandServiceHandler = (*CommandService)(nil)
)

// NewCommandService returns the service for the RPCs. It panics when two are
// at the same procedure, such as one that is served here and one that is
// forwarded.
func NewCommandService(rpcs ...CommandRPC) *CommandService {
	s := &CommandService{map[string]CommandRPC{}}
	for _, rpc := range rpcs {
		if rpc.execute == nil {
			panic("urdr: a CommandRPC comes from ServeCommand or ForwardCommand")
		}
		if _, ok := s.rpcs[rpc.spec.Procedure]; ok {
			panic(fmt.Sprintf("urdr: the command service has %s twice", rpc.spec.Procedure))
		}
		s.rpcs[rpc.spec.Procedure] = rpc
	}
	return s
}

// ServeCommands serves urdr.v1.CommandService for the RPCs, so that a generated
// client can send their requests again. Nothing is served for a command that is
// not named here. It panics in App.Handler and App.Serve when the server does
// not serve one of the RPCs itself.
//
// Executing a prepared request passes every interceptor as a call of the
// command's own RPC, with its request and response. Preparing and looking up
// pass them as calls of the CommandService, never as the command (QuestionFrom).
// HTTP middleware sees the path of the CommandService for all three.
func ServeCommands(rpcs ...CommandRPC) HandlerOption {
	return func(c *serveConfig) { c.commands = append(c.commands, rpcs...) }
}

// enclosedRequest is a request of the CommandService.
type enclosedRequest interface {
	proto.Message
	GetProcedure() string
	GetOperation() string
	GetRequest() []byte
}

// open returns the RPC that an envelope names and the request in it.
func (s *CommandService) open(q enclosedRequest) (CommandRPC, proto.Message, error) {
	rpc, ok := s.rpcs[q.GetProcedure()]
	if !ok || string(rpc.input.Descriptor().FullName()) != q.GetOperation() {
		return rpc, nil, connect.Errorf(connect.CodeUnimplemented, "the command service of this server does not serve %q with %q", q.GetProcedure(), q.GetOperation())
	}
	request := rpc.input.New().Interface()
	if err := proto.Unmarshal(q.GetRequest(), request); err != nil {
		return rpc, nil, connect.Errorf(connect.CodeInvalidArgument, "the request is no %s", q.GetOperation())
	}
	return rpc, request, nil
}

// PrepareCommand returns what the Resend of a new request must hold.
func (s *CommandService) PrepareCommand(ctx context.Context, q *v.PrepareCommandRequest) (*v.PrepareCommandResponse, error) {
	rpc, request, err := s.open(q)
	if err != nil {
		return nil, err
	}
	return rpc.prepare(ctx, q, request)
}

// LookupCommand returns the recorded decision of a prepared request.
func (s *CommandService) LookupCommand(ctx context.Context, q *v.LookupCommandRequest) (*v.LookupCommandResponse, error) {
	rpc, request, err := s.open(q)
	if err != nil {
		return nil, err
	}
	return rpc.lookup(ctx, q, request)
}

// ExecuteCommand runs the command's RPC with a prepared request.
func (s *CommandService) ExecuteCommand(ctx context.Context, q *v.ExecuteCommandRequest) (*v.ExecuteCommandResponse, error) {
	rpc, request, err := s.open(q)
	if err != nil {
		return nil, err
	}
	response, err := rpc.run(ctx, request)
	if err != nil {
		return nil, err
	}
	return enclosed(response)
}

func enclosed(response proto.Message) (*v.ExecuteCommandResponse, error) {
	data, err := proto.Marshal(response)
	if err != nil {
		return nil, err
	}
	return v.ExecuteCommandResponse_builder{Response: data}.Build(), nil
}

// run executes a prepared request. A response without the decision of the
// request proves nothing, so it is no success.
func (rpc CommandRPC) run(ctx context.Context, request proto.Message) (proto.Message, error) {
	if fixed, err := isPrepared(request); err != nil {
		return nil, err
	} else if !fixed {
		return nil, connect.NewError(connect.CodeInvalidArgument, "only a prepared request can be executed by the command service")
	}
	response, err := rpc.execute(ctx, request)
	if err != nil {
		return nil, err
	}
	if !accepts(response, request) {
		return nil, unproven(string(rpc.input.Descriptor().FullName()))
	}
	return response, nil
}

func accepts(response, request proto.Message) bool {
	d := decision.In(response)
	return decision.Matches(d, decision.Resend(request)) && d.GetOutcome() == v.Decision_OUTCOME_ACCEPTED
}

func unproven(operation string) error {
	return connect.Errorf(connect.CodeUnknown, "the handler answered %s without its decision; the outcome is unknown", operation)
}

// executingKey is of the context in which a prepared request runs.
type executingKey struct{}

func executing(ctx context.Context, request proto.Message) context.Context {
	return context.WithValue(ctx, executingKey{}, decision.Resend(request))
}

// Question tells which command a call of the CommandService asks about.
type Question struct {
	// Procedure is the command's RPC, such as /cart.v1.CartService/AddItem.
	Procedure string
	// Operation is the full name of its request message.
	Operation string
}

type questionKey struct{}

// QuestionFrom returns what an interceptor's call prepares or looks up. ok is
// false for every other call, such as one that executes a command. An
// interceptor that guards commands by their procedure checks the question's
// too.
func QuestionFrom(ctx context.Context) (q Question, ok bool) {
	q, ok = ctx.Value(questionKey{}).(Question)
	return q, ok
}

// Interceptor has the other interceptors of a connect.Server see prepared
// requests as ServeCommands says. It also refuses a prepared request that
// arrives on another RPC. Only behind it can the handler of a command's RPC
// prepare the request that it got, and execute it. Put it first, and register
// the service with Register. App.Handler does both.
func (s *CommandService) Interceptor() connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) (err error) {
			defer func() { leave(ctx, err, strings.HasPrefix(spec.Procedure, "/"+urdrv1connect.CommandServiceName+"/")) }()
			switch spec.Procedure {
			case urdrv1connect.CommandServicePrepareCommandProcedure:
				return s.question(ctx, spec, stream, next, new(v.PrepareCommandRequest))
			case urdrv1connect.CommandServiceLookupCommandProcedure:
				return s.question(ctx, spec, stream, next, new(v.LookupCommandRequest))
			case urdrv1connect.CommandServiceExecuteCommandProcedure:
				return s.command(ctx, stream, next)
			default:
				return plainCall(ctx, spec, stream, next)
			}
		}
	}
}

// plainCalls guards a server without a CommandService.
func plainCalls(next connect.ServerFunc) connect.ServerFunc {
	return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
		err := plainCall(ctx, spec, stream, next)
		leave(ctx, err, false)
		return err
	}
}

// leave closes the connection after an answer that says that another release has to
// serve the command. A client that keeps its connection would come back to this
// server. service tells that the call is one of the CommandService. Any other RPC
// can be Unimplemented for a reason of its own.
func leave(ctx context.Context, err error, service bool) {
	if info, ok := connect.CallInfoForServerContext(ctx); ok && (isElsewhere(err) || service && isUnserved(err)) {
		info.ResponseHeader().Set("Connection", "close")
	}
}

type plainCallKey struct{}

// plainCall refuses a request that arrives on another RPC than ExecuteCommand
// with a Resend, before an interceptor or the handler sees it. What the handler
// prepares then is its own (Command.carried).
func plainCall(ctx context.Context, spec connect.Spec, stream connect.ServerStream, next connect.ServerFunc) error {
	if info, ok := connect.CallInfoForServerContext(ctx); ok {
		ctx = context.WithValue(ctx, plainCallKey{}, info)
	}
	return next(ctx, spec, plainStream{stream, spec.Procedure})
}

// guarded reports whether plainCall read the request of the call.
func guarded(ctx context.Context, call *connect.CallInfo) bool {
	of, _ := ctx.Value(plainCallKey{}).(*connect.CallInfo)
	return of == call
}

type plainStream struct {
	connect.ServerStream
	procedure string
}

func (s plainStream) Receive(into any) error {
	if err := s.ServerStream.Receive(into); err != nil {
		return err
	}
	if m, ok := into.(proto.Message); ok {
		return decision.PlainRequest(m, s.procedure)
	}
	return nil
}

func (s *CommandService) question(ctx context.Context, spec connect.Spec, stream connect.ServerStream, next connect.ServerFunc, q enclosedRequest) error {
	if err := stream.Receive(q); err != nil {
		return err
	}
	// An interceptor can rely on the question being about a served RPC.
	if _, _, err := s.open(q); err != nil {
		return err
	}
	ctx = context.WithValue(ctx, questionKey{}, Question{Procedure: q.GetProcedure(), Operation: q.GetOperation()})
	return next(ctx, spec, &readStream{ServerStream: stream, request: q})
}

// command passes an ExecuteCommand on as a call of the command's RPC.
func (s *CommandService) command(ctx context.Context, stream connect.ServerStream, next connect.ServerFunc) error {
	q := new(v.ExecuteCommandRequest)
	if err := stream.Receive(q); err != nil {
		return err
	}
	rpc, request, err := s.open(q)
	if err != nil {
		return err
	}
	run := &commandStream{readStream: readStream{ServerStream: stream, request: request}, rpc: rpc}
	if err := next(context.WithValue(ctx, commandStreamKey{}, run), rpc.spec, run); err != nil {
		return err
	}
	if run.response == nil {
		return unproven(q.GetOperation())
	}
	// An interceptor may have answered, or changed the answer.
	if !accepts(run.response, request) {
		return unproven(q.GetOperation())
	}
	out, err := enclosed(run.response)
	if err != nil {
		return err
	}
	return stream.Send(out)
}

// Register adds the service to a connect.Server, for use with Interceptor.
func (s *CommandService) Register(server *connect.Server) {
	register := func(name protoreflect.Name, procedure string, handle connect.ServerFunc) {
		schema := v.File_urdr_v1_command_proto.Services().ByName("CommandService").Methods().ByName(name)
		server.Register(connect.Method{Spec: connect.Spec{StreamType: connect.StreamTypeUnary, Schema: schema, Procedure: procedure}, Handler: handle})
	}
	register("PrepareCommand", urdrv1connect.CommandServicePrepareCommandProcedure, unary(s.PrepareCommand))
	register("LookupCommand", urdrv1connect.CommandServiceLookupCommandProcedure, unary(s.LookupCommand))
	direct := unary(s.ExecuteCommand)
	register("ExecuteCommand", urdrv1connect.CommandServiceExecuteCommandProcedure, func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
		run, ok := ctx.Value(commandStreamKey{}).(*commandStream)
		if !ok {
			return direct(ctx, spec, stream)
		}
		request := run.rpc.input.New().Interface()
		if err := stream.Receive(request); err != nil {
			return err
		}
		response, err := run.rpc.run(ctx, request)
		if err != nil {
			return err
		}
		return stream.Send(response)
	})
}

func unary[Q any, A any](handle func(context.Context, *Q) (*A, error)) connect.ServerFunc {
	return func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		q := new(Q)
		if err := stream.Receive(q); err != nil {
			return err
		}
		answer, err := handle(ctx, q)
		if err != nil {
			return err
		}
		return stream.Send(answer)
	}
}

// readStream gives the interceptors and the handler a request that was
// received already.
type readStream struct {
	connect.ServerStream
	request proto.Message
}

func (s *readStream) Receive(into any) error {
	m, ok := into.(proto.Message)
	if !ok || m.ProtoReflect().Descriptor() != s.request.ProtoReflect().Descriptor() {
		return connect.Errorf(connect.CodeInternal, "a request of the command service was read as %T; register the service with CommandService.Register", into)
	}
	proto.Reset(m)
	proto.Merge(m, s.request)
	return nil
}

type commandStreamKey struct{}

// commandStream is the call of a command's RPC inside an ExecuteCommand.
type commandStream struct {
	readStream
	rpc      CommandRPC
	response proto.Message
}

func (*commandStream) SendHeaders() error { return nil }

func (s *commandStream) Send(msg any) error {
	m, ok := msg.(proto.Message)
	if !ok || s.response != nil {
		return connect.Errorf(connect.CodeInternal, "the RPC of a command answered with %T", msg)
	}
	s.response = m
	return nil
}

// check panics when the server lacks one of the RPCs, because its plain
// clients would get another answer than those that prepare requests.
func (s *CommandService) check(server *connect.Server) {
	served := map[string]bool{}
	for spec := range server.Specs() {
		served[spec.Procedure] = true
	}
	for procedure := range s.rpcs {
		if !served[procedure] {
			panic(fmt.Sprintf("urdr: ServeCommands names %s, which the server does not serve", procedure))
		}
	}
}

// executePrepared sends a prepared request to the only RPC that decides it.
func executePrepared[C, R proto.Message](ctx context.Context, to urdrv1connect.CommandServiceClient, procedure string, request C) (R, error) {
	var none R
	data, err := proto.Marshal(request)
	if err != nil {
		return none, err
	}
	answer, err := to.ExecuteCommand(ctx, v.ExecuteCommandRequest_builder{
		Procedure: procedure, Operation: string(request.ProtoReflect().Descriptor().FullName()), Request: data,
	}.Build())
	if err != nil {
		return none, err
	}
	response := none.ProtoReflect().New().Interface().(R)
	if err := proto.Unmarshal(answer.GetResponse(), response); err != nil {
		return none, errors.Join(unproven(string(request.ProtoReflect().Descriptor().FullName())), err)
	}
	return response, nil
}
