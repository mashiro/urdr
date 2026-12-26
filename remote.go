package urdr

import (
	"context"
	"fmt"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/internal/operator"
)

// RemoteCommand sends a typed command from an Action to another urdr
// application through a CommandClient. Generated constructors wire the command
// ID from the proto contract. Each send has a stable effect name, independent
// of handler call order.
type RemoteCommand[C, R proto.Message] struct {
	remoteAccess
	app    *App
	name   string
	client *CommandClient[C, R]
	remoteOptions
}

// RemoteOption configures remote execution.
type RemoteOption func(*remoteOptions)
type remoteOptions struct {
	contract *v.CommandContract
	timeout  time.Duration
	archive  func(context.Context, *v.Resend) (*v.Decision, error)
}

// WithDecisionArchive lets ops.ReconcileSend and ops.ConfirmWork consult a trusted
// archive of the destination's decisions after the live record expires.
// Return the original committed decision, or nil if it is missing. Never
// infer a rejection from the absence of a record. Authenticate the operator
// and identify them with WithActor before calling either operation.
func WithDecisionArchive(lookup func(context.Context, *v.Resend) (*v.Decision, error)) RemoteOption {
	if lookup == nil {
		panic("urdr: a decision archive needs a lookup")
	}
	return func(o *remoteOptions) { o.archive = lookup }
}

// WithRemoteTimeout bounds one delivery attempt (default 10 seconds). A timeout
// is an unknown outcome and is retried with the same idempotency key.
func WithRemoteTimeout(d time.Duration) RemoteOption {
	if d <= 0 {
		panic("urdr: remote timeout must be positive")
	}
	return func(o *remoteOptions) { o.timeout = d }
}

// WithRemoteContract prepares every request for this contract instead of asking
// the destination before each one (CommandClient.Contract). An ordinary send
// then takes one round trip.
//
// Keep the contract in the application's configuration, the same for all of
// its processes. A send that is repeated after its process stopped then has the
// contract of the first attempt, so a restore or a change of the target rules
// in between cannot run the command a second time. The destination refuses
// every send after such a change. Resolve the unfinished events first, and
// configure the new contract then.
func WithRemoteContract(contract *v.CommandContract) RemoteOption {
	if contract.GetSource() == "" || contract.GetEpoch() == "" || contract.GetTargetRules() == "" {
		panic("urdr: the remote contract is not complete")
	}
	contract = proto.CloneOf(contract)
	return func(o *remoteOptions) { o.contract = contract }
}

// NewRemoteCommand registers a destination that the App's Actions send to. name
// is a stable logical destination/operation name; changing endpoints must not
// change it. Prefer the generated New<Service><Method>Remote constructor.
//
// The App finishes the sends that an earlier release has begun, also if no
// handler sends to the destination now. So keep the constructor when the last
// Send goes, until ops.CheckRemotes passes for a release without it.
func NewRemoteCommand[C, R proto.Message](app *App, name, procedure string, commands urdrv1connect.CommandServiceClient, commandID func(C) string, setCommandID func(C, string), opts ...RemoteOption) *RemoteCommand[C, R] {
	if name == "" || utf8.RuneCountInString(name) > 200 {
		panic("urdr: remote command needs a name of at most 200 characters")
	}
	o := remoteOptions{timeout: 10 * time.Second}
	for _, opt := range opts {
		opt(&o)
	}
	client := NewCommandClient[C, R](procedure, commands, commandID, setCommandID)
	if o.contract != nil {
		fixed, err := client.WithContract(o.contract)
		if err != nil {
			panic(fmt.Sprintf("urdr: the contract of %s: %v", name, err))
		}
		client = fixed
	}
	c := &RemoteCommand[C, R]{app: app, name: name, client: client, remoteOptions: o}
	c.remoteAccess = func() operator.Remote { return remoteOperator[C, R]{c} }
	app.register("registering the remote command " + name)
	id := remoteID{name, procedure}
	if app.remotes[id] != nil {
		panic(fmt.Sprintf("urdr: remote command %q (%s) is already registered", name, procedure))
	}
	app.remotes[id] = c
	return c
}

// sends reports whether a prepared request is of the request.
func sends[C proto.Message](prepared, request C) bool {
	plain := proto.CloneOf(prepared)
	decision.ClearResend(plain)
	return proto.Equal(plain, request)
}

// over reports whether the destination refused the prepared request because its
// time has passed for every server. A request that prepare makes of the same
// event has the same time, so no destination decides it later either, whatever
// its epoch, target rules and retention are then. The clock here has to agree,
// because a destination can pass on such an error of another request.
//
// This does not say that no earlier attempt was decided.
func over(request proto.Message, err error) bool {
	before := decision.Resend(request).GetDecideBefore()
	return before != nil && cellatomic.HasReason(err, cellatomic.ResendExpiredReason) && !time.Now().Before(before.AsTime().Add(cellatomic.ClockSkew))
}
