package urdr

import (
	"fmt"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

// RemoteCommand sends a typed command from an Action to another urdr
// application through a CommandClient. Generated constructors wire the command
// ID from the proto contract. Each send has a stable effect name, independent
// of handler call order.
type RemoteCommand[C, R proto.Message] struct {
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
// Send goes, until no send to the destination is without a decision
// (ListPendingSends). An event with one waits for a release that has it.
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
	app.register("registering the remote command " + name)
	id := remoteID{name, procedure}
	if app.remotes[id] != nil {
		panic(fmt.Sprintf("urdr: remote command %q (%s) is already registered", name, procedure))
	}
	app.remotes[id] = c
	return c
}
