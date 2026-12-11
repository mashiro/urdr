package urdr

import (
	"context"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/idempotency"
)

// RemoteCommand sends a typed command from a reactor to another application.
// The destination must persist command outcomes using the configured command-id
// field. Generated constructors wire that field from the proto contract.
// Each send has a stable effect name, independent of handler call order.
type RemoteCommand[C, R proto.Message] struct {
	name    string
	call    func(context.Context, C) (R, error)
	setID   func(C, string)
	timeout time.Duration
}

// RemoteOption configures remote execution.
type RemoteOption func(*remoteOptions)
type remoteOptions struct{ timeout time.Duration }

// WithRemoteTimeout bounds one delivery attempt (default 10 seconds). A timeout
// is an unknown outcome and is retried with the same idempotency key.
func WithRemoteTimeout(d time.Duration) RemoteOption {
	if d <= 0 {
		panic("urdr: remote timeout must be positive")
	}
	return func(o *remoteOptions) { o.timeout = d }
}

// NewRemoteCommand wraps a typed RPC method and its command-id setter. name is a
// stable logical destination/operation name; changing endpoints must not change
// it. Do not expire destination command outcomes within the supported replay
// window. Prefer the generated New<Service><Method>Remote constructor.
func NewRemoteCommand[C, R proto.Message](name string, call func(context.Context, C) (R, error), setID func(C, string), opts ...RemoteOption) *RemoteCommand[C, R] {
	if name == "" || utf8.RuneCountInString(name) > 200 || call == nil || setID == nil {
		panic("urdr: remote command needs a name of at most 200 characters, a method, and a command-id setter")
	}
	o := remoteOptions{timeout: 10 * time.Second}
	for _, opt := range opts {
		opt(&o)
	}
	return &RemoteCommand[C, R]{name: name, call: call, setID: setID, timeout: o.timeout}
}

// Send persists the request before delivery, and separates a destination
// business rejection from a retryable delivery failure. The successful
// response is kept for the reaction, and recorded when the reaction fails or
// gives up on its event, so that its retries do not call the destination
// again. A reaction that finishes writes nothing for the response: it forgets
// its steps with its progress, and one that runs again before that (a process
// that stopped, a lease that changed hands) sends the recorded request again
// under the same command id, which the destination answers from its record. Return err from the reaction for urdr to retry; handle rejected with
// a business transition or compensating command. This is at-least-once delivery,
// not a distributed transaction. The caller's request is never mutated.
func (c *RemoteCommand[C, R]) Send(ctx context.Context, cause Cause, effect string, req C) (result R, rejected *connect.Error, err error) {
	rc := reactionOf(cause)
	if err := outsideSteps(ctx, "RemoteCommand.Send"); err != nil {
		return result, nil, err
	}
	if effect == "" || utf8.RuneCountInString(effect) > 200 || !req.ProtoReflect().IsValid() {
		return result, nil, connect.NewError(connect.CodeInvalidArgument, "remote send needs a request and an effect name of at most 200 characters")
	}
	rec := rc.eventRecord
	if rec.Metadata.RunID == "" || rec.Stream.ID == "" || rec.Version == 0 {
		return result, nil, connect.NewError(connect.CodeFailedPrecondition, "remote send needs the triggering event's durable identity")
	}
	eventKey := idempotency.Key(rec.Metadata.RunID, rec.Stream.Type, rec.Stream.ID, rec.Version, effect)
	key := idempotency.Key(eventKey, rc.reactor, c.name, 0, "remote")
	request := proto.Clone(req).(C)
	c.setID(request, key)
	// A length-delimited identity avoids collisions between destination and effect
	// names. The UUID also keeps step names within the storage contract's bound.
	step := "remote/" + key
	saved, err := StepResult(ctx, cause, step+"/request", func(context.Context) (C, error) { return request, nil })
	if err != nil {
		return result, nil, err
	}
	if !proto.Equal(saved, request) {
		return result, nil, connect.Errorf(connect.CodeFailedPrecondition, "remote effect %q on %q changed its request", effect, c.name)
	}
	// The destination answers a request sent again from its record, so the
	// response is a late step: written when the reaction does not finish.
	result, err = stepResult(ctx, cause, step+"/response", true, func(ctx context.Context) (R, error) {
		attempt, cancel := context.WithTimeout(ctx, c.timeout)
		defer cancel()
		response, callErr := c.call(attempt, proto.Clone(saved).(C))
		var decision *connect.Error
		if errors.As(callErr, &decision) && engine.IsDecision(decision.Code()) {
			rejected = decision
		}
		return response, callErr
	})
	if rejected != nil {
		return result, rejected, nil
	}
	if err != nil {
		return result, nil, fmt.Errorf("remote %s effect %s: %w", c.name, effect, err)
	}
	return result, nil, nil
}

// SendAccepted is Send for a reaction that expects the destination to accept
// the request and needs no response. The destination records a rejection
// under the request's command id, so sending again gets it again:
// SendAccepted returns it as a Skip
// error, which still carries the *connect.Error, and the reactor gives up on
// the event. Use Send to act on a rejection or to read the response.
func (c *RemoteCommand[C, R]) SendAccepted(ctx context.Context, cause Cause, effect string, req C) error {
	_, rejected, err := c.Send(ctx, cause, effect, req)
	return accepted(c.name+" effect "+effect, rejected, err)
}
