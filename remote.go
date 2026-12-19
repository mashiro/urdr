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

// Send sends the request under a command id of its event, reactor,
// destination and effect, and separates a destination business rejection
// from a retryable delivery failure. The request and the successful response
// are kept for the reaction, and recorded when the reaction fails or gives up
// on its event, so that its retries send the request it sent, and do not call
// the destination again once it answered. A reaction that finishes writes
// nothing for them, and one that runs again with nothing recorded (a process
// that stopped, a lease that changed hands) sends its request again under the
// same command id, which the destination answers from its record.
//
// A request that differs from the one recorded, or sent before with the
// effect in the reaction, is FailedPrecondition, before delivery. One that
// differs from what a reaction sent and did not record is not known here: an
// urdr destination holds a command id for the request it took, and answers
// another with an error Send returns as err, FailedPrecondition too, never as
// rejected; a destination of another kind must tell the two apart itself, or
// the reaction must make its request from its event alone.
//
// Return err from the reaction for urdr to retry; handle rejected with a
// business transition or compensating command. This is at-least-once
// delivery, not a distributed transaction. The caller's request is never
// mutated.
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
	changed := func() error {
		return connect.Errorf(connect.CodeFailedPrecondition, "remote effect %q on %q changed its request", effect, c.name)
	}
	// The destination answers a request sent again from its record, and
	// holds the command id for the request it took, so the request and the
	// response are late steps: written when the reaction does not finish.
	saved, err := stepResult(ctx, cause, step+"/request", true, func(context.Context) (C, error) { return request, nil })
	if err != nil {
		return result, nil, err
	}
	if !proto.Equal(saved, request) {
		return result, nil, changed()
	}
	reused := false
	result, err = stepResult(ctx, cause, step+"/response", true, func(ctx context.Context) (R, error) {
		attempt, cancel := context.WithTimeout(ctx, c.timeout)
		defer cancel()
		response, callErr := c.call(attempt, proto.Clone(saved).(C))
		var decision *connect.Error
		if reused = engine.IDReused(callErr); !reused && errors.As(callErr, &decision) && engine.IsDecision(decision.Code()) {
			rejected = decision
		}
		return response, callErr
	})
	if reused {
		// The destination took another request under the command id: the
		// one this reaction sent before it ran again with nothing recorded.
		// This one is not what the reaction sent, and is not recorded as it.
		rc.unlate(step + "/request")
		return result, nil, changed()
	}
	if rejected != nil {
		return result, rejected, nil
	}
	if err != nil {
		return result, nil, fmt.Errorf("remote %s effect %s: %w", c.name, effect, err)
	}
	return result, nil, nil
}

// SendDelivery sends the request to a remote service on behalf of an observer
// delivery (Observe, ObserveTo, or ObserveBatch) under a deterministic command
// ID derived from the event's durable position, observer reactor, destination
// name, and effect. It requires no local step table and works on FoundationDB
// cells and connected cluster Apps. Business rejections are returned as
// rejected; transport/storage failures and request-payload mismatches are
// returned as err. The caller's request is never mutated.
func (c *RemoteCommand[C, R]) SendDelivery(ctx context.Context, d EventDelivery, effect string, req C) (result R, rejected *connect.Error, err error) {
	if d == nil || effect == "" || utf8.RuneCountInString(effect) > 200 || !req.ProtoReflect().IsValid() {
		return result, nil, connect.NewError(connect.CodeInvalidArgument, "remote send needs a delivery, request, and effect name of 1-200 characters")
	}
	pos, reactor, stream, version, _ := d.deliveryMeta()
	if pos == "" {
		return result, nil, connect.NewError(connect.CodeFailedPrecondition, "remote send needs the triggering event's durable position")
	}
	eventKey := idempotency.Key(pos, reactor, stream.Type, version, effect)
	key := idempotency.Key(eventKey, reactor, c.name, 0, "remote")
	request := proto.Clone(req).(C)
	c.setID(request, key)
	attempt, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	response, callErr := c.call(attempt, request)
	if engine.IDReused(callErr) {
		return result, nil, connect.Errorf(connect.CodeFailedPrecondition, "remote effect %q on %q changed its request", effect, c.name).WithCause(callErr)
	}
	var decision *connect.Error
	if errors.As(callErr, &decision) && engine.IsDecision(decision.Code()) {
		return result, decision, nil
	}
	if callErr != nil {
		return result, nil, fmt.Errorf("remote %s effect %s: %w", c.name, effect, callErr)
	}
	return response, nil, nil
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
