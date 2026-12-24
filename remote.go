package urdr

import (
	"context"
	"fmt"
	"time"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/internal/idempotency"
)

// RemoteCommand sends a typed command from a reactor to another urdr
// application through a CommandClient. Generated constructors wire the command
// ID from the proto contract. Each send has a stable effect name, independent
// of handler call order.
type RemoteCommand[C, R proto.Message] struct {
	name   string
	client *CommandClient[C, R]
	remoteOptions
	unresolved unresolvedSends
}

// RemoteOption configures remote execution.
type RemoteOption func(*remoteOptions)
type remoteOptions struct {
	timeout   time.Duration
	retention time.Duration
}

// WithRemoteTimeout bounds one delivery attempt (default 10 seconds). A timeout
// is an unknown outcome and is retried with the same idempotency key.
func WithRemoteTimeout(d time.Duration) RemoteOption {
	if d <= 0 {
		panic("urdr: remote timeout must be positive")
	}
	return func(o *remoteOptions) { o.timeout = d }
}

// WithRemoteRetention allows a destination that forgets command IDs after a
// time, as long as it keeps them for at least least. Without this option such
// a destination is refused before the command is sent.
//
// A request is then decided only until least has passed since its event was
// recorded. This deadline is the same for every attempt, also after a restart
// or in another process, so that no attempt runs the command again after the
// destination forgot an earlier one. A send after it returns the outcome of an
// earlier attempt while the destination still has it, and otherwise the error
// ReasonResendExpired. An operator then has to find out whether the command
// ran. Choose a time that covers the longest outage that sends should survive,
// and do not raise it while events are waiting to be handled.
func WithRemoteRetention(least time.Duration) RemoteOption {
	if least <= 0 {
		panic("urdr: remote retention must be positive")
	}
	return func(o *remoteOptions) { o.retention = least }
}

// NewRemoteCommand wraps a typed RPC method and what else NewCommandClient
// takes. name is a stable logical destination/operation name; changing
// endpoints must not change it. Prefer the generated
// New<Service><Method>Remote constructor.
func NewRemoteCommand[C, R proto.Message](name, procedure string, call func(context.Context, C) (R, error), commands urdrv1connect.CommandServiceClient, commandID func(C) string, setCommandID func(C, string), opts ...RemoteOption) *RemoteCommand[C, R] {
	if name == "" || utf8.RuneCountInString(name) > 200 {
		panic("urdr: remote command needs a name of at most 200 characters")
	}
	o := remoteOptions{timeout: 10 * time.Second}
	for _, opt := range opts {
		opt(&o)
	}
	return &RemoteCommand[C, R]{name: name, client: NewCommandClient(procedure, call, commands, commandID, setCommandID), remoteOptions: o}
}

// prepare fixes what the destination must agree on before the first send, for
// an event that was recorded at the given time.
func (c *RemoteCommand[C, R]) prepare(ctx context.Context, request C, recorded time.Time) (C, error) {
	request, contract, err := c.client.prepare(ctx, request)
	if err != nil {
		return request, err
	}
	if kept := contract.GetOutcomeRetention(); kept != nil && (c.retention == 0 || kept.AsDuration() < c.retention) {
		return request, connect.Errorf(connect.CodeFailedPrecondition, "%s forgets command ids after %v, so a request sent again could run twice; allow it with WithRemoteRetention", c.name, kept.AsDuration())
	}
	if c.retention > 0 {
		// An earlier attempt may have been prepared when the destination
		// still forgot, so this holds for one that never does too.
		decision.Resend(request).SetDecideBefore(timestamppb.New(recorded.Add(c.retention)))
	}
	return request, nil
}

// sends reports whether a prepared request is of the request.
func sends[C proto.Message](prepared, request C) bool {
	plain := proto.CloneOf(prepared)
	decision.ClearResend(plain)
	return proto.Equal(plain, request)
}

// Send sends the request under a command id of its event, reactor,
// destination and effect, and separates a rejection that the destination
// recorded from every other error. The request and the successful response
// are kept for the reaction, and recorded when the reaction fails or gives up
// on its event, so that its retries send the request it sent, and do not call
// the destination again once it answered. A reaction that finishes writes
// nothing for them, and one that runs again with nothing recorded (a process
// that stopped, a lease that changed hands) sends its request again under the
// same command id, which the destination answers from its record.
//
// A request that differs from the one recorded, or sent before with the
// effect in the reaction, is FailedPrecondition, before delivery. One that
// differs from what a reaction sent and did not record is not known here: the
// destination holds a command id for the request it took, and answers
// another with an error Send returns as err, FailedPrecondition too, never as
// rejected.
//
// Return err from the reaction for urdr to retry; handle rejected with a
// business transition or compensating command. err also stands for a request
// that the destination cannot match any more, because it was restored or
// deployed with other target rules since the request was prepared (ReasonOf).
// Such a refusal does not prove that no earlier attempt was decided, so Send
// keeps the request as it is and an operator has to resolve it.
//
// A request that was sent and not recorded before its process stopped is
// prepared again, for the destination as it is then. If the destination was
// restored or changed its target rules in between, the command can run a
// second time. This is at-least-once delivery, not a distributed transaction.
// The caller's request is never mutated.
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
	request := proto.CloneOf(req)
	decision.ClearResend(request)
	c.client.setCommandID(request, key)
	// A length-delimited identity avoids collisions between destination and effect
	// names. The UUID also keeps step names within the storage contract's bound.
	step := "remote/" + key
	changed := func() error {
		return connect.Errorf(connect.CodeFailedPrecondition, "remote effect %q on %q changed its request", effect, c.name)
	}
	// The destination answers a request sent again from its record, and
	// holds the command id for the request it took, so the request and the
	// response are late steps: written when the reaction does not finish.
	saved, err := stepResult(ctx, cause, step+"/request", true, func(ctx context.Context) (C, error) {
		attempt, cancel := context.WithTimeout(ctx, c.timeout)
		defer cancel()
		return c.prepare(attempt, request, storedAt(rec))
	})
	if err != nil {
		return result, nil, fmt.Errorf("remote %s effect %s: %w", c.name, effect, err)
	}
	if !sends(saved, request) {
		return result, nil, changed()
	}
	reused := false
	result, err = stepResult(ctx, cause, step+"/response", true, func(ctx context.Context) (R, error) {
		attempt, cancel := context.WithTimeout(ctx, c.timeout)
		defer cancel()
		response, callErr := c.client.Execute(attempt, saved)
		reused = cellatomic.IDReused(callErr)
		_, rejected, _ = settled(response, callErr)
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
// name, and effect. It requires no local step table.
// Recorded rejections are returned as rejected and every other error as err,
// as Send does. The caller's request is never mutated.
//
// While the outcome is unknown, this process keeps the request and sends the
// same one again. It forgets it once the reactor is done with the event, here
// or in another process, or after a skip. It keeps at most a thousand such
// requests for a RemoteCommand. With that many, a send for another event is
// Unavailable and sends nothing, rather than losing track of a request that may
// have been decided. A process that takes the event over, or restarts, prepares
// the request for the destination as it is then, with the consequence that Send
// describes. Use a reaction and Send to have the request recorded when the
// reaction fails.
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
	request := proto.CloneOf(req)
	decision.ClearResend(request)
	c.client.setCommandID(request, key)
	attempt, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	failed := func(err error) error { return fmt.Errorf("remote %s effect %s: %w", c.name, effect, err) }
	c.unresolved.expire(attempt)
	saved, err := c.unresolved.keep(key, d, func() (proto.Message, error) { return c.prepare(attempt, request, d.recorded()) })
	if err != nil {
		return result, nil, failed(err)
	}
	if !sends(saved.(C), request) {
		return result, nil, connect.Errorf(connect.CodeFailedPrecondition, "remote effect %q on %q changed its request", effect, c.name)
	}
	response, callErr := c.client.Execute(attempt, saved.(C))
	if callErr == nil || decision.Final(callErr) || cellatomic.IDReused(callErr) {
		c.unresolved.drop(key)
	}
	if cellatomic.IDReused(callErr) {
		return result, nil, connect.Errorf(connect.CodeFailedPrecondition, "remote effect %q on %q changed its request", effect, c.name).WithCause(callErr)
	}
	response, rejected, callErr = settled(response, callErr)
	if callErr != nil {
		return result, nil, failed(callErr)
	}
	return response, rejected, nil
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
