package urdr

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/proto"
)

type remoteClient struct {
	urdrv1connect.ClusterServiceClient
	typ      string
	client   *http.Client
	endpoint string
}

// Connect attaches typed handlers to a single storage endpoint. Supply an
// HTTP client with the endpoint's TLS and authentication configuration.
func Connect(endpoint string, client *http.Client, opts ...Option) *App {
	if client == nil {
		client = http.DefaultClient
	}
	rpc := urdrv1connect.NewClusterServiceClient(connect.NewClient(connecthttp.NewTransport(client, endpoint)))
	return newApp(nil, nil, append(opts, func(a *App) {
		a.remote = &remoteClient{ClusterServiceClient: rpc, client: client, endpoint: strings.TrimRight(endpoint, "/")}
	})...)
}

func (s *Stream[S, E]) remoteFold(ctx context.Context, id string, through uint64) (state S, version uint64, err error) {
	for {
		page, err := s.app.remote.ReadHistory(ctx, v1.ReadHistoryRequest_builder{StreamId: id, AfterVersion: version, ThroughVersion: through}.Build())
		if err != nil {
			return state, version, err
		}
		through = page.GetThroughVersion()
		for _, record := range page.GetRecords() {
			if record.GetVersion() != version+1 {
				return state, version, connect.NewError(connect.CodeDataLoss, "history gap")
			}
			event, err := s.decode(store.Record{Stream: s.ref(id), Version: record.GetVersion(), Case: record.GetEvent().GetEventCase(), Data: record.GetEvent().GetData()})
			if err != nil {
				return state, version, err
			}
			state = state.Apply(event)
			version++
		}
		if version == through {
			return state, version, nil
		}
		if len(page.GetRecords()) == 0 {
			return state, version, connect.NewError(connect.CodeOutOfRange, "incomplete history")
		}
	}
}

func (c *Command[S, C]) executeRemote(ctx context.Context, cmd C, refs []store.StreamRef, key string, hash []byte, expected uint64) (Result[S], error) {
	var zero Result[S]
	if len(refs) != 1 {
		return zero, singleStoreError()
	}
	if key == "" {
		key = "generated/" + NewID()
	}
	var input any
	prepared := false
	var last error
	for attempt := 0; attempt < c.app.engine.MaxAttempts; attempt++ {
		if attempt > 0 && !remotePause(ctx) {
			return zero, ctx.Err()
		}
		if attempt > 0 || len(hash) > 0 {
			lookup, err := c.app.remote.LookupDecision(ctx, v1.LookupDecisionRequest_builder{StreamId: refs[0].ID, Command: c.name, CommandId: key, Payload: hash}.Build())
			if err != nil {
				last = err
				if connect.CodeOf(err) == connect.CodeUnavailable {
					continue
				}
				return zero, err
			}
			if lookup.HasOutcome() {
				var empty S
				return c.remoteResult(ctx, refs, lookup.GetOutcome(), empty)
			}
		}
		if !prepared && c.load != nil {
			var err error
			input, err = c.load(ctx, cmd)
			if err != nil {
				return zero, err
			}
			prepared = true
		}
		state, versions, _, err := c.fold(ctx, nil, refs, nil, true)
		if err != nil {
			last = err
			if connect.CodeOf(err) == connect.CodeUnavailable {
				continue
			}
			return zero, err
		}
		req := v1.CommitDecisionRequest_builder{StreamId: refs[0].ID, ExpectedVersion: versions[0], Command: c.name, CommandId: key, Payload: hash}.Build()
		var next S
		var events [][]store.NewEvent
		if expected != 0 && versions[0] != expected {
			return zero, connect.NewError(connect.CodeAborted, "unexpected stream version")
		} else {
			events, next, err = c.decide(ctx, state, cmd, input)
		}
		if err != nil {
			rej := engine.Rejection(err)
			if !engine.IsDecision(rej.Code()) {
				return zero, err
			}
			status := &statuspb.Status{Code: int32(rej.Code()), Message: rej.Message()}
			for _, d := range rej.Details() {
				status.Details = append(status.Details, connectproto.ErrorDetailToAny(d))
			}
			data, err := proto.Marshal(status)
			if err != nil {
				return zero, err
			}
			req.SetRejection(data)
		} else {
			var batch []*v1.DecidedEvent
			for _, e := range events[0] {
				batch = append(batch, v1.DecidedEvent_builder{EventCase: e.Case, Data: e.Data}.Build())
			}
			req.SetEvents(batch)
		}
		out, err := c.app.remote.CommitDecision(ctx, req)
		if err != nil {
			last = err
			if connect.CodeOf(err) == connect.CodeAborted || connect.CodeOf(err) == connect.CodeUnavailable {
				continue
			}
			return zero, err
		}
		return c.remoteResult(ctx, refs, out, next)
	}
	return zero, last
}

func (c *Command[S, C]) remoteResult(ctx context.Context, refs []store.StreamRef, out *v1.CommitDecisionResponse, next S) (Result[S], error) {
	var zero Result[S]
	var err error
	if len(out.GetRejection()) > 0 {
		st := new(statuspb.Status)
		if err := proto.Unmarshal(out.GetRejection(), st); err != nil {
			return zero, err
		}
		rejection := connect.NewError(connect.Code(st.GetCode()), st.GetMessage())
		for _, d := range st.GetDetails() {
			detail, err := connectproto.NewErrorDetail(d)
			if err != nil {
				return zero, err
			}
			rejection = rejection.WithDetail(detail)
		}
		return zero, rejection
	}
	if out.GetReplayed() {
		next, _, _, err = c.fold(ctx, nil, refs, []uint64{out.GetVersion()}, true)
		if err != nil {
			return zero, err
		}
	}
	return result(engine.Result[S]{Streams: refs, Versions: []uint64{out.GetVersion()}, Token: out.GetToken(), State: next}), nil
}

func remotePause(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(30 * time.Millisecond):
		return true
	}
}

func (c *remoteClient) await(ctx context.Context, name, token string) error {
	for {
		res, err := c.Passed(ctx, v1.PassedRequest_builder{Subscriber: name, Token: token}.Build())
		if err != nil && connect.CodeOf(err) != connect.CodeUnavailable {
			return err
		}
		if res.GetPassed() {
			return nil
		}
		if !remotePause(ctx) {
			return ctx.Err()
		}
	}
}

func (a *App) runRemote(ctx context.Context, c *runConfig) {
	var wg sync.WaitGroup
	for _, r := range a.reactors {
		if !c.runs(r) || len(r.handlers) == 0 {
			continue
		}
		wg.Go(func() {
			for ctx.Err() == nil {
				if err := r.pull(ctx); err != nil && !remotePause(ctx) {
					return
				}
			}
		})
	}
	<-ctx.Done()
	wg.Wait()
}

func (r *Reactor) pull(ctx context.Context) error {
	c := r.app.remote
	batch, err := c.Pull(ctx, v1.PullRequest_builder{Subscriber: r.name}.Build())
	if err != nil {
		return err
	}
	if batch.GetGrantId() == "" {
		remotePause(ctx)
		return nil
	}
	var records []store.Record
	for _, rec := range batch.GetRecords() {
		source, pos, err := store.PositionSource(rec.GetPosition())
		if err != nil {
			return err
		}
		key, err := store.ParseEventKey(pos)
		if err != nil {
			return err
		}
		records = append(records, store.Record{Source: source, Stream: store.StreamRef{ID: rec.GetStreamId(), Type: c.typ}, Shard: key.Shard, Seq: key.Seq, Version: rec.GetVersion(), RecordedAt: time.UnixMicro(rec.GetRecordedMicros()), Metadata: store.Metadata{Command: rec.GetCommand()}, Case: rec.GetEvent().GetEventCase(), Data: rec.GetEvent().GetData()})
	}
	if r.batch != nil {
		n, _, err := r.batch(ctx, nil, records, nil)
		if err != nil || n != len(records) {
			return err
		}
	} else {
		for _, rec := range records {
			for _, h := range r.handlers[c.typ] {
				if err := h(ctx, rec, &cause{eventRecord: rec}); err != nil {
					return err
				}
			}
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	_, err = c.Ack(ctx, v1.AckRequest_builder{Subscriber: r.name, GrantId: batch.GetGrantId()}.Build())
	return err
}

func (c *remoteClient) check(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.endpoint+"/readyz", nil)
	if err != nil {
		return err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return connect.NewError(connect.CodeUnavailable, "storage endpoint unavailable")
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return connect.NewError(connect.CodeUnavailable, "storage endpoint not ready")
	}
	return nil
}
