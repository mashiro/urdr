// Private overlay for the isolated error-path harness.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

var testID = regexp.MustCompile("^(live-[0-9]{1,3}|race-[1-5]|stale|offline|late|lost)$")
var races, offline, late, lost atomic.Int32

type traceID struct{}

// markPrivate tags upstream failures so the HTTP control can detect leaks.
func markPrivate(ctx context.Context) {
	info, ok := connect.CallInfoForServerContext(ctx)
	if !ok {
		panic("missing probe call info")
	}
	info.ResponseHeader().Set("X-Probe-Private", "probe-private")
	info.ResponseTrailer().Set("X-Probe-Private", "probe-private")
}

func trace(key, step string, err error, token string) {
	key = strings.TrimPrefix(key, "app/")
	if !testID.MatchString(key) {
		return
	}
	verdict := "ok"
	if err != nil {
		verdict = connect.CodeOf(err).String()
		if errors.Is(err, context.DeadlineExceeded) {
			verdict = "deadline_exceeded"
		}
		if errors.Is(err, context.Canceled) {
			verdict = "canceled"
		}
	}
	fmt.Printf("probe %s %s %s %s\n", key, step, verdict, token)
}

func (s *service) LookupDecision(ctx context.Context, r *v.LookupDecisionRequest) (out *v.LookupDecisionResponse, err error) {
	key := r.GetCommandId()
	defer func() { trace(key, "lookup", err, out.GetOutcome().GetToken()) }()
	ctx = context.WithValue(ctx, traceID{}, key)
	if key == "app/offline" && offline.Add(1) <= 5 {
		markPrivate(ctx)
		return transact(ctx, s, func(func(int) (any, error)) (any, error) { return nil, fdb.Error{Code: 1031} },
			func(int) (*v.LookupDecisionResponse, error) { return nil, nil })
	}
	if key == "app/late" && late.Add(1) == 1 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
			return nil, connect.NewError(connect.CodeInternal, "control expired")
		}
	}
	return s.realLookup(ctx, r)
}

// Advance the same cart through the other App after the decision, before
// checking the expected version. No transaction is held while waiting.
func competingAdd(cart string, n int32) error {
	key := fmt.Sprintf("race-%d", n)
	body, _ := json.Marshal(map[string]any{"cartId": cart, "commandId": key, "sku": key, "quantity": 1})
	req, err := http.NewRequest("POST", "http://api1:8080/urdrtest.load.v1.LoadService/AddItem", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connect-Protocol-Version", "1")
	res, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	var reply struct{ Token string }
	if res.StatusCode != 200 || json.NewDecoder(res.Body).Decode(&reply) != nil || reply.Token == "" {
		return errors.New("control failed")
	}
	trace(key, "http200", nil, reply.Token)
	return nil
}

func (s *service) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (out *v.CommitDecisionResponse, err error) {
	key := r.GetCommandId()
	defer func() { trace(key, "commit", err, out.GetToken()) }()
	if key == "app/stale" {
		if n := races.Add(1); n <= 5 {
			markPrivate(ctx)
			if err := competingAdd(r.GetStreamId(), n); err != nil {
				return nil, err
			}
		}
	}
	out, err = s.realCommit(context.WithValue(ctx, traceID{}, key), r)
	if key == "app/lost" && err == nil && lost.Add(1) == 1 {
		trace(key, "stored", nil, out.GetToken())
		return nil, connect.NewError(connect.CodeInternal, "control")
	}
	return out, err
}
