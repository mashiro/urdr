package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	ucli "github.com/urfave/cli/v3"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
)

// eventText returns an event's union as the service wrote it in JSON, or
// its type and size when the service could not.
func eventText(e *urdrv1.AdminEvent) string {
	if e.GetJson() != "" {
		return compact([]byte(e.GetJson()))
	}
	a := e.GetEvent().GetEvent()
	return fmt.Sprintf("%s (%d bytes)", a.GetTypeUrl(), len(a.GetValue()))
}

// compact returns JSON without the spaces protojson adds at random.
func compact(b []byte) string {
	var out bytes.Buffer
	if err := json.Compact(&out, b); err != nil {
		return string(b)
	}
	return out.String()
}

// eventJSON returns an event as JSON: as AdminService returns it, with
// every field, and its union decoded in place of the Any (which only the
// application's types decode) when the service wrote it.
func eventJSON(e *urdrv1.AdminEvent) (map[string]any, error) {
	e = proto.CloneOf(e)
	a := e.GetEvent().GetEvent()
	if e.HasEvent() {
		e.GetEvent().ClearEvent()
	}
	b, err := protojson.MarshalOptions{EmitUnpopulated: true}.Marshal(e)
	if err != nil {
		return nil, err
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	var union any = map[string]any{"@type": a.GetTypeUrl()}
	if e.GetJson() != "" {
		union = json.RawMessage(e.GetJson())
	}
	if ev, ok := m["event"].(map[string]any); ok {
		ev["event"] = union
	}
	delete(m, "json")
	return m, nil
}

// printEvents prints the events as JSON under the key, one event alone
// when single is set.
func (c *cli) printEvents(key string, events []*urdrv1.AdminEvent, single bool) error {
	out := make([]any, len(events))
	for i, e := range events {
		m, err := eventJSON(e)
		if err != nil {
			return fmt.Errorf("printing the events as JSON: %w", err)
		}
		out[i] = m
	}
	var v any = out
	if single {
		v = out[0]
	}
	b, err := json.MarshalIndent(map[string]any{key: v}, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(c.stdout, "%s\n", b)
	return err
}

func (c *cli) watch(_ context.Context, cmd *ucli.Command) error {
	// Watching ends when interrupted, not at --timeout.
	ctx := c.ctx
	c.timeoutCtx = nil
	stream, err := c.admin().WatchEvents(ctx, urdrv1.WatchEventsRequest_builder{
		StreamTypes: cmd.StringArgs("stream-type"),
		Cursor:      cmd.String("cursor"),
		Latest:      cmd.Uint32("latest"),
	}.Build())
	if err != nil {
		return err
	}
	defer func() { _ = stream.Close() }()
	// Tab-separated, since a table is aligned only once all of it is known.
	line := func(cells ...any) error {
		out := make([]string, len(cells))
		for i, cell := range cells {
			out[i] = cmp.Or(strings.Join(strings.Fields(fmt.Sprint(cell)), " "), "-")
		}
		_, err := fmt.Fprintln(c.stdout, strings.Join(out, "\t"))
		return err
	}
	if !c.json {
		if err := line("EVENT_KEY", "STREAM", "VERSION", "RECORDED_AT", "ACTOR", "EVENT"); err != nil {
			return err
		}
	}
	for {
		res, err := stream.Receive()
		switch {
		case ctx.Err() != nil:
			return nil
		case errors.Is(err, io.EOF):
			return errors.New("the admin server ended the watch")
		case err != nil:
			return err
		}
		ae := res.GetEvent()
		if ae == nil {
			continue
		}
		if c.json {
			m, err := eventJSON(ae)
			if err != nil {
				return fmt.Errorf("printing the event as JSON: %w", err)
			}
			b, err := json.Marshal(m)
			if err != nil {
				return err
			}
			if _, err := fmt.Fprintf(c.stdout, "%s\n", b); err != nil {
				return err
			}
			continue
		}
		e := ae.GetEvent()
		if err := line(e.GetEventKey(), e.GetStreamType()+"-"+e.GetStreamId(), e.GetVersion(), e.GetRecordedAt().AsTime().Format(time.RFC3339Nano),
			e.GetMetadata().GetActor(), eventText(ae)); err != nil {
			return err
		}
	}
}

func (c *cli) state(ctx context.Context, cmd *ucli.Command) error {
	streamType, streamID := cmd.StringArg("stream-type"), cmd.StringArg("stream-id")
	res, err := c.admin().GetStreamState(ctx, urdrv1.GetStreamStateRequest_builder{
		StreamType: streamType, StreamId: streamID, Version: cmd.Uint64("version"),
	}.Build())
	if err != nil {
		return err
	}
	if c.json {
		out := map[string]any{"version": strconv.FormatUint(res.GetVersion(), 10), "state": json.RawMessage(res.GetJson())}
		if res.GetPreviousJson() != "" {
			out["previous"] = json.RawMessage(res.GetPreviousJson())
		}
		b, err := json.MarshalIndent(out, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(c.stdout, "%s\n", b)
		return err
	}
	var state bytes.Buffer
	if err := json.Indent(&state, []byte(res.GetJson()), "", "  "); err != nil {
		return err
	}
	_, err = fmt.Fprintf(c.stdout, "%s-%s at version %d:\n%s\n", streamType, streamID, res.GetVersion(), state.String())
	return err
}
