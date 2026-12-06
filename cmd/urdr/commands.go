package main

import (
	"cmp"
	"context"
	"fmt"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	ucli "github.com/urfave/cli/v3"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
)

func (c *cli) status(ctx context.Context, _ *ucli.Command) error {
	res, err := c.admin().GetStatus(ctx, &urdrv1.GetStatusRequest{})
	if err != nil {
		return err
	}
	if c.json {
		return c.printJSON(res, protojson.MarshalOptions{})
	}
	w := c.table("KIND", "NAME", "POSITION", "BEHIND", "LAG", "SKIPPED", "STATE", "FAILING", "ERROR")
	for _, kind := range []struct {
		name string
		ps   []*urdrv1.Progress
	}{{"projection", res.GetProjections()}, {"reactor", res.GetReactors()}} {
		for _, p := range kind.ps {
			state := "-"
			switch {
			case p.GetStopped():
				state = "stopped"
			case p.GetPaused():
				state = "paused"
			case p.GetError() != "":
				state = "retrying"
			}
			failing := ""
			if p.GetFailing() != 0 {
				failing = strconv.FormatUint(p.GetFailing(), 10)
			}
			row(w, kind.name, p.GetName(), p.GetPosition(), p.GetBehind(),
				p.GetLag().AsDuration().Round(time.Millisecond), p.GetSkipped(), state, failing, p.GetError())
		}
	}
	if err := w.Flush(); err != nil {
		return err
	}
	_, err = fmt.Fprintf(c.stdout, "\nscheduled commands overdue: %d\n", res.GetOverdue())
	return err
}

func (c *cli) rebuild(ctx context.Context, cmd *ucli.Command) error {
	res, err := c.admin().RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: cmd.StringArg("projection")}.Build())
	if err != nil {
		return err
	}
	return c.await(ctx, cmd, res.GetRequestId())
}

func (c *cli) pause(ctx context.Context, cmd *ucli.Command) error {
	_, err := c.admin().PauseReactor(ctx, urdrv1.PauseReactorRequest_builder{Name: cmd.StringArg("reactor")}.Build())
	return err
}

// resume restarts the background projection of the name, or, when the
// application has none, resumes the reactor of the name: the two share
// their names' namespace.
func (c *cli) resume(ctx context.Context, cmd *ucli.Command) error {
	name := cmd.StringArg("name")
	_, err := c.admin().ResumeProjection(ctx, urdrv1.ResumeProjectionRequest_builder{Name: name}.Build())
	if connect.CodeOf(err) != connect.CodeNotFound {
		return err
	}
	_, err = c.admin().ResumeReactor(ctx, urdrv1.ResumeReactorRequest_builder{Name: name}.Build())
	if connect.CodeOf(err) == connect.CodeNotFound {
		return connect.Errorf(connect.CodeNotFound, "no background projection or reactor is named %q", name)
	}
	return err
}

func (c *cli) skip(ctx context.Context, cmd *ucli.Command) error {
	_, err := c.admin().SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{
		Name:     cmd.StringArg("name"),
		Position: cmd.Uint64("position"),
	}.Build())
	return err
}

func (c *cli) skipped(ctx context.Context, cmd *ucli.Command) error {
	res, err := c.admin().ListSkippedEvents(ctx, urdrv1.ListSkippedEventsRequest_builder{Name: cmd.StringArg("name")}.Build())
	if err != nil {
		return err
	}
	if c.json {
		return c.printJSON(res, protojson.MarshalOptions{})
	}
	w := c.table("POSITION", "RECORDED_AT", "ERROR")
	for _, e := range res.GetEvents() {
		row(w, e.GetPosition(), e.GetRecordedAt().AsTime().Format(time.RFC3339Nano), e.GetError())
	}
	return w.Flush()
}

func (c *cli) scheduled(ctx context.Context, cmd *ucli.Command) error {
	res, err := c.admin().ListScheduledCommands(ctx, urdrv1.ListScheduledCommandsRequest_builder{
		Command: cmd.StringArg("command"),
		Reactor: cmd.String("reactor"),
		Limit:   cmd.Uint32("limit"),
	}.Build())
	if err != nil {
		return err
	}
	if c.json {
		return c.printJSON(res, protojson.MarshalOptions{})
	}
	w := c.table("KEY", "REACTOR", "TIMER_ID", "COMMAND", "DUE_AT", "NEXT_AT", "ATTEMPTS", "ACTOR")
	for _, sc := range res.GetCommands() {
		row(w, sc.GetKey(), sc.GetReactor(), sc.GetTimerId(), sc.GetCommand(), timeText(sc.GetDueAt()), timeText(sc.GetNextAt()), sc.GetAttempts(), sc.GetActor())
	}
	return w.Flush()
}

func (c *cli) unschedule(ctx context.Context, cmd *ucli.Command) error {
	_, err := c.admin().CancelScheduledCommand(ctx, urdrv1.CancelScheduledCommandRequest_builder{Key: cmd.StringArg("key")}.Build())
	return err
}

func (c *cli) retry(ctx context.Context, cmd *ucli.Command) error {
	res, err := c.admin().RetrySkippedEvent(ctx, urdrv1.RetrySkippedEventRequest_builder{
		Name:     cmd.StringArg("name"),
		Position: cmd.Uint64Arg("position"),
	}.Build())
	if err != nil {
		return err
	}
	return c.await(ctx, cmd, res.GetRequestId())
}

// pollEvery is how often await asks how a request is.
const pollEvery = 200 * time.Millisecond

// await waits until the request finished, and fails unless it succeeded;
// with --no-wait, it prints the request's id instead.
func (c *cli) await(ctx context.Context, cmd *ucli.Command, id uint64) error {
	if cmd.Bool("no-wait") {
		_, err := fmt.Fprintln(c.stdout, id)
		return err
	}
	for {
		res, err := c.admin().GetRequest(ctx, urdrv1.GetRequestRequest_builder{Id: id}.Build())
		if err != nil && ctx.Err() != nil {
			return fmt.Errorf("request %d has not finished, and goes on: %w", id, ctx.Err())
		}
		if err != nil {
			return fmt.Errorf("request %d: %w", id, err)
		}
		r := res.GetRequest()
		switch r.GetState() {
		case urdrv1.RequestState_REQUEST_STATE_SUCCEEDED:
			return nil
		case urdrv1.RequestState_REQUEST_STATE_FAILED:
			return fmt.Errorf("request %d failed: %s", id, r.GetError())
		case urdrv1.RequestState_REQUEST_STATE_CANCELED:
			return fmt.Errorf("request %d was canceled", id)
		case urdrv1.RequestState_REQUEST_STATE_EXPIRED:
			return fmt.Errorf("request %d expired: no process running %s ran it", id, r.GetName())
		case urdrv1.RequestState_REQUEST_STATE_UNSPECIFIED, urdrv1.RequestState_REQUEST_STATE_PENDING, urdrv1.RequestState_REQUEST_STATE_RUNNING:
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("request %d has not finished, and goes on: %w", id, ctx.Err())
		case <-time.After(pollEvery):
		}
	}
}

// defaultPage is how many events read reads, or streams streams lists,
// without --limit or with --limit 0.
const defaultPage = 100

func (c *cli) streams(ctx context.Context, cmd *ucli.Command) error {
	streamType, prefix := cmd.StringArg("stream-type"), cmd.String("prefix")
	limit := cmp.Or(cmd.Uint32("limit"), defaultPage)
	res, err := c.admin().ListStreams(ctx, urdrv1.ListStreamsRequest_builder{
		StreamType: streamType,
		IdPrefix:   prefix,
		AfterId:    cmd.String("after"),
		Limit:      limit,
	}.Build())
	if err != nil {
		return err
	}
	streams := res.GetStreams()
	if c.json {
		err = c.printJSON(res, protojson.MarshalOptions{})
	} else {
		w := c.table("STREAM_ID", "VERSION", "UPDATED_AT")
		for _, st := range streams {
			row(w, st.GetStreamId(), st.GetVersion(), timeText(st.GetUpdatedAt()))
		}
		err = w.Flush()
	}
	if err != nil {
		return err
	}
	if len(streams) > 0 && len(streams) == int(limit) {
		next := "urdr streams"
		if prefix != "" {
			next += " --prefix " + shellQuote(prefix)
		}
		next += fmt.Sprintf(" --after %s --limit %d", shellQuote(streams[len(streams)-1].GetStreamId()), limit)
		if c.json {
			next += " --json"
		}
		_, _ = fmt.Fprintf(c.stderr, "urdr: more streams may follow: %s -- %s\n", next, shellQuote(streamType))
	}
	return nil
}

func (c *cli) read(ctx context.Context, cmd *ucli.Command) error {
	streamType, streamID := cmd.StringArg("stream-type"), cmd.StringArg("stream-id")
	limit := cmp.Or(cmd.Uint32("limit"), defaultPage)
	newest := cmd.Bool("newest")
	res, err := c.admin().ReadStream(ctx, urdrv1.ReadStreamRequest_builder{
		StreamType: streamType,
		StreamId:   streamID,
		After:      cmd.Uint64("after"),
		Before:     cmd.Uint64("before"),
		Newest:     newest,
		Limit:      limit,
	}.Build())
	if err != nil {
		return err
	}
	events := res.GetEvents()
	if c.json {
		err = c.printEvents("events", events, false)
	} else {
		err = c.eventTable(events)
	}
	if err != nil {
		return err
	}
	if len(events) > 0 && len(events) == int(limit) {
		last := events[len(events)-1].GetEvent().GetVersion()
		next := fmt.Sprintf("urdr read --after %d", last)
		if before := cmd.Uint64("before"); before != 0 {
			next += fmt.Sprintf(" --before %d", before)
		}
		if newest {
			next = fmt.Sprintf("urdr read --newest --before %d", last)
			if after := cmd.Uint64("after"); after != 0 {
				next += fmt.Sprintf(" --after %d", after)
			}
		}
		next += fmt.Sprintf(" --limit %d", limit)
		if c.json {
			next += " --json"
		}
		_, _ = fmt.Fprintf(c.stderr, "urdr: more events may follow: %s -- %s %s\n", next, shellQuote(streamType), shellQuote(streamID))
	}
	return nil
}

func (c *cli) event(ctx context.Context, cmd *ucli.Command) error {
	res, err := c.admin().GetEvent(ctx, urdrv1.GetEventRequest_builder{Position: cmd.Uint64Arg("position")}.Build())
	if err != nil {
		return err
	}
	if c.json {
		return c.printEvents("event", []*urdrv1.AdminEvent{res.GetEvent()}, true)
	}
	return c.eventTable([]*urdrv1.AdminEvent{res.GetEvent()})
}

// eventTable prints the events as a table.
func (c *cli) eventTable(events []*urdrv1.AdminEvent) error {
	w := c.table("STREAM", "VERSION", "POSITION", "RECORDED_AT", "COMMAND", "ACTOR", "EVENT")
	for _, ae := range events {
		e := ae.GetEvent()
		md := e.GetMetadata()
		row(w, e.GetStreamType()+"-"+e.GetStreamId(), e.GetVersion(), e.GetPosition(), e.GetRecordedAt().AsTime().Format(time.RFC3339Nano),
			md.GetCommand(), md.GetActor(), eventText(ae))
	}
	return w.Flush()
}

func (c *cli) requests(ctx context.Context, cmd *ucli.Command) error {
	res, err := c.admin().ListRequests(ctx, urdrv1.ListRequestsRequest_builder{
		Name:   cmd.StringArg("name"),
		Before: cmd.Uint64("before"),
		Limit:  cmd.Uint32("limit"),
	}.Build())
	if err != nil {
		return err
	}
	if c.json {
		return c.printJSON(res, protojson.MarshalOptions{})
	}
	w := c.table("ID", "KIND", "NAME", "POSITION", "STATE", "ACTOR", "REQUESTED_AT", "FINISHED_AT", "ERROR")
	for _, r := range res.GetRequests() {
		var position string
		if r.GetPosition() != 0 {
			position = strconv.FormatUint(r.GetPosition(), 10)
		}
		kind := strings.ToLower(strings.TrimPrefix(r.GetKind().String(), "REQUEST_KIND_"))
		state := strings.ToLower(strings.TrimPrefix(r.GetState().String(), "REQUEST_STATE_"))
		row(w, r.GetId(), kind, r.GetName(), position, state, r.GetActor(), timeText(r.GetRequestedAt()), timeText(r.GetFinishedAt()), r.GetError())
	}
	return w.Flush()
}

// timeText returns t in RFC 3339, or nothing when t is not set.
func timeText(t *timestamppb.Timestamp) string {
	if !t.IsValid() {
		return ""
	}
	return t.AsTime().Format(time.RFC3339Nano)
}

// shellQuote returns s as a shell word.
func shellQuote(s string) string {
	plain := func(r rune) bool {
		return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("-_.:/@+,", r)
	}
	if s != "" && !strings.ContainsFunc(s, func(r rune) bool { return !plain(r) }) {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// printJSON prints a response as JSON, with every field.
func (c *cli) printJSON(m proto.Message, opts protojson.MarshalOptions) (err error) {
	opts.Multiline = true
	opts.EmitUnpopulated = true
	defer func() {
		// protojson panics on a well-known type of an unexpected shape.
		if r := recover(); r != nil {
			err = fmt.Errorf("printing the response as JSON: %v", r)
		}
	}()
	b, err := opts.Marshal(m)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(c.stdout, "%s\n", b)
	return err
}

// table returns a writer of columns under the header.
func (c *cli) table(header ...string) *tabwriter.Writer {
	w := tabwriter.NewWriter(c.stdout, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, strings.Join(header, "\t"))
	return w
}

// row writes a row of a table; an empty cell is "-", and a cell's
// whitespace is collapsed to single spaces so that it stays on its line.
func row(w *tabwriter.Writer, cells ...any) {
	out := make([]string, len(cells))
	for i, cell := range cells {
		s := strings.Join(strings.Fields(fmt.Sprint(cell)), " ")
		if s == "" {
			s = "-"
		}
		out[i] = s
	}
	_, _ = fmt.Fprintln(w, strings.Join(out, "\t"))
}
