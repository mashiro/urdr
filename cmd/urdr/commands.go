package main

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	ucli "github.com/urfave/cli/v3"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

func (c *cli) status(ctx context.Context, _ *ucli.Command) error {
	res, err := c.admin().GetStatus(ctx, &urdrv1.GetStatusRequest{})
	if err != nil {
		return err
	}
	if c.json {
		return c.printJSON(res, protojson.MarshalOptions{})
	}
	w := c.table("KIND", "NAME", "EVENTS", "BEHIND", "LAG", "PARKED", "VERSION", "STATE", "FAILING", "ERROR")
	for _, p := range res.GetReactors() {
		state := "-"
		switch {
		case p.GetStopped():
			state = "stopped"
		case p.GetFrozen():
			state = "frozen"
		case p.GetPaused():
			state = "paused"
		case p.GetError() != "":
			state = "retrying"
		}
		row(w, "group", p.GetName(), p.GetTotalEvents(), p.GetBehind(),
			p.GetLag().AsDuration().Round(time.Millisecond), p.GetParked(), p.GetHandlerVersion(), state, p.GetFailing(), p.GetError())
	}
	if err := w.Flush(); err != nil {
		return err
	}
	if err := c.unresolved(res.GetReactors()); err != nil {
		return err
	}
	if err := c.operations(res.GetOperations()); err != nil {
		return err
	}
	if err := c.ledgers(res.GetLedgers()); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(c.stdout); err != nil {
		return err
	}
	if a := res.GetAudit(); a.GetState() > urdrv1.AuditStatus_STATE_NOT_REQUIRED {
		line := "audit: " + enumName(a.GetState(), "STATE_")
		if a.HasSucceededAt() {
			line += ", last success " + timeText(a.GetSucceededAt()) + ", valid until " + timeText(a.GetExpiresAt())
		}
		if _, err := fmt.Fprintln(c.stdout, line); err != nil {
			return err
		}
	}
	_, err = fmt.Fprintf(c.stdout, "scheduled commands overdue: %d\n", res.GetOverdue())
	return err
}

// unresolved prints the groups that have more to tell than their lag.
func (c *cli) unresolved(reactors []*urdrv1.Progress) error {
	reactors = slices.DeleteFunc(slices.Clone(reactors), func(p *urdrv1.Progress) bool {
		return p.GetOldest() == "" && p.GetFullShards() == 0 && p.GetWaiting() == 0 && p.GetUnknownSends() == 0 && p.GetOperatorSkips() == 0
	})
	if len(reactors) == 0 {
		return nil
	}
	if _, err := fmt.Fprintln(c.stdout); err != nil {
		return err
	}
	w := c.table("NAME", "OLDEST", "OLDEST_AT", "FULL_SHARDS", "FULL_SINCE", "WAITING", "WAITING_SINCE", "UNKNOWN_SENDS", "UNKNOWN_SINCE", "OPERATOR_SKIPS")
	for _, p := range reactors {
		row(w, p.GetName(), p.GetOldest(), timeText(p.GetOldestAt()), p.GetFullShards(), timeText(p.GetFullSince()), p.GetWaiting(), timeText(p.GetWaitingSince()),
			p.GetUnknownSends(), timeText(p.GetUnknownSince()), p.GetOperatorSkips())
	}
	return w.Flush()
}

func (c *cli) operations(running []*urdrv1.RunningOperation) error {
	if len(running) == 0 {
		return nil
	}
	if _, err := fmt.Fprintln(c.stdout); err != nil {
		return err
	}
	w := c.table("OPERATION", "ID", "STAGE", "NUMBER", "VIEW", "GROUPS", "STREAM", "BEGUN_AT")
	for _, op := range running {
		var number any = ""
		if op.GetNumber() > 0 {
			number = op.GetNumber()
		}
		stream := ""
		if op.GetStreamType() != "" {
			stream = store.StreamRef{Type: op.GetStreamType(), ID: op.GetStreamId()}.String()
		}
		row(w, enumName(op.GetKind(), "KIND_"), op.GetId(), enumName(op.GetStage(), "STAGE_"), number, op.GetView(), strings.Join(op.GetGroups(), ","), stream, timeText(op.GetBegunAt()))
	}
	return w.Flush()
}

func (c *cli) ledgers(required []*urdrv1.LedgerStatus) error {
	if len(required) == 0 {
		return nil
	}
	if _, err := fmt.Fprintln(c.stdout); err != nil {
		return err
	}
	w := c.table("LEDGER", "STATE", "ID", "REACTORS")
	for _, l := range required {
		row(w, enumName(l.GetKind(), "KIND_"), enumName(l.GetState(), "STATE_"), l.GetId(), strings.Join(l.GetReactors(), ","))
	}
	return w.Flush()
}

func enumName(value fmt.Stringer, prefix string) string {
	return strings.ToLower(strings.TrimPrefix(value.String(), prefix))
}

func (c *cli) pause(ctx context.Context, cmd *ucli.Command) error {
	_, err := c.admin().PauseReactor(ctx, urdrv1.PauseReactorRequest_builder{Name: cmd.StringArg("name")}.Build())
	return err
}

func (c *cli) resume(ctx context.Context, cmd *ucli.Command) error {
	_, err := c.admin().ResumeReactor(ctx, urdrv1.ResumeReactorRequest_builder{Name: cmd.StringArg("name")}.Build())
	return err
}

func (c *cli) handlerVersion(ctx context.Context, cmd *ucli.Command) error {
	version, err := strconv.ParseUint(cmd.StringArg("version"), 10, 63)
	if err != nil {
		return fmt.Errorf("version %q: want a number from 0", cmd.StringArg("version"))
	}
	_, err = c.admin().SetReactorHandlerVersion(ctx, urdrv1.SetReactorHandlerVersionRequest_builder{Name: cmd.StringArg("name"), HandlerVersion: version}.Build())
	return err
}

func (c *cli) skip(ctx context.Context, cmd *ucli.Command) error {
	_, err := c.admin().SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{
		Name:     cmd.StringArg("name"),
		Position: cmd.String("event"),
	}.Build())
	return err
}

func (c *cli) parked(ctx context.Context, cmd *ucli.Command) error {
	res, err := c.admin().ListParkedStreams(ctx, urdrv1.ListParkedStreamsRequest_builder{Name: cmd.StringArg("name")}.Build())
	if err != nil {
		return err
	}
	if c.json {
		return c.printJSON(res, protojson.MarshalOptions{})
	}
	w := c.table("TYPE", "ID", "VERSION", "POSITION", "FAILURES", "SINCE", "RETRY_AT", "ERROR")
	for _, p := range res.GetStreams() {
		var failures any = p.GetFailures()
		if p.GetWaiting() {
			failures = "waiting"
		}
		row(w, p.GetStreamType(), p.GetStreamId(), p.GetVersion(), p.GetPosition(), failures, timeText(p.GetSince()), timeText(p.GetRetryAt()), p.GetError())
	}
	return w.Flush()
}

func (c *cli) erasures(ctx context.Context, _ *ucli.Command) error {
	res, err := c.admin().ListRunningErasures(ctx, &urdrv1.ListRunningErasuresRequest{})
	if err != nil {
		return err
	}
	if c.json {
		return c.printJSON(res, protojson.MarshalOptions{})
	}
	w := c.table("OPERATION", "TYPE", "ID", "STAGE", "ERASES_FROM", "LEDGER")
	for _, e := range res.GetErasures() {
		from := []string{"cell"}
		for _, p := range e.GetParticipants() {
			view := p.GetView()
			if p.GetState() == urdrv1.ErasureParticipant_STATE_ERASED {
				view += " (done)"
			}
			from = append(from, view)
		}
		stage := strings.ToLower(strings.TrimPrefix(e.GetStage().String(), "STAGE_"))
		ledger := "no"
		if e.GetRecordedOutside() {
			ledger = "yes"
		}
		row(w, e.GetOperationId(), e.GetStreamType(), e.GetStreamId(), stage, strings.Join(from, ", "), ledger)
	}
	return w.Flush()
}

func (c *cli) scheduled(ctx context.Context, cmd *ucli.Command) error {
	res, err := c.admin().ListScheduledCommands(ctx, urdrv1.ListScheduledCommandsRequest_builder{
		Command:      cmd.StringArg("command"),
		Reactor:      cmd.String("reactor"),
		ProcessingId: cmd.String("processing-id"),
		Limit:        cmd.Uint32("limit"),
	}.Build())
	if err != nil {
		return err
	}
	if c.json {
		return c.printJSON(res, protojson.MarshalOptions{})
	}
	w := c.table("KEY", "OWNER", "TIMER_ID", "COMMAND", "DUE_AT", "NEXT_AT", "STATE", "ATTEMPTS", "ACTOR")
	for _, sc := range res.GetCommands() {
		owner := cmp.Or(sc.GetReactor(), named(sc.GetHandlerName(), sc.GetProcessingId()))
		row(w, sc.GetKey(), owner, sc.GetTimerId(), sc.GetCommand(), timeText(sc.GetDueAt()), timeText(sc.GetNextAt()), scheduledState(sc), sc.GetAttempts(), sc.GetActor())
	}
	return w.Flush()
}

// named shows both names of a handler or an effect that was renamed.
func named(name, stored string) string {
	if name == "" {
		return stored
	}
	return fmt.Sprintf("%s (stored as %s)", name, stored)
}

func scheduledState(sc *urdrv1.ScheduledCommand) string {
	state := "waiting"
	if sc.GetFiring() {
		state = "firing"
	}
	if sc.GetHeld() {
		state += ",held"
	}
	return state
}

func (c *cli) unschedule(ctx context.Context, cmd *ucli.Command) error {
	_, err := c.admin().CancelScheduledCommand(ctx, urdrv1.CancelScheduledCommandRequest_builder{Key: cmd.StringArg("key"), GiveUp: cmd.Bool("give-up")}.Build())
	return err
}

func (c *cli) rebook(ctx context.Context, cmd *ucli.Command) error {
	res, err := c.admin().RebookScheduledCommand(ctx, urdrv1.RebookScheduledCommandRequest_builder{Key: cmd.StringArg("key"), Evidence: cmd.String("evidence")}.Build())
	if err != nil {
		return err
	}
	if c.json {
		return c.printJSON(res, protojson.MarshalOptions{})
	}
	if res.GetKey() == "" {
		_, err = fmt.Fprintln(c.stdout, "closed: the command was decided before the backup")
	} else {
		_, err = fmt.Fprintln(c.stdout, res.GetKey())
	}
	return err
}

func (c *cli) evidence(ctx context.Context, cmd *ucli.Command) error {
	res, err := c.admin().ReviewScheduledCommands(ctx, urdrv1.ReviewScheduledCommandsRequest_builder{Limit: cmd.Uint32("limit"), AfterKey: cmd.String("after")}.Build())
	if err != nil {
		return err
	}
	if c.json {
		return c.printJSON(res, protojson.MarshalOptions{})
	}
	w := c.table("KEY", "VERDICT", "HELD", "OWNER", "TIMER_ID", "COMMAND", "DETAIL")
	for _, e := range res.GetCommands() {
		verdict := enumName(e.GetVerdict(), "SCHEDULED_COMMAND_VERDICT_")
		row(w, e.GetKey(), verdict, e.GetHeld(), cmp.Or(e.GetReactor(), named(e.GetHandlerName(), e.GetProcessingId())), e.GetTimerId(), e.GetCommand(), e.GetDetail())
	}
	return w.Flush()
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
	res, err := c.admin().GetEvent(ctx, urdrv1.GetEventRequest_builder{Position: cmd.StringArg("position")}.Build())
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
	req := urdrv1.ListRequestsRequest_builder{
		Name:        cmd.StringArg("name"),
		Before:      cmd.Uint64("before"),
		Limit:       cmd.Uint32("limit"),
		OperationId: cmd.String("operation"),
	}
	if cmd.IsSet("since") {
		req.Since = timestamppb.New(cmd.Timestamp("since"))
	}
	if cmd.IsSet("until") {
		req.Until = timestamppb.New(cmd.Timestamp("until"))
	}
	res, err := c.admin().ListRequests(ctx, req.Build())
	if err != nil {
		return err
	}
	if c.json {
		return c.printJSON(res, protojson.MarshalOptions{})
	}
	w := c.table("ID", "KIND", "NAME", "POSITION", "HANDLER_VERSION", "OPERATION", "STAGE", "ACTOR", "REQUESTED_AT", "ERROR")
	for _, r := range res.GetRequests() {
		kind := enumName(r.GetKind(), "REQUEST_KIND_")
		version, stage := "", ""
		if r.GetStage() != urdrv1.RunningOperation_STAGE_UNSPECIFIED {
			stage = enumName(r.GetStage(), "STAGE_")
		}
		if r.GetKind() == urdrv1.RequestKind_REQUEST_KIND_HANDLER_VERSION {
			version = fmt.Sprint(r.GetHandlerVersion())
		}
		row(w, r.GetId(), kind, r.GetName(), r.GetPosition(), version, r.GetOperationId(), stage, r.GetActor(), timeText(r.GetRequestedAt()), r.GetError())
	}
	if next := res.GetNext(); next != 0 {
		row(w, "--before", next)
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

func (c *cli) pendingSends(ctx context.Context, cmd *ucli.Command) error {
	res, err := c.admin().ListPendingSends(ctx, urdrv1.ListPendingSendsRequest_builder{Cursor: cmd.String("cursor"), Limit: cmd.Uint32("limit")}.Build())
	if err != nil {
		return err
	}
	if c.json {
		return c.printJSON(res, protojson.MarshalOptions{})
	}
	w := c.table("KEY", "SUBSCRIBER", "PROCESSING", "EFFECT", "POSITION", "DESTINATION", "ATTEMPT", "ATTEMPTED_AT")
	for _, s := range res.GetSends() {
		row(w, s.GetKey(), s.GetSubscriber(), named(s.GetHandlerName(), s.GetProcessingId()), named(s.GetEffectName(), s.GetName()), s.GetPosition(), s.GetDestination(), s.GetAttempt(), timeText(s.GetAttemptedAt()))
	}
	if next := res.GetNextCursor(); next != "" {
		row(w, "--cursor", next)
	}
	return w.Flush()
}
