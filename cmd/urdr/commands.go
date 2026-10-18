package main

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"math"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
)

func (c *cli) status(ctx context.Context, _ []string) error {
	res, err := c.admin().GetStatus(ctx, &urdrv1.GetStatusRequest{})
	if err != nil {
		return err
	}
	if c.json {
		return c.printJSON(res, protojson.MarshalOptions{})
	}
	w := c.table("KIND", "NAME", "POSITION", "BEHIND", "LAG", "SKIPPED", "STATE", "ERROR")
	for _, kind := range []struct {
		name string
		ps   []*urdrv1.Progress
	}{{"projection", res.GetProjections()}, {"reactor", res.GetReactors()}} {
		for _, p := range kind.ps {
			state := "-"
			switch {
			case p.GetStopped():
				state = "stopped"
			case p.GetError() != "":
				state = "retrying"
			}
			row(w, kind.name, p.GetName(), p.GetPosition(), p.GetBehind(),
				p.GetLag().AsDuration().Round(time.Millisecond), p.GetSkipped(), state, p.GetError())
		}
	}
	if err := w.Flush(); err != nil {
		return err
	}
	_, err = fmt.Fprintf(c.stdout, "\nscheduled commands overdue: %d\n", res.GetOverdue())
	return err
}

func (c *cli) rebuild(ctx context.Context, args []string) error {
	_, err := c.admin().RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: args[0]}.Build())
	return err
}

func (c *cli) resume(ctx context.Context, args []string) error {
	_, err := c.admin().ResumeProjection(ctx, urdrv1.ResumeProjectionRequest_builder{Name: args[0]}.Build())
	return err
}

func (c *cli) skip(ctx context.Context, args []string) error {
	_, err := c.admin().SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{Name: args[0]}.Build())
	return err
}

func (c *cli) skipped(ctx context.Context, args []string) error {
	res, err := c.admin().ListSkippedEvents(ctx, urdrv1.ListSkippedEventsRequest_builder{Name: args[0]}.Build())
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

func (c *cli) retry(ctx context.Context, args []string) error {
	position, err := strconv.ParseUint(args[1], 10, 64)
	if err != nil {
		return badArgument(fmt.Sprintf("the position %q is not a number", args[1]))
	}
	_, err = c.admin().RetrySkippedEvent(ctx, urdrv1.RetrySkippedEventRequest_builder{Name: args[0], Position: position}.Build())
	return err
}

// defaultPage is how many events read reads without -limit.
const defaultPage = 100

func (c *cli) readFlags(fs *flag.FlagSet) {
	fs.Uint64Var(&c.after, "after", 0, "read the events after this `version`; 0 from the first")
	fs.Uint64Var(&c.limit, "limit", 0, fmt.Sprintf("read at most `n` events; 0 for %d", defaultPage))
}

func (c *cli) read(ctx context.Context, args []string) error {
	if c.limit > math.MaxUint32 {
		return badArgument(fmt.Sprintf("the limit %d is above %d", c.limit, uint32(math.MaxUint32)))
	}
	limit := cmp.Or(c.limit, defaultPage)
	res, err := c.admin().ReadStream(ctx, urdrv1.ReadStreamRequest_builder{
		StreamType: args[0],
		StreamId:   args[1],
		After:      c.after,
		Limit:      uint32(limit),
	}.Build())
	if err != nil {
		return err
	}
	events := res.GetEvents()
	types, reflectErr := c.eventTypes(ctx, events)
	if reflectErr != nil && c.json {
		return fmt.Errorf("printing the events as JSON needs their protos (leave out -json to see them undecoded): %w", reflectErr)
	}
	if reflectErr != nil {
		_, _ = fmt.Fprintf(c.stderr, "urdr: some events are shown undecoded: %v\n", reflectErr)
	}
	if c.json {
		err = c.printJSON(res, protojson.MarshalOptions{Resolver: types})
	} else {
		w := c.table("VERSION", "POSITION", "RECORDED_AT", "COMMAND", "ACTOR", "EVENT")
		for _, e := range events {
			md := e.GetMetadata()
			row(w, e.GetVersion(), e.GetPosition(), e.GetRecordedAt().AsTime().Format(time.RFC3339Nano),
				md.GetCommand(), md.GetActor(), decodeEvent(types, e))
		}
		err = w.Flush()
	}
	if err != nil {
		return err
	}
	if len(events) > 0 && uint64(len(events)) == limit {
		next := fmt.Sprintf("urdr read -after %d -limit %d", events[len(events)-1].GetVersion(), limit)
		if c.json {
			next += " -json"
		}
		_, _ = fmt.Fprintf(c.stderr, "urdr: more events may follow: %s -- %s %s\n", next, shellQuote(args[0]), shellQuote(args[1]))
	}
	return nil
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
