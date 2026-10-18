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
		return fmt.Errorf("the position %q is not a number", args[1])
	}
	_, err = c.admin().RetrySkippedEvent(ctx, urdrv1.RetrySkippedEventRequest_builder{Name: args[0], Position: position}.Build())
	return err
}

// defaultPage is how many events AdminService.ReadStream reads without a
// limit.
const defaultPage = 100

func (c *cli) readFlags(fs *flag.FlagSet) {
	fs.Uint64Var(&c.after, "after", 0, "read the events after this `version`; 0 from the first")
	fs.Uint64Var(&c.limit, "limit", 0, fmt.Sprintf("read at most `n` events; 0 for %d", defaultPage))
}

func (c *cli) read(ctx context.Context, args []string) error {
	if c.limit > math.MaxUint32 {
		return fmt.Errorf("the limit %d is above %d", c.limit, uint32(math.MaxUint32))
	}
	res, err := c.admin().ReadStream(ctx, urdrv1.ReadStreamRequest_builder{
		StreamType: args[0],
		StreamId:   args[1],
		After:      c.after,
		Limit:      uint32(c.limit),
	}.Build())
	if err != nil {
		return err
	}
	types, reflectErr := c.eventTypes(ctx, res.GetEvents())
	if c.json {
		if reflectErr != nil {
			return fmt.Errorf("printing the events as JSON needs their protos, which reading over gRPC reflection failed for (leave out -json to see them undecoded): %w", reflectErr)
		}
		return c.printJSON(res, protojson.MarshalOptions{Resolver: types})
	}
	if reflectErr != nil {
		_, _ = fmt.Fprintf(c.stderr, "urdr: the events are shown undecoded: reading their protos over gRPC reflection failed: %v\n", reflectErr)
	}
	w := c.table("VERSION", "POSITION", "RECORDED_AT", "COMMAND", "ACTOR", "EVENT")
	for _, e := range res.GetEvents() {
		md := e.GetMetadata()
		row(w, e.GetVersion(), e.GetPosition(), e.GetRecordedAt().AsTime().Format(time.RFC3339Nano),
			md.GetCommand(), md.GetActor(), decodeEvent(types, e))
	}
	if err := w.Flush(); err != nil {
		return err
	}
	if events := res.GetEvents(); len(events) > 0 && uint64(len(events)) == cmp.Or(c.limit, defaultPage) {
		_, _ = fmt.Fprintf(c.stderr, "urdr: more events may follow: read -after %d\n", events[len(events)-1].GetVersion())
	}
	return nil
}

// printJSON prints a response as JSON, with every field.
func (c *cli) printJSON(m proto.Message, opts protojson.MarshalOptions) error {
	opts.Multiline = true
	opts.EmitUnpopulated = true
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
