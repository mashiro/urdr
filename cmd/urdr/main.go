// Command urdr operates a running urdr application through its
// AdminService (urdr.AdminServer): it shows how far the background
// reactors are, pauses and resumes reactors, skips the events reactors fail
// on, lists what operators did, lists and cancels scheduled commands, reads
// streams, events and a stream's state, and watches the events appended, which
// the service decodes. urdr proto writes the protos an application imports, so that its buf workspace needs no Buf Schema
// Registry, and urdr new starts an application.
// An application serves AdminService with
// admin.Serve, for the commands to reach with --addr.
//
// Usage:
//
//	urdr [global options] <command> [command options] [arguments]
//
// The commands are:
//
//	status                          how far each reactor is
//	pause <reactor>                 pauses a reactor in every process, until it is resumed: its events wait
//	resume <name>                   resumes a paused reactor
//	skip <name>                     gives up on the event a reactor fails on (at --event, if given), and goes on after it
//	parked <name>                   lists the streams that wait for a failed event of theirs
//	requests [name]                 lists what operators did (pauses, resumes, skips...), newest first, before --before (an id), at most --limit; --operation, --since and --until select among them
//	scheduled [command]             lists the commands scheduled to run later (of the command message's full name, if given), the soonest first, at most --limit; STATE is firing once the firing is committed, and held for one from before a restore, which does not run
//	unschedule <key>                cancels a scheduled command, by the key scheduled lists, so that it never runs; --give-up ends the attempts of one that is firing, which may have run
//	rebook <key>                    runs a held command under a new key, which it prints, or closes it when the Cell has its decision; the ledger of the timers has to show that it never fired and was not canceled; --evidence is the reason for the record
//	evidence                        what the ledger of the timers shows about each command scheduled before the last restore, after --after (a key), at most --limit; rebook runs the unfired ones
//	read <stream-type> <stream-id>  a page of a stream's events, after --after and before --before (versions), at most --limit; --newest first
//	event <position>                an event
//	state <stream-type> <stream-id> a stream's state at --version (the latest by default), as the application's admin server folds it
//	watch [stream-type...]          the events of the stream types (all when none) among the --latest (10) latest, or after --cursor, then each one appended, tab-separated, until interrupted or the server ends the watch (an error)
//	proto <dir>                     writes urdr's protos (urdr/v1) and protovalidate's (buf/validate) into dir, for the application's buf workspace
//	new <dir>                       starts an application in a new directory: a module (--module, the directory's name by default) with a service of tasks, its buf workspace and urdr's protos
//
// The global options are:
//
//	--addr url                  the admin server's address; $URDR_ADDR, or http://localhost:9090
//	--header, -H 'Name: value'  a request header, e.g. credentials for the admin server's interceptor; repeatable; Host sets the host
//	--json                      prints what status, parked, requests, scheduled, evidence, read, event and state show as JSON, and watch's events as JSON lines
//	--timeout d                 gives up on the command after d (1m by default; 0 never); watch runs until interrupted
//
// "urdr help" and "urdr <command> --help" show the usage.
//
// It calls AdminService over Connect, on HTTP/1.1 to an http:// address and
// on HTTP/1.1 or HTTP/2 to https://.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	ucli "github.com/urfave/cli/v3"

	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

// cli holds the flags every command takes and where the output goes.
type cli struct {
	addr    string
	headers http.Header
	json    bool
	timeout time.Duration
	// timeoutCtx is the command's context under --timeout, or nil.
	timeoutCtx context.Context
	// ctx is run's context, which --timeout does not end.
	ctx context.Context

	stdout, stderr io.Writer
}

// run runs the command line args and returns the exit code: 0, or 1 when
// it failed. urfave/cli exits the process itself, with its own code, on an
// error that carries one (3 for an unknown help topic).
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	c := &cli{ctx: ctx, stdout: stdout, stderr: stderr}
	err := c.command().Run(ctx, append([]string{"urdr"}, args...))
	if err == nil {
		return 0
	}
	if c.timeoutCtx != nil && errors.Is(c.timeoutCtx.Err(), context.DeadlineExceeded) {
		err = fmt.Errorf("%w (gave up after --timeout %s; --timeout 0 waits as long as it takes)", err, c.timeout)
	}
	_, _ = fmt.Fprintf(stderr, "urdr: %v\n", err)
	return 1
}

// timestamps is how the times of flags are written.
var timestamps = ucli.TimestampConfig{Layouts: []string{time.RFC3339Nano}}

func (c *cli) command() *ucli.Command {
	var cancel context.CancelFunc
	return &ucli.Command{
		Name:      "urdr",
		Usage:     "operates a running urdr application through its AdminService, writes the protos it imports, and starts a new one",
		Writer:    c.stdout,
		ErrWriter: c.stderr,
		Flags: []ucli.Flag{
			&ucli.StringFlag{Name: "addr", Value: "http://localhost:9090", Sources: ucli.EnvVars("URDR_ADDR"), Destination: &c.addr,
				Usage: "the admin server's `url` (or host:port)"},
			&ucli.StringSliceFlag{Name: "header", Aliases: []string{"H"}, Validator: validHeaders,
				Usage: "a request header, e.g. credentials, as `'Name: value'`; repeatable; Host sets the request's host"},
			&ucli.BoolFlag{Name: "json", Destination: &c.json, Usage: "print what status, parked, requests, scheduled, evidence, read, event and state show as JSON, and watch's events as JSON lines"},
			&ucli.DurationFlag{Name: "timeout", Value: time.Minute, Destination: &c.timeout,
				Usage: "give up on the command after this `duration`; 0 (or less) never; watch runs until interrupted"},
		},
		Commands: []*ucli.Command{
			{Name: "status", Usage: "how far each reactor is", Action: c.status},
			{Name: "pause", Usage: "pauses a reactor in every process, until it is resumed: its events wait", Arguments: args("reactor"), Action: c.pause},
			{Name: "resume", Usage: "resumes a paused reactor", Arguments: args("name"), Action: c.resume},
			{
				Name: "handler-version", Usage: "hands a reactor to the processes registering this version of its handlers, as after a rollback", Action: c.handlerVersion,
				Arguments: args("reactor", "version"),
			},
			{
				Name: "skip", Usage: "gives up on the event a reactor fails on, and goes on after it", Arguments: args("name"), Action: c.skip,
				Flags: []ucli.Flag{
					&ucli.StringFlag{Name: "event", Usage: "skip only if it fails on this `position`, as status shows it (FAILING)"},
				},
			},
			{Name: "parked", Usage: "lists the streams that wait for a failed event of theirs", Arguments: args("name"), Action: c.parked},
			{Name: "erasures", Usage: "lists the erasures of streams that have not ended, and what each erases from", Action: c.erasures},
			{
				Name: "requests", Usage: "lists what operators did (pauses, resumes, skips...), newest first", Action: c.requests,
				Arguments: []ucli.Argument{&ucli.StringArg{Name: "name"}},
				Flags: []ucli.Flag{
					&ucli.Uint64Flag{Name: "before", Usage: "list the requests made before the one with this `id`"},
					&ucli.StringFlag{Name: "operation", Usage: "list only the requests of the operation with this `id`"},
					&ucli.TimestampFlag{Name: "since", Config: timestamps, Usage: "list only the requests made at or after this `time` (RFC 3339)"},
					&ucli.TimestampFlag{Name: "until", Config: timestamps, Usage: "list only the requests made before this `time` (RFC 3339)"},
					&ucli.Uint32Flag{Name: "limit", Value: defaultPage, Usage: "list at most `n` requests"},
				},
			},
			{
				Name: "pending-sends", Usage: "lists tracked sends awaiting a decision", Action: c.pendingSends,
				Flags: []ucli.Flag{
					&ucli.StringFlag{Name: "cursor", Usage: "continue a previous page"},
					&ucli.Uint32Flag{Name: "limit", Value: defaultPage, Usage: "list at most 100 sends"},
				},
			},
			{
				Name: "scheduled", Usage: "lists the commands scheduled to run later, the soonest first", Action: c.scheduled,
				Arguments: []ucli.Argument{&ucli.StringArg{Name: "command", UsageText: "the command message's full name"}},
				Flags: []ucli.Flag{
					&ucli.StringFlag{Name: "reactor", Usage: "list only the commands the `reactor`'s timers scheduled"},
					&ucli.StringFlag{Name: "processing-id", Usage: "list only the commands of the timers that the handler `id` of an Action owns"},
					&ucli.Uint32Flag{Name: "limit", Value: defaultPage, Usage: "list at most `n` commands"},
				},
			},
			{
				Name: "unschedule", Usage: "cancels a scheduled command, so that it never runs", Arguments: args("key"), Action: c.unschedule,
				Flags: []ucli.Flag{
					&ucli.BoolFlag{Name: "give-up", Usage: "end the attempts of a command that is firing; one of them may have run it"},
				},
			},
			{
				Name: "rebook", Usage: "runs a command that a restore holds under a new key, or closes it when the Cell has its decision", Arguments: args("key"), Action: c.rebook,
				Flags: []ucli.Flag{
					&ucli.StringFlag{Name: "evidence", Required: true, Usage: "why the command should still run, as a `text` for the record"},
				},
			},
			{
				Name: "evidence", Usage: "what the ledger of the timers shows about each command scheduled before the last restore", Action: c.evidence,
				Flags: []ucli.Flag{
					&ucli.StringFlag{Name: "after", Usage: "list the commands after the one with this `key`"},
					&ucli.Uint32Flag{Name: "limit", Value: defaultPage, Usage: "list at most `n` commands"},
				},
			},
			{
				Name: "streams", Usage: "the streams of a type that have events, in the byte order of their ids", Arguments: args("stream-type"), Action: c.streams,
				Flags: []ucli.Flag{
					&ucli.StringFlag{Name: "prefix", Usage: "list only the streams whose ids begin with `text`"},
					&ucli.StringFlag{Name: "after", Usage: "list the streams after the one with this `id`"},
					&ucli.Uint32Flag{Name: "limit", Value: defaultPage, Usage: "list at most `n` streams"},
				},
			},
			{
				Name: "read", Usage: "a page of a stream's events", Arguments: args("stream-type", "stream-id"), Action: c.read,
				Flags: []ucli.Flag{
					&ucli.Uint64Flag{Name: "after", Usage: "read the events after this `version`; 0 from the first"},
					&ucli.Uint64Flag{Name: "before", Usage: "read the events before this `version`; 0 up to the last"},
					&ucli.BoolFlag{Name: "newest", Usage: "read the newest events of the range first"},
					&ucli.Uint32Flag{Name: "limit", Value: defaultPage, Usage: "read at most `n` events"},
				},
			},
			{
				Name: "event", Usage: "an event", Action: c.event,
				Arguments: args("position"),
			},
			{
				Name: "state", Usage: "a stream's state, as the application folds its events", Arguments: args("stream-type", "stream-id"), Action: c.state,
				Flags: []ucli.Flag{
					&ucli.Uint64Flag{Name: "version", Usage: "the state at this `version`; 0 the latest"},
				},
			},
			{
				Name: "watch", Usage: "the latest events, then each one appended, until interrupted", Action: c.watch,
				Arguments: []ucli.Argument{&ucli.StringArgs{Name: "stream-type", Max: -1, UsageText: "the stream types to show; all when none"}},
				Flags: []ucli.Flag{
					&ucli.Uint32Flag{Name: "latest", Value: 10, Usage: "first show the events of the stream types among the `n` latest of all"},
					&ucli.StringFlag{Name: "cursor", Usage: "resume watching after this opaque `cursor`"},
				},
			},
			c.protoCommand(),
			c.newCommand(),
		},
		Before: func(ctx context.Context, cmd *ucli.Command) (context.Context, error) {
			c.headers = parseHeaders(cmd.StringSlice("header"))
			if c.timeout > 0 {
				ctx, cancel = context.WithTimeout(ctx, c.timeout)
				c.timeoutCtx = ctx
			}
			return ctx, nil
		},
		After: func(context.Context, *ucli.Command) error {
			if cancel != nil {
				cancel()
			}
			return nil
		},
	}
}

// args returns the required string arguments of the names.
func args(names ...string) []ucli.Argument {
	out := make([]ucli.Argument, len(names))
	for i, name := range names {
		out[i] = &ucli.StringArg{Name: name, Required: true}
	}
	return out
}

// validHeaders checks the --header flag's 'Name: value' headers.
func validHeaders(values []string) error {
	for _, s := range values {
		name, _, ok := strings.Cut(s, ":")
		if !ok || !isToken(strings.TrimSpace(name)) {
			return fmt.Errorf("want 'Name: value', got %q", s)
		}
	}
	return nil
}

// parseHeaders returns the --header flag's headers.
func parseHeaders(values []string) http.Header {
	h := http.Header{}
	for _, s := range values {
		name, value, _ := strings.Cut(s, ":")
		h.Add(strings.TrimSpace(name), strings.TrimSpace(value))
	}
	return h
}

// isToken reports whether s can be a header's name (RFC 9110's token).
func isToken(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool {
		return r <= ' ' || r >= 0x7f || strings.ContainsRune(`"(),/:;<=>?@[\]{}`, r)
	})
}

// baseURL is --addr with a scheme.
func (c *cli) baseURL() string {
	addr := strings.TrimRight(c.addr, "/")
	if !strings.Contains(addr, "://") {
		addr = "http://" + addr
	}
	return addr
}

// admin returns a client of the admin server's AdminService.
func (c *cli) admin() urdrv1connect.AdminServiceClient {
	httpClient := &http.Client{Transport: withHeaders{http.DefaultTransport, c.headers}}
	return urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(httpClient, c.baseURL())))
}

// withHeaders adds the -H headers to every request; a Host header sets
// the request's host.
type withHeaders struct {
	next    http.RoundTripper
	headers http.Header
}

func (t withHeaders) RoundTrip(r *http.Request) (*http.Response, error) {
	if len(t.headers) > 0 {
		r = r.Clone(r.Context())
		for name, values := range t.headers {
			if name == "Host" {
				r.Host = values[len(values)-1]
				continue
			}
			for _, v := range values {
				r.Header.Add(name, v)
			}
		}
	}
	return t.next.RoundTrip(r)
}
