// Command urdr operates a running urdr application through its
// AdminService (urdr.AdminServer): it shows how far the background
// projections and reactors are, rebuilds, resumes and skips projections,
// lists and retries skipped events, and reads streams. It decodes the
// events it reads with the protos the application serves over gRPC
// reflection (urdr.ServeReflection), and shows them undecoded without it
// (except with -json, which needs them decoded).
//
// Usage:
//
//	urdr [flags] <command> [arguments]
//
// The commands are:
//
//	status                          how far each background projection and reactor is
//	rebuild <projection>            empties a projection's tables and applies every event again
//	resume <projection>             restarts a background projection that stopped on an event
//	skip <projection>               gives up on the event a background projection stopped on, and resumes it
//	skipped <name>                  lists the events a background projection or reactor gave up on
//	retry <name> <position>         applies, or reacts to, a skipped event again
//	read <stream type> <stream id>  a page of a stream's events, after -after (a version), at most -limit
//
// The flags, before or after the command and its arguments, are:
//
//	-addr url         the admin server's address; $URDR_ADDR, or http://localhost:9090
//	-H 'Name: value'  a request header, e.g. credentials for the admin server's interceptor; repeatable; Host sets the host
//	-json             prints what status, skipped and read show as JSON
//	-timeout d        gives up on the command after d (1m by default; 0 never)
//
// It calls AdminService over Connect, on HTTP/1.1 to an http:// address and
// on HTTP/1.1 or HTTP/2 to https://, and reads gRPC reflection over HTTP/2,
// without TLS to an http:// address (as the admin server serves) and with
// it to https://.
package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

// cli holds the flags and where the output goes.
type cli struct {
	addr    string
	headers headers
	json    bool
	timeout time.Duration
	after   uint64
	limit   uint64

	stdout, stderr io.Writer
	// usageOut is where a command's usage goes: stderr, or stdout for
	// "urdr help <command>".
	usageOut io.Writer
}

// command is one of urdr's commands.
type command struct {
	name    string
	args    []string // the arguments' names, e.g. "<projection>"
	summary string
	flags   func(*cli, *flag.FlagSet) // the command's own flags, or nil
	run     func(c *cli, ctx context.Context, args []string) error
}

var commands = []command{
	{name: "status", summary: "how far each background projection and reactor is", run: (*cli).status},
	{name: "rebuild", args: []string{"<projection>"}, summary: "empties a projection's tables and applies every event again", run: (*cli).rebuild},
	{name: "resume", args: []string{"<projection>"}, summary: "restarts a background projection that stopped on an event", run: (*cli).resume},
	{name: "skip", args: []string{"<projection>"}, summary: "gives up on the event a background projection stopped on, and resumes it", run: (*cli).skip},
	{name: "skipped", args: []string{"<name>"}, summary: "lists the events a background projection or reactor gave up on", run: (*cli).skipped},
	{name: "retry", args: []string{"<name>", "<position>"}, summary: "applies, or reacts to, a skipped event again", run: (*cli).retry},
	{name: "read", args: []string{"<stream type>", "<stream id>"}, summary: "a page of a stream's events", flags: (*cli).readFlags, run: (*cli).read},
}

// errUsage is a mistake in the command line, already reported.
var errUsage = errors.New("usage")

// run runs the command line args and returns the exit code: 0, 1 when the
// command failed, or 2 when the command line is wrong.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	c := &cli{addr: cmp.Or(os.Getenv("URDR_ADDR"), "http://localhost:9090"), timeout: time.Minute, stdout: stdout, stderr: stderr, usageOut: stderr}
	err := c.run(ctx, args)
	switch {
	case err == nil, errors.Is(err, flag.ErrHelp):
		return 0
	case errors.Is(err, errUsage):
		return 2
	default:
		_, _ = fmt.Fprintf(stderr, "urdr: %v\n", err)
		return 1
	}
}

func (c *cli) run(ctx context.Context, args []string) error {
	fs := c.flagSet("urdr")
	fs.Usage = func() { c.usage(c.stderr) }
	if err := fs.Parse(args); err != nil {
		return c.parseError(err)
	}
	args = fs.Args()
	if len(args) == 0 {
		c.usage(c.stderr)
		return errUsage
	}
	if args[0] == "help" {
		switch {
		case len(args) > 2:
			_, _ = fmt.Fprintf(c.stderr, "urdr help: want a command at most, got %q\n", args[1:])
			c.usage(c.stderr)
			return errUsage
		case len(args) == 1 || args[1] == "help":
			c.usage(c.stdout)
			return nil
		}
		// The command's usage, as "urdr <command> -h" shows it.
		args = []string{args[1], "-h"}
		c.usageOut = c.stdout
	}
	for _, cmd := range commands {
		if cmd.name == args[0] {
			return c.runCommand(ctx, cmd, args[1:])
		}
	}
	_, _ = fmt.Fprintf(c.stderr, "urdr: no command is named %q\n", args[0])
	c.usage(c.stderr)
	return errUsage
}

func (c *cli) runCommand(ctx context.Context, cmd command, args []string) error {
	fs := c.flagSet("urdr " + cmd.name)
	if cmd.flags != nil {
		cmd.flags(c, fs)
	}
	fs.SetOutput(c.usageOut)
	fs.Usage = func() {
		w := fs.Output()
		_, _ = fmt.Fprintf(w, "usage: urdr %s [flags]", cmd.name)
		for _, a := range cmd.args {
			_, _ = fmt.Fprintf(w, " %s", a)
		}
		_, _ = fmt.Fprintf(w, "\n\n%s\n\nflags:\n", cmd.summary)
		fs.PrintDefaults()
	}
	args, err := parseInterleaved(fs, args)
	if err != nil {
		return c.parseError(err)
	}
	if len(args) != len(cmd.args) {
		if len(cmd.args) == 0 {
			return c.usageError(fs, "takes no arguments, got %s", plural(len(args), "argument"))
		}
		return c.usageError(fs, "want %s, got %s", strings.Join(cmd.args, " "), plural(len(args), "argument"))
	}
	if c.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.timeout)
		defer cancel()
	}
	err = cmd.run(c, ctx, args)
	var bad badArgument
	if errors.As(err, &bad) {
		return c.usageError(fs, "%s", bad)
	}
	if connect.CodeOf(err) == connect.CodeDeadlineExceeded && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("%w (gave up after -timeout %s; -timeout 0 waits as long as it takes)", err, c.timeout)
	}
	return err
}

// plural returns n and the noun, in the plural unless n is 1.
func plural(n int, noun string) string {
	if n == 1 {
		return "1 " + noun
	}
	return fmt.Sprintf("%d %ss", n, noun)
}

// badArgument is an argument a command cannot use.
type badArgument string

func (b badArgument) Error() string { return string(b) }

// usageError reports a mistake in a command's command line, with its usage.
func (c *cli) usageError(fs *flag.FlagSet, format string, a ...any) error {
	_, _ = fmt.Fprintf(c.stderr, "%s: %s\n", fs.Name(), fmt.Sprintf(format, a...))
	fs.Usage()
	return errUsage
}

// parseInterleaved parses the flags among the arguments, before and after
// the others, up to the first "--", and returns the others.
func parseInterleaved(fs *flag.FlagSet, args []string) ([]string, error) {
	var after []string
	if i := slices.Index(args, "--"); i >= 0 {
		args, after = args[:i], args[i+1:]
	}
	var others []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		rest := fs.Args()
		if len(rest) == 0 {
			return append(others, after...), nil
		}
		others = append(others, rest[0])
		args = rest[1:]
	}
}

// parseError turns the flag package's error, which it has reported, into
// errUsage, or ErrHelp for -h.
func (c *cli) parseError(err error) error {
	if errors.Is(err, flag.ErrHelp) {
		return err
	}
	return errUsage
}

// flagSet returns a flag set with the flags every command takes.
func (c *cli) flagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(c.stderr)
	fs.StringVar(&c.addr, "addr", c.addr, "the admin server's `url` (or host:port); $URDR_ADDR")
	fs.Var(&c.headers, "H", "a request header, e.g. credentials, as `'Name: value'`; repeatable; Host sets the request's host")
	fs.BoolVar(&c.json, "json", c.json, "print what status, skipped and read show as JSON")
	fs.DurationVar(&c.timeout, "timeout", c.timeout, "give up on the command after this `duration`; 0 (or less) never")
	return fs
}

func (c *cli) usage(w io.Writer) {
	_, _ = fmt.Fprint(w, `urdr operates a running urdr application through its AdminService.

usage: urdr [flags] <command> [arguments]

commands:
`)
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	for _, cmd := range commands {
		_, _ = fmt.Fprintf(tw, "  %s\t%s\n", strings.Join(append([]string{cmd.name}, cmd.args...), " "), cmd.summary)
	}
	_ = tw.Flush()
	_, _ = fmt.Fprint(w, `
flags, before or after the command and its arguments:
  -addr url         the admin server's address; $URDR_ADDR, or http://localhost:9090
  -H 'Name: value'  a request header, e.g. credentials; repeatable; Host sets the host
  -json             print what status, skipped and read show as JSON
  -timeout d        give up on the command after d (1m by default; 0 never)

"urdr <command> -h" shows a command's flags.
`)
}

// headers is the -H flag: request headers sent with every call.
type headers struct{ http.Header }

func (h *headers) String() string { return "" }

func (h *headers) Set(s string) error {
	name, value, ok := strings.Cut(s, ":")
	name = strings.TrimSpace(name)
	if !ok || !isToken(name) {
		return fmt.Errorf("want 'Name: value', got %q", s)
	}
	if h.Header == nil {
		h.Header = http.Header{}
	}
	h.Add(name, strings.TrimSpace(value))
	return nil
}

// isToken reports whether s can be a header's name (RFC 9110's token).
func isToken(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool {
		return r <= ' ' || r >= 0x7f || strings.ContainsRune(`"(),/:;<=>?@[\]{}`, r)
	})
}

// baseURL is -addr with a scheme.
func (c *cli) baseURL() string {
	addr := strings.TrimRight(c.addr, "/")
	if !strings.Contains(addr, "://") {
		addr = "http://" + addr
	}
	return addr
}

// client returns a Connect client of the admin server. Over HTTP/2 only
// (for gRPC reflection, which streams both ways), it speaks HTTP/2 without
// TLS to an http:// address, as the admin server does, and not through a
// proxy, which would not speak it; otherwise it speaks HTTP/1.1 there,
// which every server and proxy does.
func (c *cli) client(http2Only bool) *connect.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Protocols = new(http.Protocols)
	t.Protocols.SetHTTP2(true)
	if http2Only {
		t.Protocols.SetUnencryptedHTTP2(true)
		if u := c.baseURL(); len(u) >= len("http://") && strings.EqualFold(u[:len("http://")], "http://") {
			t.Proxy = nil
		}
	} else {
		t.Protocols.SetHTTP1(true)
	}
	httpClient := &http.Client{Transport: withHeaders{t, c.headers.Header}}
	return connect.NewClient(connecthttp.NewTransport(httpClient, c.baseURL()))
}

func (c *cli) admin() urdrv1connect.AdminServiceClient {
	return urdrv1connect.NewAdminServiceClient(c.client(false))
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
