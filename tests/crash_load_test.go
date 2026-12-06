//go:build unix

package urdr_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/urdrtest"
)

// The load a child process runs until it is killed (crashUnderLoad), and
// what it reads: the round, and the file it logs its commands to.
const (
	crashUnderLoad = "load"
	envCrashRound  = "URDR_CRASH_ROUND"
	envCrashLog    = "URDR_CRASH_LOG"
	// envCrashRounds says how many times TestCrashesUnderLoad kills the
	// application: mise run crash sets it; without it the test is skipped.
	envCrashRounds = "URDR_TEST_CRASH_ROUNDS"
)

// loadAccounts are the accounts the load deposits on and transfers
// between; the mailer reacts to their deposits.
var loadAccounts = []string{"a", "b", "c", "d", "e"}

// runLoad sends deposits and transfers with command ids from four
// workers, logging each before it is sent and its outcome once it
// returns, while the application's background work runs, until the
// process is killed.
func runLoad(ctx context.Context, a *crashApp, round, logPath string) error {
	logf, err := os.OpenFile(logPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	var mu sync.Mutex
	logLine := func(format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		// One write each, so that a killed process leaves no half line.
		_, _ = logf.WriteString(fmt.Sprintf(format, args...) + "\n")
	}
	go a.app.Run(ctx)
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			for i := 0; ctx.Err() == nil; i++ {
				id := fmt.Sprintf("r%s-w%d-%d", round, w, i)
				from, to := loadAccounts[(w+i)%len(loadAccounts)], loadAccounts[(w+i+1)%len(loadAccounts)]
				amount := int64(i%7 + 1)
				var err error
				if i%3 == 2 {
					logLine("sent %s transfer %s %s %d", id, from, to, amount)
					_, err = a.transfer.Execute(ctx, withID(transferReq(from, to, amount), id))
				} else {
					logLine("sent %s deposit %s - %d", id, from, amount)
					_, err = a.deposit.Execute(ctx, withID(depositReq(from, amount), id))
				}
				switch ce := new(connect.Error); {
				case err == nil:
					logLine("ok %s", id)
				case errors.As(err, &ce) && engine.IsDecision(ce.Code()):
					logLine("rejected %s %d", id, ce.Code())
				default:
					logLine("failed %s %d", id, connect.CodeOf(err))
				}
			}
		})
	}
	wg.Wait()
	return ctx.Err()
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// sentCommand is a command the load logged.
type sentCommand struct {
	id, kind, from, to string
	amount             int64
	// acked is what its client got: "" (nothing), "ok", or the code of a
	// rejection; failed is the code of an error that is not a decision.
	acked, failed string
}

func readLoadLog(t *testing.T, path string) []*sentCommand {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var sent []*sentCommand
	byID := map[string]*sentCommand{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		switch fields[0] {
		case "sent":
			amount, err := strconv.ParseInt(fields[5], 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			c := &sentCommand{id: fields[1], kind: fields[2], from: fields[3], to: fields[4], amount: amount}
			sent = append(sent, c)
			byID[c.id] = c
		case "ok":
			byID[fields[1]].acked = "ok"
		case "rejected":
			byID[fields[1]].acked = fields[2]
		case "failed":
			byID[fields[1]].failed = fields[2]
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return sent
}

// The application is killed again and again while it runs commands,
// reactions and timers, then run once more with every command sent again
// by its id, as a client retrying would. Every command has run once, as
// its client was told if it was; the inline projection matches the
// events; every deposit was reacted to, with its mail sent at least once
// under its idempotency key and its command sent once; nothing failed.
func TestCrashesUnderLoad(t *testing.T) {
	rounds, _ := strconv.Atoi(os.Getenv(envCrashRounds))
	if rounds == 0 {
		t.Skip("mise run crash runs it")
	}
	// One adapter after another: each round's time is the load's.
	for _, kind := range crashStores {
		t.Run(kind, func(t *testing.T) { crashesUnderLoad(t, newCrashed(t, kind), rounds) })
	}
}

func crashesUnderLoad(t *testing.T, c *crashed, rounds int) {
	logPath := filepath.Join(t.TempDir(), "commands")
	for round := range rounds {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^$")
		cmd.Env = append(os.Environ(), envCrashAt+"="+crashUnderLoad, envCrashStore+"="+c.kind, envCrashDB+"="+c.dsn, envCrashMails+"="+c.mails,
			envCrashRound+"="+strconv.Itoa(round), envCrashLog+"="+logPath)
		var out strings.Builder
		cmd.Stdout, cmd.Stderr = &out, &out
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Duration(150+rand.IntN(600)) * time.Millisecond)
		if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
		err := cmd.Wait()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || !exit.Sys().(syscall.WaitStatus).Signaled() {
			t.Fatalf("round %d: the child process ended with %v before it was killed:\n%s", round, err, out.String())
		}
	}
	sent := readLoadLog(t, logPath)
	acked, failed := 0, map[string]int{}
	for _, s := range sent {
		switch {
		case s.acked != "":
			acked++
		case s.failed != "":
			failed[connect.Code(must(strconv.Atoi(s.failed))).String()]++
		}
	}
	t.Logf("%d rounds: %d commands sent, %d decided, failed %v, the rest cut short", rounds, len(sent), acked, failed)

	// The killed processes' claims on scheduled commands run out.
	if _, err := c.db.ExecContext(t.Context(), `UPDATE urdr_schedule SET retry_at = NULL`); err != nil {
		t.Fatal(err)
	}
	a := c.app(20 * time.Millisecond)
	urdrtest.Run(t, a.app)
	ctx := t.Context()
	for _, s := range sent {
		var err error
		if s.kind == "transfer" {
			_, err = a.transfer.Execute(ctx, withID(transferReq(s.from, s.to, s.amount), s.id))
		} else {
			_, err = a.deposit.Execute(ctx, withID(depositReq(s.from, s.amount), s.id))
		}
		code := connect.CodeOf(err)
		switch {
		case err != nil && !engine.IsDecision(code):
			t.Fatalf("%s sent again: %v", s.id, err)
		case s.acked == "ok" && err != nil:
			t.Errorf("%s was accepted, and sent again it is rejected: %v", s.id, err)
		case s.acked != "" && s.acked != "ok" && strconv.Itoa(int(code)) != s.acked:
			t.Errorf("%s was rejected with %s, and sent again it gets %v", s.id, s.acked, err)
		}
	}
	// The mailer reacts to one event at a time and is far behind after
	// the rounds: wait for it longer than Settle does.
	for deadline := time.Now().Add(5 * time.Minute); ; time.Sleep(100 * time.Millisecond) {
		s, err := a.app.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if behind := s.Reactors[0].Behind; behind == 0 {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("the mailer is still %d events behind", behind)
		}
	}
	urdrtest.Settle(t, a.app)
	eventually(t, "every timer runs", func() bool { return c.count(t, `SELECT count(*) FROM urdr_schedule`) == 0 })
	urdrtest.Settle(t, a.app)

	// Each accepted command appended its events once: one, or two for a
	// transfer; its outcome names its last event.
	events := c.count(t, `SELECT count(*) FROM urdr_events`)
	want := c.count(t, `SELECT coalesce(sum(CASE WHEN command = 'urdrtest.v1.TransferRequest' THEN 2 ELSE 1 END), 0)
		FROM urdr_commands WHERE rejection IS NULL`)
	if events != want {
		t.Errorf("%d events, want %d from the accepted commands", events, want)
	}
	if n := c.count(t, `SELECT count(*) FROM urdr_commands c WHERE rejection IS NULL
		AND NOT EXISTS (SELECT 1 FROM urdr_events e WHERE e.position = c.position)`); n != 0 {
		t.Errorf("%d accepted outcomes name no event", n)
	}
	if n := c.count(t, `SELECT count(*) FROM urdr_commands WHERE `+c.keyColumn()+` LIKE 'app/%'`); n != len(sent) {
		t.Errorf("%d outcomes of the load's commands, want %d", n, len(sent))
	}
	if n := c.count(t, `SELECT (SELECT count(*) FROM urdr_failures) + (SELECT count(*) FROM urdr_skipped)`); n != 0 {
		t.Errorf("%d failures or skipped events are recorded, want none", n)
	}
	if n := c.count(t, `SELECT count(*) FROM urdr_steps`); n != 0 {
		t.Errorf("%d steps are recorded once every reaction succeeded, want none", n)
	}

	// The inline projection matches the events, and every deposit on the
	// load's accounts was copied once and mailed, in a step too.
	receipts := map[string]bool{}
	for _, m := range mails(t, c.mails) {
		receipts[m] = true
	}
	notices := map[string]bool{}
	for _, m := range mails(t, noticesPath(c.mails)) {
		notices[m] = true
	}
	var deposited int64
	var unmailed []uint64
	for _, id := range loadAccounts {
		history, err := a.accounts.History(ctx, id, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range history.Events {
			if d := e.Event.GetDeposited(); d != nil {
				deposited += d.GetAmount()
				if !receipts[e.IdempotencyKey("receipt")] {
					t.Errorf("the deposit at %d was not mailed", e.Position)
					unmailed = append(unmailed, e.Position)
				}
				if !notices[e.IdempotencyKey("notice")] {
					t.Errorf("the step of the deposit at %d was not done", e.Position)
				}
			}
		}
	}
	var copied int64
	for _, id := range loadAccounts {
		copied += c.balance(t, "copy-"+id)
		state, _, err := a.accounts.StateAt(ctx, id, 0)
		if err != nil {
			t.Fatal(err)
		}
		if got := c.balance(t, id); got != state.Balance {
			t.Errorf("%s: the inline projection has %d, the events make %d", id, got, state.Balance)
		}
	}
	if copied != deposited {
		t.Errorf("copies hold %d, want the %d deposited", copied, deposited)
	}
	if len(unmailed) > 0 || copied != deposited {
		c.logPassedOver(t, unmailed)
	}
}

// logPassedOver logs what the database holds about the deposits the mailer
// passed over without mailing them, before the test's database is dropped:
// every follower's position and the passed-over events' order.
func (c *crashed) logPassedOver(t *testing.T, positions []uint64) {
	t.Helper()
	sqlite := c.kind == crashSQLite
	dump := func(query string, args ...any) {
		rows, err := c.db.QueryContext(t.Context(), query, args...)
		if err != nil {
			t.Logf("%s: %v", query, err)
			return
		}
		defer func() { _ = rows.Close() }()
		cols, _ := rows.Columns()
		t.Logf("%v", cols)
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Logf("%v", err)
				return
			}
			for i, v := range vals {
				if b, ok := v.([]byte); ok {
					vals[i] = string(b)
				}
			}
			t.Logf("%v", vals)
		}
	}
	switch {
	case sqlite:
		dump(`SELECT name, position FROM urdr_projections ORDER BY name`)
	case c.onDefault():
		dump(`SELECT name, seq, position FROM urdr_projections ORDER BY name`)
		dump(`SELECT * FROM urdr_log`)
	default:
		dump(`SELECT name, tx_id::text, position FROM urdr_projections ORDER BY name`)
		dump(`SELECT pg_snapshot_xmin(pg_current_snapshot())::text AS horizon`)
	}
	dump(`SELECT * FROM urdr_failures`)
	dump(`SELECT * FROM urdr_skipped`)
	dump(`SELECT * FROM urdr_requests`)
	if len(positions) > 20 {
		positions = append(positions[:10:10], positions[len(positions)-10:]...)
	}
	for _, p := range positions {
		switch {
		case sqlite:
			dump(`SELECT position, stream_type, stream_id, version, recorded_at FROM urdr_events WHERE position = ?`, int64(p))
		case c.onDefault():
			dump(c.q(`SELECT position, seq, stream_type, stream_id, version, recorded_at FROM urdr_events WHERE position = $1`), int64(p))
		default:
			dump(`SELECT position, tx_id::text, stream_type, stream_id, version, recorded_at FROM urdr_events WHERE position = $1`, int64(p))
		}
	}
}
