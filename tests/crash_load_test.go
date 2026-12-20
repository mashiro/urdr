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
	"github.com/mashiro/urdr/store"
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
// its client was told if it was; the transaction callback matches the
// events; every deposit was reacted to, with its mail sent at least once
// under its idempotency key and its command sent once; nothing failed.
func TestCrashesUnderLoad(t *testing.T) {
	rounds, _ := strconv.Atoi(os.Getenv(envCrashRounds))
	if rounds == 0 {
		t.Skip("mise run crash runs it")
	}
	t.Run("cell-before-ack", crashCellBeforeAck)
	crashesUnderLoad(t, newCrashed(t), rounds)
}

func crashesUnderLoad(t *testing.T, c *crashed, rounds int) {
	logPath := filepath.Join(t.TempDir(), "commands")
	for round := range rounds {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^$")
		cmd.Env = append(os.Environ(), envCrashAt+"="+crashUnderLoad, envCrashDB+"="+c.dsn, envCrashMails+"="+c.mails,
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
	// The processes killed went on without a round's read in both ways:
	// the test is of them too.
	ways := map[string]int{}
	for _, way := range mails(t, c.mails+takenAfter) {
		ways[way]++
	}
	t.Logf("the killed processes passed events %d times and reacted with no read %d times", ways[wayPassed], ways[wayNoRead])
	if ways[wayPassed] == 0 || ways[wayNoRead] == 0 {
		t.Errorf("the killed processes passed events %d times and reacted with no read %d times, want both", ways[wayPassed], ways[wayNoRead])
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
	if _, err := c.db.Exec(t.Context(), `UPDATE urdr_schedule SET next_at = due_at, claim_until = NULL`); err != nil {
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
			t.Fatalf("%s sent again: %v (cause: %v)", s.id, err, errors.Unwrap(err))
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
		var behind uint64
		for _, r := range s.Reactors {
			behind += uint64(r.Behind)
		}
		if behind == 0 {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("the reactors are still %d events behind", behind)
		}
	}
	urdrtest.Settle(t, a.app)
	eventually(t, "every timer runs", func() bool { return c.count(t, `SELECT count(*) FROM urdr_schedule`) == 0 })
	urdrtest.Settle(t, a.app)

	// Each accepted command appended its events once: one, or two for a
	// transfer; its outcome records a non-empty consistency token.
	events := c.count(t, `SELECT count(*) FROM urdr_events`)
	want := c.count(t, `SELECT coalesce(sum(CASE WHEN command = 'urdrtest.v1.TransferRequest' THEN 2 ELSE 1 END), 0)
		FROM urdr_commands WHERE rejection IS NULL`)
	if events != want {
		t.Errorf("%d events, want %d from the accepted commands", events, want)
	}
	if n := c.count(t, `SELECT count(*) FROM urdr_commands WHERE rejection IS NULL AND token = ''`); n != 0 {
		t.Errorf("%d accepted outcomes have an empty token", n)
	}
	if n := c.count(t, `SELECT count(*) FROM urdr_commands WHERE key LIKE 'app/%'`); n != len(sent) {
		t.Errorf("%d outcomes of the load's commands, want %d", n, len(sent))
	}
	if n := c.count(t, `SELECT (SELECT count(*) FROM urdr_failures) + (SELECT count(*) FROM urdr_skipped)`); n != 0 {
		t.Errorf("%d failures or skipped events are recorded, want none", n)
	}
	if n := c.count(t, `SELECT count(*) FROM urdr_steps`); n != 0 {
		t.Errorf("%d steps are recorded once every reaction succeeded, want none", n)
	}

	// The transaction callback matches the events, and every deposit on the
	// load's accounts was copied once and mailed, in a step too.
	receipts := map[string]bool{}
	for _, m := range mails(t, c.mails) {
		receipts[m] = true
	}
	notices := map[string]bool{}
	for _, m := range mails(t, noticesPath(c.mails)) {
		notices[m] = true
	}
	audits := map[string]bool{}
	for _, m := range mails(t, auditsPath(c.mails)) {
		audits[m] = true
	}
	var deposited int64
	var unmailed []store.EventKey
	for _, id := range loadAccounts {
		history, err := a.accounts.History(ctx, id, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range history.Events {
			if d := e.Event.GetDeposited(); d != nil {
				deposited += d.GetAmount()
				if !receipts[e.IdempotencyKey("receipt")] {
					t.Errorf("the deposit at %s was not mailed", e.Position)
					unmailed = append(unmailed, tokenKey(t, e.Position))
				}
				if !audits[e.IdempotencyKey("audit")] {
					t.Errorf("the deposit at %s was passed by the reactor that takes the deposits alone", e.Position)
				}
				if !notices[e.IdempotencyKey("notice")] {
					t.Errorf("the step of the deposit at %s was not done", e.Position)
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
			t.Errorf("%s: the transaction callback has %d, the events make %d", id, got, state.Balance)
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
// passed over without mailing them, before the test's database is dropped.
func (c *crashed) logPassedOver(t *testing.T, keys []store.EventKey) {
	t.Helper()
	dump := func(query string, args ...any) {
		rows, err := c.db.Query(t.Context(), query, args...)
		if err != nil {
			t.Logf("%s: %v", query, err)
			return
		}
		defer rows.Close()
		fds := rows.FieldDescriptions()
		cols := make([]string, len(fds))
		for i, fd := range fds {
			cols[i] = string(fd.Name)
		}
		t.Logf("%v", cols)
		for rows.Next() {
			vals, err := rows.Values()
			if err != nil {
				t.Logf("%v", err)
				return
			}
			t.Logf("%v", vals)
		}
	}
	dump(`SELECT name, shard, seq FROM urdr_followers ORDER BY name, shard`)
	dump(`SELECT * FROM urdr_failures`)
	dump(`SELECT * FROM urdr_skipped`)
	dump(`SELECT * FROM urdr_requests`)
	if len(keys) > 20 {
		keys = append(keys[:10:10], keys[len(keys)-10:]...)
	}
	for _, k := range keys {
		dump(`SELECT shard, seq, stream_type, stream_id, version, recorded_at FROM urdr_events WHERE shard = $1 AND seq = $2`, k.Shard, int64(k.Seq))
	}
}
