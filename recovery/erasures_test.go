package recovery_test

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/recovery"
)

func visited(t *testing.T, l recovery.ErasureLedger) map[string]recovery.ErasureResult {
	t.Helper()
	out := map[string]recovery.ErasureResult{}
	if err := l.VisitErasures(t.Context(), func(e recovery.Erasure, r recovery.ErasureResult) error {
		if _, twice := out[e.Source+"/"+e.Operation]; twice {
			t.Error("visited twice:", e)
		}
		out[e.Source+"/"+e.Operation] = r
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestErasureDirectory(t *testing.T) {
	t.Parallel()
	ctx, dir := t.Context(), t.TempDir()
	d := recovery.ErasureDirectory(dir)
	want := func(what string, err error, code connect.Code) {
		t.Helper()
		if code == 0 && err != nil || code != 0 && connect.CodeOf(err) != code {
			t.Errorf("%s: %v, want %v", what, err, code)
		}
	}
	e := recovery.Erasure{Source: "cell", Epoch: recovery.NewEpoch(), Operation: "one", StreamType: "account", StreamID: "1", Views: []string{"ledger"}}
	want("an erasure that is not prepared", d.FinishErasure(ctx, e, recovery.ErasureDecided), connect.CodeNotFound)
	want("prepare", d.PrepareErasure(ctx, e), 0)
	want("prepare again", d.PrepareErasure(ctx, e), 0)
	other := e
	other.Operation = "two"
	want("the other operation", d.PrepareErasure(ctx, other), 0)
	elsewhere := e
	elsewhere.Source, elsewhere.Views = "another cell", nil
	want("the ID in another Cell", d.PrepareErasure(ctx, elsewhere), 0)
	want("the end in another Cell", d.FinishErasure(ctx, elsewhere, recovery.ErasureAborted), 0)
	for name, change := range map[string]func(*recovery.Erasure){
		"epoch":  func(e *recovery.Erasure) { e.Epoch = recovery.NewEpoch() },
		"stream": func(e *recovery.Erasure) { e.StreamID = "2" },
		"type":   func(e *recovery.Erasure) { e.StreamType = "card" },
		"views":  func(e *recovery.Erasure) { e.Views = nil },
	} {
		changed := e
		change(&changed)
		want("prepare with another "+name, d.PrepareErasure(ctx, changed), connect.CodeAlreadyExists)
		want("finish with another "+name, d.FinishErasure(ctx, changed, recovery.ErasureDecided), connect.CodeAlreadyExists)
	}
	want("no result", d.FinishErasure(ctx, e, recovery.ErasurePreparing), connect.CodeInvalidArgument)
	want("the end", d.FinishErasure(ctx, e, recovery.ErasureDecided), 0)
	want("the end again", d.FinishErasure(ctx, e, recovery.ErasureDecided), 0)
	want("another end", d.FinishErasure(ctx, e, recovery.ErasureAborted), connect.CodeAlreadyExists)
	want("prepare after the end", d.PrepareErasure(ctx, e), connect.CodeAlreadyExists)
	want("abort", d.FinishErasure(ctx, other, recovery.ErasureAborted), 0)

	all := map[string]recovery.ErasureResult{"cell/one": recovery.ErasureDecided, "cell/two": recovery.ErasureAborted, "another cell/one": recovery.ErasureAborted}
	if got := visited(t, d); !maps.Equal(got, all) {
		t.Errorf("visited %v, want %v", got, all)
	}
	stop := errors.New("stop")
	if err := d.VisitErasures(ctx, func(recovery.Erasure, recovery.ErasureResult) error { return stop }); !errors.Is(err, stop) {
		t.Error("the visit went on:", err)
	}
	if err := d.VisitErasures(ctx, func(got recovery.Erasure, _ recovery.ErasureResult) error {
		if got.Source == e.Source && got.Operation == e.Operation && !reflect.DeepEqual(got, e) {
			t.Errorf("visited %+v, want %+v", got, e)
		}
		return nil
	}); err != nil {
		t.Error(err)
	}

	for _, bad := range []recovery.Erasure{{}, {Source: "cell", Epoch: "x y", Operation: "a", StreamType: "b", StreamID: "c"}} {
		want("an incomplete erasure", d.PrepareErasure(ctx, bad), connect.CodeInvalidArgument)
	}
	want("a relative path", recovery.ErasureDirectory("ledger").PrepareErasure(ctx, e), connect.CodeInvalidArgument)
	if err := recovery.ErasureDirectory(filepath.Join(dir, "none")).PrepareErasure(ctx, e); !errors.Is(err, os.ErrNotExist) {
		t.Error("a directory that does not exist:", err)
	}
	ended, cancel := context.WithCancel(ctx)
	cancel()
	if err := d.PrepareErasure(ended, e); !errors.Is(err, context.Canceled) {
		t.Error("an ended call:", err)
	}
}

// Nobody can say what a damaged ledger does not know.
func TestErasureDirectoryRefusesDamage(t *testing.T) {
	t.Parallel()
	for name, damage := range map[string]func(dir string, entry, end string) error{
		"cut": func(dir, entry, _ string) error { return os.Truncate(filepath.Join(dir, entry), 40) },
		"renamed": func(dir, entry, _ string) error {
			return os.Rename(filepath.Join(dir, entry), filepath.Join(dir, "erasure-1"))
		},
		"result alone": func(dir, entry, _ string) error { return os.Remove(filepath.Join(dir, entry)) },
		"result cut":   func(dir, _, end string) error { return os.Truncate(filepath.Join(dir, end), 3) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			d := recovery.ErasureDirectory(dir)
			e := recovery.Erasure{Source: "cell", Epoch: recovery.NewEpoch(), Operation: "one", StreamType: "account", StreamID: "1"}
			if err := errors.Join(d.PrepareErasure(t.Context(), e), d.FinishErasure(t.Context(), e, recovery.ErasureDecided)); err != nil {
				t.Fatal(err)
			}
			files, err := filepath.Glob(filepath.Join(dir, "erasure-*"))
			if err != nil || len(files) != 2 {
				t.Fatal(files, err)
			}
			if err := damage(dir, filepath.Base(files[0]), filepath.Base(files[1])); err != nil {
				t.Fatal(err)
			}
			err = d.VisitErasures(t.Context(), func(recovery.Erasure, recovery.ErasureResult) error { return nil })
			if connect.CodeOf(err) != connect.CodeDataLoss {
				t.Error("the visit:", err)
			}
		})
	}
}

func TestErasureDirectoryKeepsOneResult(t *testing.T) {
	t.Parallel()
	d := recovery.ErasureDirectory(t.TempDir())
	e := recovery.Erasure{Source: "cell", Epoch: recovery.NewEpoch(), Operation: "one", StreamType: "account", StreamID: "1"}
	var group sync.WaitGroup
	var decided, aborted atomic.Int64
	for i := range 16 {
		group.Go(func() {
			result, won := recovery.ErasureDecided, &decided
			if i%2 == 0 {
				result, won = recovery.ErasureAborted, &aborted
			}
			if err := d.PrepareErasure(t.Context(), e); err != nil && connect.CodeOf(err) != connect.CodeAlreadyExists {
				t.Error(err)
			}
			if err := d.FinishErasure(t.Context(), e, result); err == nil {
				won.Add(1)
			} else if connect.CodeOf(err) != connect.CodeAlreadyExists {
				t.Error(err)
			}
		})
	}
	group.Wait()
	if (decided.Load() == 0) == (aborted.Load() == 0) {
		t.Errorf("%d calls decided and %d aborted", decided.Load(), aborted.Load())
	}
}
