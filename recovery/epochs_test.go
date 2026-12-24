package recovery_test

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/urdrtest"
)

func TestEpochDirectory(t *testing.T) {
	dir := recovery.EpochDirectory(t.TempDir())
	ctx := t.Context()
	epoch := recovery.NewEpoch()
	if ok, err := dir.Activate(ctx, epoch); ok || err == nil {
		t.Fatal("activated an unreserved epoch")
	}
	for _, claim := range []func(context.Context, string) (bool, error){dir.Reserve, dir.Activate} {
		results := make(chan bool, 8)
		for range cap(results) {
			go func() {
				ok, err := claim(ctx, epoch)
				if err != nil {
					t.Error(err)
				}
				results <- ok
			}()
		}
		won := 0
		for range cap(results) {
			if <-results {
				won++
			}
		}
		if won != 1 {
			t.Fatalf("%d claims", won)
		}
	}
	if ok, err := dir.Reserve(ctx, epoch); err != nil || ok {
		t.Fatalf("reused %v %v", ok, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := dir.Reserve(cancelled, recovery.NewEpoch()); err == nil {
		t.Error("cancelled")
	}
	if _, err := dir.Reserve(ctx, "../outside"); err == nil {
		t.Error("invalid name")
	}
}

type lostEpochReply struct {
	recovery.EpochRegistry
}

func (r lostEpochReply) Reserve(ctx context.Context, epoch string) (bool, error) {
	ok, err := r.EpochRegistry.Reserve(ctx, epoch)
	if err == nil && ok {
		return false, context.DeadlineExceeded
	}
	return ok, err
}

func (r lostEpochReply) Activate(ctx context.Context, epoch string) (bool, error) {
	ok, err := r.EpochRegistry.Activate(ctx, epoch)
	if err == nil && ok {
		return false, context.DeadlineExceeded
	}
	return ok, err
}

func TestALostRegistryReplyDoesNotPermitReuse(t *testing.T) {
	c := urdrtest.NewCluster()
	ctx := t.Context()
	epochs := recovery.EpochDirectory(t.TempDir())
	missing := c.Recovery(nil)
	if err := missing.Isolate(ctx, recovery.NewEpoch()); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("no registry: %v", err)
	}
	lost := c.Recovery(lostEpochReply{epochs})
	db := c.Recovery(epochs)
	epoch := recovery.NewEpoch()
	if err := lost.Isolate(ctx, epoch); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if err := db.Isolate(ctx, epoch); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("spent reservation: %v", err)
	}
	isolate := func() recovery.Approval {
		t.Helper()
		if err := db.Isolate(ctx, recovery.NewEpoch()); err != nil {
			t.Fatal(err)
		}
		report, err := db.Inspect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		a := recovery.Approval{Epoch: report.Epoch, Digest: report.Digest(), Operator: "operator", Evidence: map[recovery.Question]string{}}
		for _, q := range report.Questions {
			a.Evidence[q] = "test"
		}
		return a
	}
	a := isolate()
	if err := lost.Resume(ctx, a); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if err := db.Resume(ctx, a); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("spent approval: %v", err)
	}
	if _, err := c.Reopen(); err == nil {
		t.Fatal("opened after losing activation")
	}
	if err := db.Resume(ctx, isolate()); err != nil {
		t.Fatal(err)
	}
}
