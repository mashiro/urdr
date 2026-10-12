package postgres_test

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/pgtest"
	"github.com/mashiro/urdr/postgres"
)

// Many transactions take positions and commit in a random order while a
// background projection follows: it must see every event exactly once, each
// stream's in version order, and every event of a transaction together.
func TestBackgroundProjectionSeesEveryEventOnceInOrderUnderInterleavedCommits(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := postgres.New(pgtest.Pool(t))
	db := store.DB()
	app := urdr.New(store)
	accounts := urdr.NewStream[account, *testv1.AccountEvent](app, "account")
	type seenEvent struct {
		stream  string
		version uint64
	}
	var mu sync.Mutex
	var seen []seenEvent
	projection := urdr.NewBackground(app, "seen")
	urdr.On(projection, accounts, func(_ context.Context, _ *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, seenEvent{e.ID, e.Version})
		return nil
	})
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go app.Run(runCtx)

	data, err := proto.Marshal(testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 1}.Build()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	const writers, rounds, perTx = 8, 15, 2
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for w := range writers {
		wg.Go(func() {
			stream := fmt.Sprintf("w%d", w)
			version := 0
			for range rounds {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					errs <- err
					return
				}
				for range perTx {
					version++
					if _, err := tx.ExecContext(ctx, `
						INSERT INTO urdr_events (stream_type, stream_id, version, event, data)
						VALUES ('account', $1, $2, 'deposited', $3)`, stream, version, data); err != nil {
						errs <- err
						return
					}
				}
				// Hold the positions a while, so later ones commit first.
				time.Sleep(time.Duration(rand.IntN(20)) * time.Millisecond)
				if _, err := tx.ExecContext(ctx, `SELECT pg_notify('urdr', '')`); err != nil {
					errs <- err
					return
				}
				if err := tx.Commit(); err != nil {
					errs <- err
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	want := writers * rounds * perTx
	deadline := time.Now().Add(20 * time.Second)
	for {
		mu.Lock()
		n := len(seen)
		mu.Unlock()
		if n >= want || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	next := map[string]uint64{}
	for i, e := range seen {
		if e.version != next[e.stream]+1 {
			t.Fatalf("event %d: %s version %d after version %d (seen %v)", i, e.stream, e.version, next[e.stream], seen)
		}
		next[e.stream] = e.version
	}
	if len(seen) != want {
		t.Errorf("seen %d events, want %d", len(seen), want)
	}
}
