package recovery_test

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/urdrtest"
)

// Open the storage with postgres.OpenRecovery or foundationdb.OpenRecovery. Run
// Resume by itself, after you know what happened after the backup.
func Example() {
	ctx := context.Background()
	// This example uses a temporary directory. In production, keep one
	// durable directory across every restore of this source.
	dir, err := os.MkdirTemp("", "epochs")
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	storage := urdrtest.NewCluster().Recovery(recovery.EpochDirectory(dir))

	// Keep the epoch in the record of the recovery, to repeat a failed call.
	epoch := recovery.NewEpoch()
	if err := storage.Isolate(ctx, epoch); err != nil {
		log.Fatal(err)
	}

	report, err := storage.Inspect(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("problems:", len(report.Problems))

	// Before this step, find out what happened after the backup.
	if err := storage.Resume(ctx, epoch); err != nil {
		log.Fatal(err)
	}
	fmt.Println("open")
	// Output:
	// problems: 0
	// open
}
