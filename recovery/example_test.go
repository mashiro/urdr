package recovery_test

import (
	"context"
	"fmt"
	"log"

	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/urdrtest"
)

// Open the storage with postgres.OpenRecovery or foundationdb.OpenRecovery. Run
// Resume by itself, after you know what happened after the backup.
func Example() {
	ctx := context.Background()
	storage := urdrtest.NewCluster().Recovery()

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
