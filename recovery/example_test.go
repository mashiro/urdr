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
// each step by itself, because the answers take time outside this program.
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
	for _, question := range report.Questions {
		fmt.Println("answer:", question)
	}

	// An operator answers the questions about the report that they read.
	approval := recovery.Approval{
		Epoch: epoch, Digest: report.Digest(), Operator: "alice",
		Evidence: map[recovery.Question]string{
			recovery.Deletions:  "ticket 12: no account was deleted after the backup",
			recovery.Decisions:  "ticket 12: no skip or pause after the backup",
			recovery.Sends:      "ticket 13: compared the payment provider's log",
			recovery.Schedules:  "ticket 13: scheduled three reminders under new IDs",
			recovery.ReadModels: "ticket 14: rebuilt the search index",
		},
	}
	if err := storage.Resume(ctx, approval); err != nil {
		log.Fatal(err)
	}
	fmt.Println("open")
	// Output:
	// problems: 0
	// answer: deletions
	// answer: decisions
	// answer: sends
	// answer: schedules
	// answer: read-models
	// open
}
