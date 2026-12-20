//go:build fdb

package urdr_test

import (
	"crypto/rand"
	"testing"

	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/foundationdb"
)

func TestEmbeddedFDB(t *testing.T) {
	for name, scenario := range map[string]func(*testing.T, *fixture){
		"readAdminEvents":      readAdminEvents,
		"serveAdmin":           serveAdmin,
		"resumeSubscription":   resumeSubscription,
		"subscribeAfterDelete": subscribeAfterDelete,
		"publishEvents":        publishEvents,
		"sendOnce":             sendOnce,
		"newEventsOnly":        newEventsOnly,
		"retryBatch":           retryBatch,
		"failedRequest":        failedRequest,
		"runSchedule":          runSchedule,
		"unique":               uniqueTransfer,
		"release":              uniqueRelease,
		"atomic":               atomicTransfer,
		"steps":                stepsTimers,
		"pause":                pauseRestart,
		"redelivery":           func(t *testing.T, f *fixture) { testInterruptedDelivery(t, false, f) },
		"batch":                func(t *testing.T, f *fixture) { testInterruptedDelivery(t, true, f) },
	} {
		t.Run(name, func(t *testing.T) {
			domain := rand.Text()
			open := func() store.Store {
				s, err := foundationdb.OpenStore("/tmp/4500.cluster", domain, domain, 4)
				if err != nil {
					t.Fatal(err)
				}
				return s
			}
			scenario(t, newFixtureFor(nil, open))
		})
	}
}
