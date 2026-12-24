package urdrtest_test

import (
	"context"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	"github.com/mashiro/urdr/internal/testutil/remotetest"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/tests/viewtest"
	"github.com/mashiro/urdr/urdrtest"
)

type memoryStorage struct{ *urdrtest.Cluster }

func (s memoryStorage) Open(context.Context) (urdr.Cell, error) {
	c, err := s.Reopen()
	if err != nil {
		return nil, err
	}
	return c, nil
}

func (s memoryStorage) Recover(context.Context) (recovery.Storage, error) { return s.Recovery(), nil }

func (s memoryStorage) Backup(*testing.T) func() celltest.Storage {
	restore := s.Cluster.Backup()
	return func() celltest.Storage { return memoryStorage{restore()} }
}

func TestRestore(t *testing.T) {
	remotetest.RunRestore(t, func(*testing.T) celltest.Storage { return memoryStorage{urdrtest.NewCluster()} })
}

func TestTrackedViewBranches(t *testing.T) {
	viewtest.RunBranches(t, true, func(*testing.T) celltest.Storage { return memoryStorage{urdrtest.NewCluster()} })
}

func TestTokenExpiry(t *testing.T) {
	const lifetime = 500 * time.Millisecond
	remotetest.CheckTokenExpiry(t, lifetime, func(*testing.T) (urdr.Cell, error) {
		return urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{TokenLifetime: lifetime}), nil
	})
}
