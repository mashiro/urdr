package urdr

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"sync"

	"go.opentelemetry.io/otel/metric"
)

// ErrClosed is returned by Serve once Close has been called.
var ErrClosed = errors.New("urdr: App closed")

// lifecycle tracks an App's Run and Serve calls and what Close releases.
type lifecycle struct {
	mu     sync.Mutex
	closed bool
	active sync.WaitGroup
	// stopping ends when Close begins, which ends every call's context.
	stopping context.Context
	stop     context.CancelFunc
	closers  []io.Closer
	status   metric.Registration
	once     sync.Once
}

func (a *App) initLifecycle() {
	a.life.stopping, a.life.stop = context.WithCancel(context.Background())
}

// WithCloser hands c to the App, which closes it in Close after its Run and
// Serve calls have returned. Closers close in the reverse order of the
// options. Use it in an opener that returns an App owning its storage, as
// package backend's do.
func WithCloser(c io.Closer) Option {
	if c == nil {
		panic("urdr: WithCloser(nil)")
	}
	return func(a *App) { a.life.closers = append(a.life.closers, c) }
}

// Close stops the App and releases what it owns. It ends the contexts of
// the App's Run and Serve calls, waits for them to return, stops reporting
// metrics and then closes what was handed to it with WithCloser. Storage
// passed to New, NewCluster, Connect or ConnectClient stays the caller's.
//
// Close is safe to call more than once and from several goroutines. The
// first call returns the closers' errors joined; later calls wait for it to
// finish and return nil, as database/sql.DB.Close does. Afterwards Run
// returns at once and Serve returns ErrClosed. Commands and reads go to the
// storage as before, which fails if Close closed it. Do not call Close from
// the App's own handlers: it waits for them to return. On a nil App, Close
// returns an error wrapping fs.ErrInvalid, as os.File does.
func (a *App) Close() error {
	if a == nil {
		return fmt.Errorf("urdr: Close of a nil App: %w", fs.ErrInvalid)
	}
	var err error
	a.life.once.Do(func() { err = a.close() })
	return err
}

func (a *App) close() error {
	a.life.mu.Lock()
	a.life.closed = true
	a.life.mu.Unlock()
	a.life.stop()
	a.life.active.Wait()
	var errs []error
	if a.life.status != nil {
		errs = append(errs, a.life.status.Unregister())
	}
	for _, c := range slices.Backward(a.life.closers) {
		errs = append(errs, c.Close())
	}
	return errors.Join(errs...)
}

// enter registers a Run or Serve call. It returns the call's context, which
// also ends when Close begins, and the function that ends the call, or false
// once Close has begun.
func (a *App) enter(ctx context.Context) (context.Context, func(), bool) {
	a.life.mu.Lock()
	defer a.life.mu.Unlock()
	if a.life.closed {
		return ctx, nil, false
	}
	a.life.active.Add(1)
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(a.life.stopping, cancel)
	return ctx, func() {
		stop()
		cancel()
		a.life.active.Done()
	}, true
}
