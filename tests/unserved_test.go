package urdr_test

import (
	"context"
	"sync/atomic"
	"testing"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// balanced sends each call to the next server.
type balanced struct {
	servers []urdrv1connect.CommandServiceClient
	calls   atomic.Int64
}

func (b *balanced) next() urdrv1connect.CommandServiceClient {
	return b.servers[int(b.calls.Add(1)-1)%len(b.servers)]
}

func (b *balanced) PrepareCommand(ctx context.Context, r *urdrv1.PrepareCommandRequest) (*urdrv1.PrepareCommandResponse, error) {
	return b.next().PrepareCommand(ctx, r)
}

func (b *balanced) LookupCommand(ctx context.Context, r *urdrv1.LookupCommandRequest) (*urdrv1.LookupCommandResponse, error) {
	return b.next().LookupCommand(ctx, r)
}

func (b *balanced) ExecuteCommand(ctx context.Context, r *urdrv1.ExecuteCommandRequest) (*urdrv1.ExecuteCommandResponse, error) {
	return b.next().ExecuteCommand(ctx, r)
}

// While servers that do not serve the command in this way run beside one that
// does, no call fails. Every call reaches three of the others first.
func TestAClientFindsTheServerThatServesTheCommand(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	old := oldServer(t, f).commands
	next := path(t, "http", f, serveOpen(f.open)).commands
	client := testv1.NewAccountServiceOpenClient(&balanced{servers: []urdrv1connect.CommandServiceClient{old, old, old, next}})

	saved, err := client.Prepare(ctx, openReq("a", "a@example.com"))
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if d, err := client.Lookup(ctx, saved); d != nil || err != nil {
		t.Errorf("lookup before the command = %v, %v", d, err)
	}
	if _, err := client.Execute(ctx, saved); err != nil {
		t.Errorf("execute: %v", err)
	}
	if d, err := client.Lookup(ctx, saved); d == nil || err != nil {
		t.Errorf("lookup after the command = %v, %v", d, err)
	}
	wantEvents(t, f, 1, "one command")
}
