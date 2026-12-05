package urdr_test

import (
	"context"
	"net/http"
	"slices"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/grpcreflect/v2"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

func TestServeReflectionDescribesTheServicesAndTheEvents(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	var mu sync.Mutex
	var procedures []string
	record := func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			mu.Lock()
			procedures = append(procedures, spec.Procedure)
			mu.Unlock()
			return next(ctx, spec, stream)
		}
	}
	serveCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	_, adminAddr, served := serve(serveCtx, t, f, func(adminAddr string) []urdr.ServeOption {
		return []urdr.ServeOption{urdr.AdminServer(adminAddr,
			urdr.AdminStreams(f.accounts), urdr.ServeEvents(f.accounts), urdr.ServeReflection(), urdr.Interceptors(record))}
	})
	t.Cleanup(func() {
		cancel()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	awaitServing(t, adminAddr)
	// Reflection streams both ways, over the unencrypted HTTP/2 the admin
	// server speaks.
	transport := &http.Transport{Protocols: new(http.Protocols)}
	transport.Protocols.SetUnencryptedHTTP2(true)
	client := grpcreflect.NewClient(connect.NewClient(connecthttp.NewTransport(&http.Client{Transport: transport}, "http://"+adminAddr)))
	stream := client.NewStream(ctx)

	services, err := stream.ListServices()
	if err != nil {
		_ = stream.Close()
		t.Fatal(err)
	}
	for _, want := range []protoreflect.FullName{urdrv1connect.AdminServiceName, urdrv1connect.EventServiceName, grpcreflect.ReflectV1ServiceName} {
		if !slices.Contains(services, want) {
			t.Errorf("services = %v, want %s among them", services, want)
		}
	}
	// The events an AdminService or EventService response carries in an Any.
	files, err := stream.FileContainingSymbol("urdrtest.v1.AccountEvent")
	if err != nil {
		_ = stream.Close()
		t.Fatal(err)
	}
	if len(files) == 0 || files[0].GetName() != "urdrtest/v1/account.proto" {
		t.Errorf("the event's files are %v", files)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Contains(procedures, "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo") {
		t.Errorf("the interceptor saw %v, want the reflection RPC", procedures)
	}
}
