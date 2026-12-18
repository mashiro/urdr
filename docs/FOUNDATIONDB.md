# FoundationDB for a single stream type

Build with `go build -tags=fdb`, cgo enabled, and the FoundationDB 7.4
C headers and client library installed. The [native tests](../proofs/foundationdb/README.md)
use 7.4.8. Ordinary builds and PostgreSQL Apps need none of these.
The client selects API version 740 for the process. The Go binding caches
database handles by cluster file. Use a dedicated cluster file because
Open sets a five-second transaction timeout and a retry limit of 20 on
that handle. Reuse the client across requests.

This example uses the starter's task events and generated command binding.
Supply stable task and command IDs on retries.

```go
package example

import (
    "context"

    "github.com/mashiro/urdr"
    task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
    "github.com/mashiro/urdr/examples/starter/tasks"
    "github.com/mashiro/urdr/store/foundationdb"
)

func create(ctx context.Context, file, id, commandID string) error {
    client, err := foundationdb.Open(file, "work", "work-east-1", "task")
    if err != nil {
        return err
    }
    app := urdr.ConnectClient(client)
    stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
    command := task.NewTaskServiceCreateTaskCommand(stream, tasks.Task.Create)
    _, err = command.Execute(urdr.WithActor(ctx, "alice"), task.CreateTaskRequest_builder{
        TaskId: id, CommandId: commandID, Title: "Pack order",
    }.Build())
    return err
}
```

See [TestTasks](../store/foundationdb/client_test.go) for two writers,
a lost response, a cold StateAt read, Observe, Run and Await. The client
implements the six ClusterService operations directly. App.Store returns
nil and App.Migrate does nothing. App.Check reads the durable binding.
It does not certify delivery progress. Use the PostgreSQL store for
multi-stream commands, Unique, transactional callbacks, administrative
history, explicit Replay, stored snapshots, timers, reactions and relays.
The storage server CLI and dynamic placement remain PostgreSQL features.

## Write and delivery limits

Open atomically binds a domain to layout 16, one stream type, a durable
source ID and two shards. Names and IDs must be nonempty and at most
512 bytes. A decision can contain up to 256 events and fit in a 1 MiB
request. Each encoded record and outcome including stamp must fit in
64 KiB. The client can group up to eight different streams in one
transaction. An admitted write may complete after cancellation. Retry
the same command ID with the same payload to resolve uncertain results.

Each subscriber has durable per-shard grants. Commit application effects
before returning success and deduplicate on the full Delivery.Position.
The grant lasts ten seconds with a 250 ms clock skew allowance. Keep clocks
synchronized and handlers short. A lost acknowledgement or expired grant
can cause redelivery. Await confirms progress through the token on its
shard. It cannot make external effects atomic with the acknowledgement.

Pull and Passed run an initial full log audit and renew it on demand after
45 seconds per client. Verification scans both shards and competes with
traffic. Logs must remain small enough to finish within the 90-second
validity window. Expiry stops delivery until renewal. A detected integrity
failure can persist a halt while commands still commit. Stop writers,
investigate and recover a consistent copy before restarting. Never clear a
halt to bypass verification.

## Ownership and recovery

Reserve the database keyspace for the adapter. Assign every independent
log a unique source. The binding only protects one database. Independent
databases can both accept the same source and domain. Route a domain to
one writable database and keep its cluster file stable. A hot stream
contends on its head and a hot shard shares subscriber progress. A database
outage interrupts its domains. There is no automatic failover to a second
database. New domains can start on new databases. To move existing data,
stop and fence the old writers and consumers, copy the complete database
including source bindings, outcomes and grants, verify the restored log
and application receipts, then switch routing before resuming. Keep the
old copy offline. The [bounded models](../proofs/foundationdb/README.md)
cover fixed ownership and stamp ordering only.
