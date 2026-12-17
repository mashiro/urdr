# Cart writes through the application endpoint

The [one-minute packet trial](HYBRID_SUSTAINED.md) exercised the
generated AddItem command directly. Put one more Connect call in
front of the same command. Keep default App.Handler validation,
a generated LoadService client and real loopback sockets. Verify
the cart count on the server, returned version and token on the
client, and the same history, SQL and ACK checks after writing.
Reject invalid input before it reaches storage and check replay
and command ID reuse over HTTP.

Use the same five CPUs for FDB, two Gateway processes, delivery,
application and driver combined. The driver and application share
a process and the Go scheduler. PostgreSQL keeps 1.5 CPUs. Use
the same client pool budget as for the Gateway. Use eight blocks
first. Alternate ingress on, off, off, on with fresh databases.
Measure total and late append rates, creation, CPU per command,
latency, failures, retries and backlog before attributing a change
to the database. This measures unary AddItem. It is not a mixed
read and write test or an estimate of cross-host TLS costs.

```sh
# In experiments/foundationdbcart after the sustained trial exports
export HYBRID_DURATION=medium FDB_WHOLE_KEY=0
for mode in 1 0 0 1; do
  HYBRID_INGRESS=$mode ../../bin/fleet-lock bash hybrid.sh
done
```

Rates cover timed work inside the eight append blocks. Late covers
blocks five to eight. The table reports the largest per-block p95
and p99 in milliseconds. CPU columns are microseconds per append
for the parent (client, app and delivery), both Gateways, and total
including FDB. PostgreSQL has its own budget. Packet width includes
creation. Lag is measured in events at the end of writes.

| Run | HTTP ingress | Width | Appends/s | Late/s | ACK/s | p95 | p99 | Parent | Gateways | Total | Lag |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-ingress-a.txt`) | yes | 7.10 | 16,484 | 16,528 | 16,463 | 29.72 | 78.13 | 93.5 | 83.6 | 269.2 | 47 |
| B (`raw/hybrid-ingress-b.txt`) | no | 7.93 | 23,732 | 21,682 | 23,624 | 22.30 | 31.02 | 25.7 | 58.8 | 148.1 | 839 |
| C2 (`raw/hybrid-ingress-c2.txt`) | no | 7.93 | 25,313 | 23,534 | 25,243 | 19.61 | 24.15 | 24.1 | 55.8 | 139.3 | 359 |
| D2 (`raw/hybrid-ingress-d2.txt`) | yes | 7.34 | 20,952 | 20,124 | 20,846 | 21.65 | 39.25 | 73.0 | 65.9 | 211.3 | 1,016 |

All four included runs reconciled 294,912 decisions each. The
failed C control (`raw/hybrid-ingress-c-failure.txt`) stopped delivery
after 98,848 ACKs with an unresolved storage outcome. Writers finished
but their rates are excluded. The recorded error did not identify
the FDB code or whether Pull or Ack failed. Preserve the underlying
cause and phase on future failures. No retry policy changed. C2 used
a fresh database. D (`raw/hybrid-ingress-d.txt`) passed reconciliation
but the script changed on disk during execution and Bash reported an
unexpected EOF after the test. Exclude D and use D2 with an unchanged
runner. The first joined-topology run occurred before D2, so these
are not four uninterrupted trials.

Pooled appends fell from 24,497/s to 18,451/s with the extra HTTP
call. CPU per append rose from 143.7 to 240.3 microseconds. Both
orders favored direct invocation, but the size of the difference
varied. Packet width also fell. The parent includes both ends of
the extra connection and delivery. This comparison does not isolate
the cost of validation, serialization or scheduling.
