# Independent decisions over shared Connect requests

The [CPU screen](HYBRID_CPU.md) spent about two cores on Gateways
and another core on the application plus delivery. Test whether
sharing unary RPC overhead frees CPU for sustained writes. Unlike
[group commits](HYBRID_BOUNDARY.md), a packet never shares a storage
transaction. Compare CPU per command, late throughput, p95, retries
and ACK backlog. Require both orders to improve late throughput
without a latency or backlog regression. Reject a reduction in call
count alone as evidence of a faster application.

Use the [same medium settings](HYBRID_HEAD.md), small heads, two
separate Gateway processes and four copying workers. Use fresh
domains. Run the following from experiments/foundationdbcart.

```sh
bash _probe/wire/gen.sh
export HYBRID_DURATION=medium HYBRID_SMALL_HEAD=1 FDB_WHOLE_KEY=0
for mode in 1 0 0 1; do
  HYBRID_VECTOR=$mode ../../bin/fleet-lock bash hybrid.sh
done
```

The generated experimental RPC returns one outcome per command in
input order. The client closes each packet at eight commands or on
a 250 microsecond timer, whichever comes first. A slow member can
delay the entire reply. Gateway peers are selected per packet.
Lookup, replay and history use the ordinary service. A failed reply
can leave any subset committed, requiring the original command IDs
on retry. A conflict on one entry cannot abort a peer's transaction.
A hot cart still has one authoritative head. Keep packets within
one cell and authentication scope. This single-tenant loopback test
has no per-member credentials, request metadata or error details.
It checks cancellation before admission and then waits for the
shared request with its own five-second timeout. Do not expose it
as a general client API. VECTOR counts transport calls across both
creation and updates. RPC counts individual decisions.

Rates and CPU per command cover appends only. Late is the final four
blocks. p95 and p99 are the highest block values in ms. CPU is in
microseconds per successful append, split into the application with
delivery, Gateways combined, and total cgroup including FDB. PostgreSQL
is outside that cgroup. Width is decisions per request including creation.

| Run | Width | Creates/s | Appends/s | Late/s | ACK/s | p95 | p99 | App | Gateways | Total | Lag |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-vector-a.txt`) | 7.91 | 7,413 | 21,025 | 19,778 | 20,992 | 22.26 | 44.28 | 27.4 | 86.2 | 185.8 | 100 |
| B (`raw/hybrid-vector-b.txt`) | 1 | 6,271 | 18,757 | 17,847 | 18,632 | 25.95 | 36.59 | 54.2 | 113.8 | 246.6 | 954 |
| C (`raw/hybrid-vector-c.txt`) | 1 | 7,610 | 18,688 | 17,590 | 18,640 | 24.93 | 35.11 | 54.2 | 116.5 | 250.0 | 397 |
| D (`raw/hybrid-vector-d.txt`) | 7.92 | 8,048 | 20,920 | 19,070 | 20,895 | 22.75 | 32.95 | 28.0 | 88.2 | 189.8 | 19 |

All four runs reconciled 294,912 commands each, with zero transaction
retries. Pooled appends rose from 18,723/s to 20,972/s (+12%).
Measured cgroup CPU per append fell from 248.3 to 187.8 microseconds
(−24%). The parent and both Gateways each saved CPU. No quota period
was throttled in A or D, versus 46 of 281 periods across B and C.
Both comparisons favored packets for late throughput and p95. The
worst p99 increased in the first pair. The second pair did not
reproduce that increase. This falls short of an unconditional latency
win. Keep the experimental switch off by default.

The faster runs lasted about 12.5 seconds of appends each and both
fell below 20,000/s over their second half. Neither creation nor a
mixed create and append workload reached that rate. These use the
generated AddItem command in process with the application, two HTTP
Gateways, FDB and live SQL delivery. They do not measure external
application ingress, hot-cart contention or a replicated cluster.
