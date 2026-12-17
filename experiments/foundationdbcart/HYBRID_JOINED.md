# App and Gateway in the same process

Keep the generated unary Connect AddItem client, App.Handler, input
validation and full durable verification. Place an app in each of
two Gateway processes and send typed packets directly to the local
storage handler. Each process has a separate FDB network thread and
proposal cache. Route a cart consistently to one endpoint in the
timed run. A move to the other process must tolerate a cold or stale
cache through the same CAS and command-ID recovery. Test switching
after the first process exits, including replay from the other peer.
Both processes share one database and failure domain. Process affinity
is a cache optimization within a cell, never a durability requirement.

Compare to the original HTTP ingress with two remote Gateways.
A second local cache and two packet queues can reduce packet width.
Expect fewer CPU microseconds per append and measure effective packet
width, late rate, p95, p99, ACK rate, lag and exact checks. Do not
select the topology on CPU alone. A hot stream still uses a single
head and different cells must never share a packet.

Use [the ingress settings](HYBRID_INGRESS.md) with both comparable
paths serving HTTP. In the joined run the driver selects cart ID modulo
two. LOCALPACKET lines after the timed test starts count direct packet
submissions per process. Different processes split the five-CPU budget
dynamically, so the two child CPU numbers now include application work.
Compare total CPU across the paths.

```sh
export HYBRID_PACKET=1 HYBRID_VECTOR=1 HYBRID_SMALL_HEAD=1
export HYBRID_INGRESS=1 HYBRID_DURATION=medium FDB_WHOLE_KEY=0
for mode in 1 0 0 1; do
  HYBRID_JOINED=$mode ../../bin/fleet-lock bash hybrid.sh
done
```

The retry of the earlier ingress control ran between A and B on the
same exclusive host lock. It did not overlap another load. Rates and
latencies follow the [ingress table](HYBRID_INGRESS.md). Parent includes
the driver and delivery in the joined topology. Child totals include
both apps in that topology. The total includes FDB and excludes SQL.

| Run | Joined | Width | Appends/s | Late/s | ACK/s | p95 ms | p99 ms | Parent µs | Children µs | Total µs | Lag |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-joined-a.txt`) | yes | 7.33 | 21,478 | 20,185 | 21,427 | 23.33 | 51.67 | 42.5 | 90.7 | 202.3 | 278 |
| B (`raw/hybrid-joined-b.txt`) | no | 7.30 | 20,590 | 19,934 | 20,451 | 20.88 | 28.72 | 75.0 | 67.5 | 215.5 | 1,462 |
| C (`raw/hybrid-joined-c.txt`) | no | 7.31 | 20,658 | 19,614 | 20,502 | 23.73 | 33.64 | 75.1 | 67.4 | 216.3 | 1,644 |
| D (`raw/hybrid-joined-d.txt`) | yes | 7.34 | 21,650 | 20,600 | 21,482 | 20.82 | 32.18 | 42.1 | 88.9 | 199.0 | 1,712 |

All four runs reconciled 294,912 events each with no transaction
retries. Joining the processes raised pooled appends from 20,624/s
to 21,564/s (+4.6%) and reduced CPU per append from 215.9 to 200.6
microseconds. Both orders improved late throughput but p99 was
mixed and final lag was higher in D than C. No general tail latency
improvement follows. Fresh-stream writes averaged 7,405 and 7,200/s
in A and D against 7,406 and 7,417/s in B and C. The topology stays
experimental.

Use a longer run to test whether the small advantage survives a
growing history. Repeat the [sustained packet workload](HYBRID_SUSTAINED.md)
with both ingress and joining enabled. Keep the single database,
four shards and 90-second fence. Measure HTTP calls through the same
client, with input validation and active replication to PostgreSQL.

```sh
HYBRID_DURATION=sustained HYBRID_JOINED=1 ../../bin/fleet-lock bash hybrid.sh
```

The sustained run (`raw/hybrid-joined-hold.txt`) reconciled all
1,343,488 commands. After creation, 1,310,720 unary HTTP AddItem
requests took 80.812 seconds including block boundaries (16,219/s).
ACKs averaged 16,201/s, leaving 1,476 to drain. With no write retries,
36 of 40 blocks fell below 20,000/s. Worst block p95 and p99 were
41.48 and 75.25 ms. Packet width averaged 7.25.

The first eight blocks averaged 20,492/s during writes and the last
eight averaged 13,551/s. Mean read and commit times rose from
5.28 and 5.38 ms to 8.58 and 7.84 ms. Storage CPU grew from 1.08 to
1.55 cores as physical reads rose from 7 to 98 MiB per group of eight.
The short result does not establish sustained throughput. This run
cannot separate changes in storage pressure from host variability or
the cost of HTTP. Keep the same ingress in subsequent comparisons.
