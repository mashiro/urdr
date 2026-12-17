# Move the cart endpoint off the load generator

The [networked database trial](HYBRID_BRIDGE.md) still put the
service, load generator and SQL copy workers in one CPU group. Give
each shop its own cart service on its internal network. Start the
service independently and connect to its validated AddItem endpoint
from the driver. Keep the FDB client and typed command handler
together in that service. Reject a different domain, source or
shard count before sending any command. The driver can still access
FDB for setup, the live subscriber and final verification. All
cart writes go through generated unary Connect clients.

Use the same aggregate client capacity as the 2.10 CPU control.
Allocate 1.25 CPUs and 320 MiB to the service, 0.85 CPU and 448 MiB
to the driver and copy workers. This changes both scheduling and
the network path. Compare tail latency and completion counts, and
check whether the service or the generator runs out of CPU. Run
16 blocks before trying 40. Require successful reconciliation, a
clean service exit, and separate CPU samples from both services.
A service that grows a queue at this rate needs a capacity or
partitioning change before claiming a sustainable throughput.

From this directory with the offline dense build and fleet-lock
prepared, use fresh databases for each invocation.

```sh
export HYBRID_SMALL_HEAD=1 HYBRID_VECTOR=1 HYBRID_PACKET=1 HYBRID_INGRESS=1
export HYBRID_JOINED=1 HYBRID_OPAQUE=1 HYBRID_SHORT_KEYS=1 HYBRID_DECISION_INDEX=1
export HYBRID_ADVANCE=1 HYBRID_SQL_STATS=1 HYBRID_COMPACT_SQL=1 HYBRID_HINT=1
export HYBRID_MEMORY=1 HYBRID_POOL=1 HYBRID_SWEEP=wide HYBRID_PROPOSE=all
export HYBRID_APP=1 HYBRID_RECENT=1 HYBRID_BULK=1 HYBRID_CPU=5 HYBRID_ROLES=1
export HYBRID_GATEWAYS=2 HYBRID_MODEL=binary HYBRID_BRIDGE=1
export HYBRID_PACE=pair HYBRID_CELLS=2 HYBRID_DURATION=extended
HYBRID_REMOTE=1 ../../bin/fleet-lock bash hybrid.sh
```

The test uses an isolated disposable bridge per shop. The control
connection on port 9091 serves one driver. It returns the service
identity and port, per-block timing totals and cgroup CPU counters
before and after each block. Closing the write side requests a
drain and final RPC totals. No listener is published on the host.
This unauthenticated test protocol is confined to the test network.
The service has its own PID namespace. The driver still shares
the database PID namespace for IO and CPU samples and coordinates
trial boundaries through a shared directory. These diagnostics and
the common time base need replacements on separate machines.
The database is still single-copy. No part of this test exercises
replica failover, cell migration or dynamic request routing.

## Sixteen blocks

Both left (`raw/hybrid-bridge-extended-remote-0.txt`) and
right (`raw/hybrid-bridge-extended-remote-1.txt`) passed the full
278,528-event checks. The pair completed 20,959 appends/s overall
and 20,985/s in its final eight blocks. All 24 common whole seconds
exceeded 20,000 with a minimum of 20,299 and maximum of 21,404.
Peak queues were 889 and 410 scheduled commands. Worst block RPC
p99 was 38.75 and 36.78 ms. Including scheduled wait, the worst
p99 was 129.11 and 128.10 ms. Peak sampled SQL lag was 318 and 359.

During append blocks the services used 1.074 and 1.070 cores and
reported throttling in 5/249 and 7/250 periods. Driver groups used
0.690 and 0.714, throttled in 3/250 and 4/249 periods. Calculate
service totals from paired SERVICE_CPU differences excluding the
first pair (creation). This short run merits a 40-block trial with
HYBRID_DURATION=sustained. It does not establish long-term capacity.

## Forty blocks

The left (`raw/hybrid-bridge-sustained-remote-0.txt`) and
right (`raw/hybrid-bridge-sustained-remote-1.txt`) passed all
671,744-event checks per shop. The pair sustained neither the
offer nor the per-second minimum. It averaged 20,494/s, falling
to 19,043/s over the last eight blocks. Fifteen of 62 common
seconds missed 20,000, with a low of 17,607. Peak scheduled
queues were 15,948 and 12,679. Worst block p99 was 40.93 and
37.50 ms on the RPC, 1,599.90 and 1,357.68 ms from scheduled
arrival. Services used 1.066 and 1.076 cores and were throttled
in 37/639 and 48/637 periods. Driver groups used 0.675 and 0.676
cores with throttling in 41/637 and 36/636 periods.

From the first to the last eight blocks, member-weighted read
times rose from 2.02 to 3.39 ms on the left and from 2.12 to
3.41 on the right. Commit times rose from 5.22 to 6.97 and
5.23 to 7.14 ms. Storage process CPU rose from about 0.44 to
0.56 cores per shop, while service CPU fell. Peak sampled SQL
lag in the last eight blocks was only 41 and 32. These timings
include scheduling delays. They do not isolate a disk bottleneck.
The single-copy layout cannot establish replicated performance.
