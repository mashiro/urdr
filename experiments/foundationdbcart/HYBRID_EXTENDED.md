# Longer histories with live delivery

Follow the [CPU screen](HYBRID_CPU.md). Keep the same two independent
Connect Gateways with the writer pool enabled, separate storage and
transaction processes in one FDB cluster, four shards and four copy
workers. Increase the append phase to 16 blocks of 32,768 requests.
This gives 2,048 updates per active cart after creating 32,768 carts.
Use identical setup and fresh databases per arm.

```sh
export HYBRID_APP=1 HYBRID_PROPOSE=all HYBRID_BULK=1 HYBRID_RECENT=1
export HYBRID_POOL=1 HYBRID_SWEEP=wide HYBRID_DURATION=extended
export HYBRID_CPU=5 HYBRID_ROLES=1 HYBRID_GATEWAYS=2
FDB_WHOLE_KEY=0 ../../bin/fleet-lock bash hybrid.sh
FDB_WHOLE_KEY=1 ../../bin/fleet-lock bash hybrid.sh
```

DISK reports Linux process read and write bytes in that order for
storage, then transactions. The figures exclude PostgreSQL and
represent kernel accounting in the VM. They cannot identify host
SSD latency or count physical operations. Collect these counters at
block boundaries with no SQL or log scan during writes. Compare
early and late rates, FDB read and commit time, p95, p99, remaining
events, CPU and bytes. The 90-second audit fence is unchanged.

A post-load audit now groups interleaved records from each verified
page by stream. Each group must be contiguous within that stream and
every stamp must match its exact position in the FDB directory at
the same read version. The test checks two interleaved streams over
68 events spanning a sealed directory block. Logical point and range
calls for that page fell from 68 and 65 to 2 and 3. The damaged
directory test still requires failure and a delivery fence. Nothing
is grouped on ordinary Pull calls. This keeps full verification
within reach on longer logs without changing the timed workload.

## Rejection criteria

The first run (`raw/hybrid-extended-a.txt`) passed reconciliation but
overlapped unrelated host tests. The first block ran at 18,363/s.
Blocks two through six ran at 4,157–7,051/s. During the slowdown
other test and browser processes were using CPU. The final four
blocks recovered to 16,394–16,782/s. Exclude this run from the
storage comparison. Concurrent activity prevents a causal attribution.

The [previous fresh-cart trial](TAILS.md) found the default prefix
filter unselective. Most new command IDs also miss when appending
to an existing cart. Enable the RocksDB whole-key Bloom filter on
storage and check its OPTIONS file before timing. Require repeatable
gains in the later blocks without a growing delivery backlog or
worse latency before choosing a default. Retain the raw results for
any inconclusive comparison.

A second control completed writes but a host free-space guard stopped
its disposable container before reconciliation. Exclude it entirely.
Only complete runs count. The audit groups the log page by stream at
one FDB read version and compares every event version and position
against the corresponding directory slice. This avoids reading the
same directory separately for each adjacent event. Normal delivery
still reads in log order. Rebuilds, SQL reconciliation, the full log
audit and final token checks run after writes.

The whole-key run (`raw/hybrid-extended-c.txt`) confirmed two OPTIONS
files before load. It completed 524,288 appends in 30.8 seconds
(17,025/s, 16,975 ACKs/s during appends). The first four blocks
averaged 18,135/s and the last four 15,175/s. The highest individual
block p95 and p99 were 30.10 and 75.98 ms. Gateways used 2.07 CPUs
combined and the storage process used 1.03. No transaction retried.
Storage read 66 MiB and wrote 549 MiB, with another 534 MiB written
by the transaction process. The final 1,038 outstanding events drained
in 34 ms. All 557,056 events passed reconciliation. A second attempt
to obtain a clean control also hit the disk guard during reconciliation.
The long run alone does not justify changing the Bloom setting.
Use [matched shorter runs](HYBRID_HEAD.md) for the next comparison.
