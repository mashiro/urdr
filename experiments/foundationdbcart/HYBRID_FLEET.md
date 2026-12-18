# Replicated pair on Spot

For the current [Fleet ascent](../../tools/fleet/CAPACITY_FLEET.md) and
[public client](../../docs/FOUNDATIONDB.md), see the [comparison](../README.md).
To reconstruct this deployment, use the [patch](raw/hybrid-fleet.patch)
in a disposable checkout of **19afdb4**. It includes the
proposal change and replaces the original six-stage FDB workload there.
Keep the normal Fleet binary separate.

```sh
git worktree add --detach ../urdr-pair-replay 19afdb4
cd ../urdr-pair-replay
git apply --index --unidiff-zero experiments/foundationdbcart/raw/hybrid-fleet.patch
go test ./tools/fleet/... -run '^TestPair$'
go build -o bin/fleet-pair ./tools/fleet
go build -o bin/fleet-lock ./tools/fleet/lock
# Set FDB_AMD and LOAD_LOCK as in the Fleet procedure.
bin/fleet-lock bin/fleet-pair build --scenario fdb
```

Use Fleet's region ranking and an existing managed pool, a fresh run ID
and the standard deadline and cleanup checks. Record the actual EBS
configuration. The six FDB hosts use separate encrypted gp3 volumes.
Ranks 0/1/2 and 3/4/6 form separate double-replicated databases. Ranks
0 and 3 also host cart services on 8401 and 8080. Rank 6 hosts otelop.
Rank 5 runs two aligned clients and subscribers with separate databases
in one durable PostgreSQL 19 instance. It is a common resource limit.
Use host metrics and per-process stats for attribution.

Require both services and both trials to pass, including replica checks,
671744 RPC outcomes per shop, SQL proof, history, log and ACK verification.
Check host coverage in the sealed original. Use TestHybridSummary with
the fdb-5/left and right logs as the two numbered inputs. Report all
40 append blocks, the last eight, minimum and missed common seconds.
Do not count the initial 16384 cart creations per shop in append throughput.

## December 18, first AWS deployment

The region survey covered 17 regions. Among existing pools Tokyo scored
56.26 and Oregon 53.91. Seoul ranked first overall but lacked a shared
pool. The Advisor snapshot was stale. The trial selected ap-northeast-1b,
seven c7i.xlarge Spot instances and six additional 50 GiB gp3 volumes
with 6000 IOPS and 125 MiB/s. When reproducing, set d to a fresh private
absolute directory containing a copy of raw/hybrid-fleet-volume.sh named
vol. Set EXPECTED_RUN and LOAD_RUN to the same fresh 32-hex-digit run ID.
The live script pinned that ID directly. The disk helper runs before
installation. Check tagged volumes separately if interrupted between
creation and confirmation of deletion on termination.

Both clusters reached healthy double replication. Both generated clients
connected, then failed before creation at hybrid_compare_test.go:296
with missing nr_periods in cpu.stat. Both service logs reported zero
local packets. No throughput, SQL or ACK result is available. The
unconfirmed original matched its transfer SHA-256. A read-only query
found 21 host metrics on each rank over 55 distinct seconds (49 on
rank 5). These cover setup only. All seven instances terminated, the
tagged volume inventory was empty and the schedule was absent on recheck.

The first local fix accepted usage_usec without any of the three CPU bandwidth
counters, representing them as -1. Malformed and partial sets still fail.
The minimal fixture reproduced the failure and passed after the change
in the Linux amd64 binary. Full-trial validation remains outstanding.

The original service test treated usage-only samples as malformed.
For this deployment the negative case now supplies just one bandwidth
counter. In an isolated Docker network namespace with FDB 7.4.8 single
RocksDB and PostgreSQL 19.0 the corrected amd64 binary passed 79
top-level TestHybrid tests. Five opt-in entry points skipped (Child,
Compare, AppChild, OutageLogs and Boundary). Summary used the recorded
local single-copy pair. This check did not exercise a live EC2 load.

## Remove host probes from the AWS workload

The retry removes the CPU control request from both peers and removes
cgroup CPU and memory reads from the pair. Keep the per-block write
timings and the count checks. WRITE records contain phase, elapsed
microseconds, timed members, attempts, and summed read, staging and
commit microseconds. Use the host collector and the separate per-process
samples for resource attribution. The local Docker comparison is unchanged.

The build guard failed on the original sampling calls and passed after
removal. The same isolated PostgreSQL and FoundationDB suite passed 76
tests with the same five opt-in skips after removing three probe tests.

## December 18 retry on seven Spot hosts

The [left](../../tools/fleet/testdata/pair-0.txt) and [right](../../tools/fleet/testdata/pair-1.txt)
fixtures contain only the source, block boundaries and per-second counts
used by the summary test. Recompute the rates from the current main checkout
without applying the deployment patch or starting services.

```sh
go test -count=1 -v ./tools/fleet -run '^TestHybridSummary$'
```

The fixtures cannot verify SQL, placement, replication or host telemetry.
The following observations come from the original trial. Tokyo again led
the two prepared pools 56.26 to 53.91. The Fleet placed seven c7i.xlarge
Spot instances in ap-northeast-1b. Six encrypted 50 GiB gp3 data disks
each supplied 6000 IOPS and 125 MiB/s. All seven hosts had 3000 IOPS
root disks. Both FDB clusters passed double replication and placement
checks before and after load. Each service accepted 671744 AddItem calls.
Both SQL proofs, replay checks, log audits and terminal ACK checks passed.

The driver scheduled 10500/s per shop after creating 16384 carts each.
Forty blocks of 16384 additional commands per shop gave 1310720 appends
in 63.528063 seconds from the first append boundary to the last finish.
TestHybridSummary measured **20632.14/s**, a minimum of **20858/s** over
60 common whole seconds and zero seconds below 20000. The final eight
blocks gave 19294.66/s using their outer boundaries. The left shop
started appending 1.108 s later after spending 15.675 s creating carts
versus 14.576 s. The offset was 1.106 s at block 32 and 1.105 s at block
40. Using each shop's own last eight intervals gives 10502 and 10501/s.
The initial offset matters more in the shorter window. This is one
fixed-offer minute with 128 active carts per shop, not a saturation
measurement or a long soak. The cells share one driver and SQL host.

| Append measure | Left | Right |
| --- | ---: | ---: |
| Worst block RPC p95 / p99, ms | 15.17 / 21.90 | 15.39 / 20.64 |
| Worst scheduled p95 / p99, ms | 31.60 / 41.29 | 21.28 / 31.06 |
| Read / stage / commit per timed member, ms | 0.78 / 0.07 / 7.64 | 0.72 / 0.06 / 7.40 |
| Attempts for 655360 appends | 657291 | 656537 |
| Maximum block-end delivery lag, events | 4592 | 6537 |

Commit dominated the recorded member times. These include waiting and
can overlap. The phase totals do not isolate network and storage latency.
Across the common append interval, first-to-last host samples gave
1061–1125 read plus write operations/s on each data disk (nvme1n1).
CPU busy excluding idle and I/O wait was 61% on both service hosts,
46% on rank 5 and 16–18% on other hosts. The service processes alone
averaged 1.55 and 1.57 cores from process tick deltas. There is no
evidence here of sustained data volume IOPS exhaustion.

The sealed original SHA-256 was
`d84746255f247c19176abef41580b3c732bd286e2bfe01be063b1b82289e1fdc`.
Fleet inspect passed. A separate read-only DuckDB query joining
metric_points, metric_series and resources for urdr-host in Unix seconds
[1797530046, 1797530106) returned 21 metric names and 60 distinct sampled
seconds per rank. Application rates and timings come from driver logs.

After capture, Fleet cleanup and the independent check both succeeded.
EC2 reported seven terminated instances and zero run-tagged volumes.
The deadline schedule was absent. The instant Fleet record still showed
deleted_terminating at the last check.
