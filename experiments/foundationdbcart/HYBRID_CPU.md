# Clocking the write path

Use the [same generated cart and delivery workload](HYBRID_BOUNDARY.md).
Keep four log shards, four concurrent copy workers, PostgreSQL on its own
1.5 CPU budget, application GOMAXPROCS=3 and the same shared 3 GiB
container limit. These are independent, short, fresh-domain screens
on one eight-CPU Docker VM. Do not use them to estimate steady-state
throughput across hosts. Keep independent commits. Test whether the
CPU quota, running storage and transaction roles together, or sharing
the FDB client between writers and delivery limits the 128-writer run.

```sh
export HYBRID_APP=1 HYBRID_PROPOSE=all HYBRID_BULK=1 HYBRID_RECENT=1
export HYBRID_POOL=1 HYBRID_SWEEP=hold
HYBRID_CPU=3 ../../bin/fleet-lock bash hybrid.sh
HYBRID_CPU=5 ../../bin/fleet-lock bash hybrid.sh
export HYBRID_CPU=5 HYBRID_ROLES=1
../../bin/fleet-lock bash hybrid.sh
HYBRID_GATEWAYS=1 ../../bin/fleet-lock bash hybrid.sh
HYBRID_GATEWAYS=2 ../../bin/fleet-lock bash hybrid.sh
HYBRID_SWEEP=wide ../../bin/fleet-lock bash hybrid.sh
```

CPU selects a single timed run after the race tests. It measures at
the start and end of each write block. The fields after run and phase
are elapsed microseconds, parent and first FDB process CPU microseconds,
cgroup usage microseconds, periods, throttled periods, throttled
microseconds, successful writes, FDB callback attempts, summed elapsed
microseconds to finish reads, to stage changes and to finish commit,
then transaction process CPU and total child Gateway CPU microseconds.
Absent trailing CPU fields mean no corresponding process. Use the
kernel's process user and system ticks at 100 Hz. The parent includes
load, application, copying, the native FDB client and any embedded
Gateway. SQL server CPU lies outside the measured cgroup. Read timing
includes transaction setup and obtaining a read version. Commit timing
includes resolving the versionstamp. Both include scheduling waits.
These timings do not isolate disk latency or time on server CPUs.

With ROLES enabled check FDB status before writing and after drain.
Require storage on port 4500 and both log and commit proxy on 4501.
These remain on one host with single redundancy. A child Gateway opens
its own FDB client and serves the same Connect handler. Count completed
commands and attempts through a control pipe between blocks, after
timing. Check that every Gateway served commands and that their total
equals the workload. Two processes use the existing peer transport.
The SQL copy worker still populates the recent cache locally. Child
Gateways cannot see it. The successful proposal workload needs no
history requests or cache hits. A separate test replays a command
on another Gateway, stops the first and writes again on the second.

For the last two screens, also run the wide case with
`HYBRID_GATEWAYS=1` and `HYBRID_GATEWAYS=2`. Each run scored
131,072 appends in four equal blocks after 32,768 creates. Wide
uses 256 writers, one per active cart. No shared-cart contention
is simulated. Exclude the first five-CPU control because its
launcher was edited before it exited and the shell returned an error.
The replacement completed cleanly. Clean runs have passing source,
copy, ACK and timing checks. Each setting here has one short run.

## Results

Rates pool the four append blocks. Latencies show the maximum
per-block p95 and p99 for commands. Read and commit are mean
milliseconds per command. Gateway count zero means the Gateway runs
inside the parent process, still behind loopback Connect HTTP.
Split means storage and transactions have dedicated FDB processes.

| CPU limit | Split | Gateways | Writers | Appends/s | Live ACK/s | Read | Commit | p95 | p99 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 (`raw/hybrid-cpu3a.txt`) | No | 0 | 128 | 15,568 | 15,531 | 3.33 | 4.21 | 15.04 | 22.74 |
| 5 (`raw/hybrid-cpu5b.txt`) | No | 0 | 128 | 14,837 | 14,822 | 3.56 | 4.39 | 15.51 | 21.50 |
| 5 (`raw/hybrid-roles5a.txt`) | Yes | 0 | 128 | 16,017 | 15,996 | 3.49 | 3.78 | 14.52 | 21.15 |
| 5 (`raw/hybrid-gw1b.txt`) | Yes | 1 | 128 | 14,824 | 14,810 | 3.54 | 4.27 | 16.29 | 24.04 |
| 5 (`raw/hybrid-gw2a.txt`) | Yes | 2 | 128 | 15,632 | 15,611 | 2.60 | 4.22 | 13.82 | 22.66 |
| 5 (`raw/hybrid-wide5a.txt`) | Yes | 0 | 256 | 17,441 | 17,029 | 6.32 | 6.92 | 24.33 | 30.77 |
| 5 (`raw/hybrid-wide1g.txt`) | Yes | 1 | 256 | 17,526 | 17,506 | 6.20 | 7.11 | 22.91 | 35.28 |
| 5 (`raw/hybrid-wide2g.txt`) | Yes | 2 | 256 | 16,452 | 16,393 | 5.38 | 6.99 | 26.49 | 34.45 |
| 5 (`raw/hybrid-wide2pool.txt`) | Yes | 2 pooled | 256 | 18,493 | 18,445 | 5.32 | 6.74 | 25.55 | 37.85 |
| 5 (`raw/hybrid-wide2poolb.txt`) | Yes | 2 pooled | 256 | 19,688 | 19,507 | 4.96 | 6.29 | 23.42 | 31.34 |
| 5 (`raw/hybrid-wide2default.txt`) | Yes | 2 | 256 | 16,244 | 16,170 | 5.42 | 7.05 | 27.33 | 38.78 |

## Interpretation

The 3 CPU control used 1.84 parent cores and 1.01 FDB cores. The
5 CPU control used 1.85 and 1.01 respectively, with no quota
throttling. With separate FDB roles the parent used 1.95 cores,
storage 0.78 and transactions 0.38. These observations do not
establish that a single CPU or SSD is the only limit. Staging was
under 15 microseconds per append on average in these runs. Most of
the measured transaction time was waiting for reads and commit.

The original two-Gateway path bypassed writer pool configuration
when constructing the peer transport. The first two-Gateway screen
at each width therefore used the default transport. Reproduce
those arms on the fixed tree with HYBRID_POOL=0. TestHybridPeerPool
requires both peer routing and the requested transport settings.
The final wide comparison has two runs per setting in default,
pooled, pooled, default order. Use the following command with 0,
1, 1 and 0 for HYBRID_POOL after the exports above.

```sh
HYBRID_GATEWAYS=2 HYBRID_SWEEP=wide HYBRID_POOL=1 ../../bin/fleet-lock bash hybrid.sh
```

Both Gateways processed 81,920 decisions per run. Average CPU
across the two pooled runs was about 1.08 cores for the parent,
2.25 for both Gateways combined, 0.96 for storage and 0.48 for
transactions. Throttling affected 54 of 138 periods against
119 of 160 with the default transport. Aggregate append rates
were 19,072/s and 16,347/s respectively (+16.7%). The default
transport still reuses connections. The difference here is the
idle connection budget. This comparison does not isolate connection
opening time from the other effects of changing the pool.

The two pooled trials ended with 232 and 1,092 events pending.
All drained. In each run the first block exceeded 20,000/s and
the last fell below 19,000/s. Each entire append phase took less
than eight seconds. This is insufficient evidence of sustained
20,000/s. Measure longer intervals and inspect storage and quota
behavior as the history grows before drawing a capacity conclusion.
