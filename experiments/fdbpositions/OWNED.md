# Shard ownership and commit stamps

## Plan before measurement

Use the same four workloads and AB, BA, AB, BA ordering as the December
14 long series, at 24,576 commands per arm and two closed-loop workers.
Keep the [original numeric gates](README.md#decision-rule-fixed-before-implementation),
including strictly fewer conflicts on the concentrated workload. Report
a tie at zero as such. The current writer already prevents concurrent
counter updates, so a throughput win alone cannot pass that gate.

Model 67e6ec2's fixed write assignment with one in-flight transaction
per shard for A. At two clients at most one request can wait behind the
active commit. Include queue time. B allows concurrent writes and adds
the number of events to a separate per-shard total with an atomic add
without a normal read. Include that mutation and stamp retrieval in
timing. Expect less wait on distinct streams on one shard, similar rates
on uniform keys, and conflicts on the shared head in B. Test exact count
lag, actual membership and gap detection separately. No adoption, change
to delivery guarantees or App performance claim follows from this trial.

## Delivery probe plan

Use a separate disposable database. Probe one shard before and after an
ACK with real FDB transactions. Remove log and history records before
Pull and between Pull and ACK. Require errors without progress. Check a
nonexistent target below the checkpoint, stale ACKs, new arrivals between
Pull and ACK, and a transaction opened before a faster commit but
committed afterwards. Require the delayed event to sort after the
observed checkpoint. Verify exact event lag, including siblings.

Dense validates a contiguous page against the numeric tail. Sparse checks
the whole unread range's cardinality against the atomic total minus the
acknowledged count on the same read version, then validates the selected
page against history. Expect sparse verification to scale with lag.
Measure warm page reads alternating layouts for 64 and 4096 pending
events, 100 samples per arm per depth, separate from append timing.
This is a single-subscriber position check without lease management,
network calls, SQL or a production cursor migration.

## Reproduction

Run in this directory on the same offline arm64 Docker host as the
[original trial](RESULTS.md#protocol), under the shared host lock.
Use a fresh label for every invocation. The scripts refuse to overwrite
raw output. The last argument `true` selects ownership and atomic counts.
The ordinary three-argument run retains the earlier behavior.

```sh
export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local GOMAXPROCS=2
go test -count=1 ./_trial
bash local.sh build-repeat
bash local.sh repeat-owned 24576 2 true
python3 -B compare.py raw/repeat-owned.jsonl
bash local.sh build-probe probe
bash local.sh repeat-delivery 0 2 probe
```

One server runs FDB 7.4.8 with `single ssd`, default durable commits,
a 128 MiB cache and a 960 MiB server memory limit. Server and driver
share a two-CPU, 1536 MiB container with no network. Use the same
cached binding and Go toolchain as the earlier series. The client
records queue time through completion, including retries. Each arm gets
a unique namespace. A deliberate replay and the full audit follow the
timed writes. No other database is contacted.

The private model uses a mutex per shard. It has no HTTP, fixed-version
App decision, process handoff, queue limit, delivery under load or SQL.
It cannot measure batch coalescing at higher concurrency. In B the
little-endian event count uses atomic Add in the same transaction as
the stamped keys. Replay exits before Add. Count overflow is outside
the bounded trial. The total remains a shared write destination.
Neither layout changes the stream head check.

The delivery probe uses one FDB read version for progress, total, log
and history. A sparse cursor stores both the last position and the
number acknowledged. ACK rechecks the checkpoint, the proposed end
and the selected rows, then advances both fields atomically. Later
appends remain outstanding. A separate lookup validates a Passed
target against log and history even below the checkpoint. The grant is
a test-local page, with no lease or authentication mechanism. No
production checks have been removed.

## Interpretation limits

For dense positions the check needs at most 32 consecutive log keys.
For sparse positions the trial counts every unacknowledged key and reads
the history copies of the returned page. A missing key even well beyond
the page stops progress in this model. Counting is linear in pending
events, can exceed FDB transaction limits, and is unsuitable for an
unbounded production backlog. It assumes immutable, append-only data.
It does not defend against a coordinated rewrite of the log, matching
history and totals. The delivery probe tests isolated missing rows,
not all possible corruption or takeover scenarios. It grants no new
permission to skip a missing event.

The two-worker test models the topology at the storage boundary only.
Under a saturated single-head workload the successful-command latency
distribution can hide long individual worker stalls. Look at throughput
and conflicts as well. A faster position allocator does not imply that
the same number of full application commands can complete per second.

## Append results on December 16

Keep dense positions. The 32 arms (`raw/owned.jsonl`) used the cached
arm64 image b2c50fa27daf. Every arm passed the audit and deliberate
replay. All 786,432 commands succeeded, producing 1,376,256 events.
No timed replay, error or unknown result occurred. All 616 retries were
conflicts in the sparse single-stream workload.

| Workload | Dense commands/s | Sparse commands/s | Paired B/A | Conflicts A / B |
| --- | ---: | ---: | ---: | ---: |
| Uniform 64 | 1,612–1,674 | 1,605–1,708 | 0.958–1.050 | 0 / 0 |
| Distinct carts on shard zero | 877–887 | 1,631–1,725 | 1.838–1.968 | 0 / 0 |
| One cart | 897–907 | 894–908 | 0.995–1.011 | 0 / 616 |
| Four siblings | 1,588–1,700 | 1,628–1,678 | 0.958–1.026 | 0 / 0 |

On distinct carts concentrated in one shard the throughput gain in
all four pairs exceeded 15% and both rate ranges (1.21% and 5.77%).
Dense p99 was 6.83–7.19 ms and sparse p99 was 3.68–5.68 ms. Ownership
already avoided dense counter races. The conflict gate therefore tied
at zero in every pair. The advantage here comes from allowing concurrent
work on unrelated streams in one shard. This comparison changes both
position allocation and admission. It cannot attribute the gain to
the encoding alone.

Two of the 16 pairs exceeded the latency limit. Uniform pair 1 had
26.3% higher p99. Four siblings pair 1 had 18.7% higher p95 and 25.9%
higher p99. Treat the tails as variable. Neither the all-pairs latency
requirement nor the strictly lower conflict requirement passed.
See the pressure samples (`raw/owned.monitor`) and server log (`raw/owned.log`).

## Delivery results

The native probe (`raw/delivery.txt`) passed on a fresh database. In B
a transaction that acquired its read version before another write,
then committed after that write was acknowledged, appeared after the
checkpoint and left exactly one event pending. Deleting individual log
or history rows blocked the tested Pull, ACK and Passed paths. Removing
the 16th log row with 4,096 pending still blocked both reads and ACKs.
Both layouts rejected a stale ACK and a nonexistent target below the
checkpoint. An append of four siblings between Pull and ACK left all
four pending. ACK of those siblings reduced lag to zero.

Time to validate the next 32 events, including reading their history
copies, in milliseconds. Each cell reports median / p95. The probe
excludes writing a lease, persisting the ACK and application processing.

| Pending events | Dense | Sparse with suffix count |
| --- | ---: | ---: |
| 64 | 0.663 / 0.989 | 0.671 / 0.908 |
| 4,096 | 0.703 / 0.787 | 2.849 / 3.454 |

At 4,096 pending the sparse check read 128 times as many log rows and
took 4.05 times as long at the median. This is a cost of this particular
gap check. The stamp itself does not prove that all earlier entries are
present. A bounded independent proof of completeness would need a new
comparison including its write costs. No active Gateway, storage format,
subscriber or API has changed.
