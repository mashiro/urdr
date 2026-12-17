# Read windows, grant persistence and recent events

[Layout 11](HYBRID.md) improved rebuilds but fell behind on writes and
delivery. Test three separate ideas derived from the operational and
scan paths in [Snowflake hybrid tables](https://docs.snowflake.com/en/user-guide/tables-hybrid).
Keep layout 7 as a control. Check both the original and the improved
control before crediting a change to the physical layout.

1. Amortize scan work over more rows. In-process rebuilds can request
   up to 256 events at a time on either layout. Normal RPCs still use
   32. Read the head once per window and retain the first through
   version for subsequent windows. For a window of n events, the first
   sealed block might contribute just one event. Read at most one
   plus ceil((n - 1) / 32) directory rows. No additional rows depend
   on how long copying has been paused.
2. Persist a full delivery grant with PostgreSQL binary COPY. An atomic
   unique violation goes back through the original checked transaction.
   Any disagreement rolls back the complete grant. A grant never gets
   ACKed before SQL commits. Enable existing wide Pull on both arms.
   This bundle tests the whole copy path. It does not isolate grant
   width from COPY.
3. Use a bounded in-process copy of recently persisted rows to avoid
   reading the last event body for a command that already has the prior
   prefix. This cache has 4,096 slots and skips records larger than
   4,096 encoded bytes. A slot collision evicts an entry. Match the
   FDB-derived position, version and stream before using a record.
   Clone it before returning it. An old slot, replica outage or process
   restart simply requires an authoritative log read. LookupDecision
   still reads the outcome and the current head in FDB. The cache has
   no negative entries. SQL is never queried by LookupDecision.

All trials use the [same host limits and fixture size](HYBRID.md).
Use the shared load lock and offline module described there.
Run `HYBRID_BULK=1 bash hybrid.sh` to use wider grants, COPY and
additional rebuild windows. Set HYBRID_APP=1 to replace direct
CommitDecision calls with the generated AddItem command over HTTP to
a loopback Gateway. Validate the resulting quantity, version and token
of every command. The application uses the normal state cache.
Set HYBRID_RECENT=1 to share recent events between the co-located copy
worker and the hybrid Gateway. There is no such shared memory between
machines. The embedded PostgreSQL client runs in the same test process.
Use RECENT as a count of cache matches, including any transaction retries.
The first application trial failed its final check because the query
selected the synthetic event kind instead of item_added. Discard those
measurements. The fixed query binds the expected kind from the fixture.

## Direct comparison

Bulk results (`raw/hybrid-bulk.txt`) retain the original timing format.
Window means an FDB-only read of up to 256 records. Window-copy uses
the same window with SQL prefetch. Pooled rates are events/s.

| Operation | Layout 7 | Layout 11 |
|---|---:|---:|
| First write | 8,008 | 8,148 |
| Append | 6,976 | 7,144 |
| Delivery | 7,285 | 7,446 |
| FDB rebuild, 32 | 51,591 | 40,484 |
| FDB rebuild, 256 | 184,770 | 75,510 |
| SQL-assisted rebuild, 32 | — | 60,476 |
| SQL-assisted rebuild, 256 | — | 203,927 |

The gain from larger windows applies to the control as well. The
SQL-assisted wide read won the first pair and nearly tied the second.
The two hybrid runs ended writes with 31 and 17 unacknowledged events,
down from 13,072 and 14,096 in the previous non-bulk trial. Layout 7
also finished within 25 events. Do not attribute the reduced lag to
the hybrid layout alone.

## Generated AddItem

Application results (`raw/hybrid-app.txt`) use HYBRID_APP=1,
HYBRID_RECENT=1 and HYBRID_BULK=1. Time starts before Execute. The
generated command runs in the driver, calls the Gateway over HTTP
and validates the quantity after each addition. Each command adds
two units of one SKU. The Gateway, SQL worker and application share
a process. This does not measure a remote network or separate hosts.

| Operation | Layout 7 events/s | Layout 11 events/s |
|---|---:|---:|
| New streams | 5,330 | 5,912 |
| Append | 5,336 | 5,034 |
| Delivery | 5,333 | 5,294 |
| FDB rebuild, 32 | 53,879 | 40,155 |
| FDB rebuild, 256 | 194,802 | 74,457 |
| SQL-assisted rebuild, 32 | — | 62,576 |
| SQL-assisted rebuild, 256 | — | 236,665 |

The recent cache matched 65,024 times in each hybrid run. This is
not a total FDB operation count. The head, outcome and any missing
bodies still require reads. Avoiding almost every last-body fetch
did not make appends faster. A normal remote command folds the
application's cached prefix again even when only one new event
arrives. The FDB-only window is also expensive during a copy outage.
Use larger reads for rebuilds only, not as a blanket change to the
RPC response size.

## Longer histories and state reuse

The longer trial (`raw/hybrid-long.txt`) adds HYBRID_LONG=1 and
HYBRID_FOLD=1 to the application settings. Each domain still starts
with 32,768 new carts. Append 512 times to each of 256 carts in four
contiguous groups of 32,768 commands. Delivery stays live. Each
group reports its own latency distribution and outstanding count.
Rebuild 131,328 records per reader after settlement.

The optional [client overlay](raw/hybrid-fold.patch) tests using a
process-local serialized state prefix when 16 or more additional
events have accumulated. Only runs 1 and 3 opt in. A cache entry is
never an independent truth source. The application still checks
with the current Gateway, folds missing events, and bypasses the
prefix when replaying a pinned outcome. The test checks this with
a second writer and an old command ID. No shared client source file
or public snapshot semantics change.

| Run | Layout | State prefix | Create/s | Append/s | Delivery/s | FDB window/s | SQL window/s |
|---|---:|---|---:|---:|---:|---:|---:|
| 0 | 7 | off | 6,011 | 4,359 | 4,611 | 254,644 | — |
| 1 | 11 | on | 6,181 | 4,678 | 4,916 | 80,648 | 246,265 |
| 2 | 11 | off | 5,886 | 5,767 | 5,788 | 79,415 | 260,641 |
| 3 | 7 | on | 7,234 | 5,845 | 6,077 | 249,739 | — |

The largest remaining backlog at a boundary was 11 records. These
samples do not bound peak lag inside a group. Each run verified
163,840 SQL rows and completed the independent scan. The longer runs
with the same layout disagree on the effect of the state prefix
across layouts. Run order and machine load may matter. Leave the
overlay disabled. In both hybrid runs, the worker supplied 130,816
matching recent records during commands. The synchronous directory
checks after load took 40–41 seconds, versus 2.6–2.8 seconds for
layout 7. The existing 90-second audit fence cannot support unlimited
growth at that cost.

## Parallel reads

In the preceding runs SQL prefetch completed before the FDB read
started. The current implementation overlaps prefetch with the
authoritative head and directory lookup. It starts one SQL read per
window outside the retry loop, joins it before choosing any bodies,
and checks the stamps anew on each retry. SQL errors and misses use
FDB. The race test makes the copy reader wait for the FDB transaction
to start. This failed on the prior sequential implementation.

Parallel measurements (`raw/hybrid-overlap.txt`) repeat the 128-update
application comparison with the same flags. Both layouts use the
same limits. The last two columns give p99 in ms for each run.

| Operation | Layout 7 events/s | Layout 11 events/s | 7 p99 | 11 p99 |
|---|---:|---:|---:|---:|
| Create | 5,945 | 5,010 | 5.95 / 6.04 | 7.76 / 9.61 |
| Append | 4,904 | 5,176 | 9.98 / 6.96 | 8.66 / 7.36 |
| Delivery | 5,206 | 5,118 | 17.21 / 10.99 | 15.97 / 15.14 |
| FDB rebuild, 32 | 54,167 | 42,165 | 0.93 / 0.84 | 1.43 / 1.24 |
| FDB rebuild, 256 | 202,906 | 77,883 | 1.17 / 0.85 | 5.03 / 5.19 |
| SQL-assisted rebuild, 32 | — | 76,133 | — | 0.76 / 1.00 |
| SQL-assisted rebuild, 256 | — | 318,778 | — | 0.63 / 0.65 |

The 256-record SQL-assisted path completed 66,048 records in 207.5
and 206.9 ms. The control needed 329.2 and 321.8 ms at the same
limit. That is 57% higher pooled throughput. The increase over the
earlier sequential SQL-assisted trial was 35%. That comparison uses
separate runs on a shared host. It is not an estimate of the impact
on simultaneous commands. All rebuild measurements start after
delivery. The write and delivery differences varied between trials.
The new design remains opt-in. A stale or unavailable copy still
costs more than the control, and new stream performance needs work.

TestHybridWindow counts requests issued to the real FDB binding
for versions 14 through 269, spanning nine blocks. Each used one
head Get and one directory range call. Without SQL there were 256
additional body Gets. With versions through 127 copied there were
142. Once the range was covered there were zero. The test requires
equal protobuf records and a frozen through version after another
commit. These are logical API calls per successful transaction.
They do not include copying the log, retries, disk I/O or background
activity. The bulk test also verifies atomic rollback of a mixed
grant containing a conflicting duplicate before accepting an exact
redelivery.

## Propose from a committed local state

The asynchronous copy accelerates scans but cannot prove the latest
state of a cart. To avoid another HTTP round trip on each write, let
the application propose a decision from a local snapshot of its last
confirmed commit. An empty cache proposes version zero. The existing
FDB transaction checks the command ID and digest, then validates the
expected version before committing events, a rejection or a no-op.
A stale proposal retries immediately through the normal lookup path.
A lost response still uses the normal uncertain-outcome retry. Replays
read the recorded version and never cache a speculative result.

The [private overlay](raw/hybrid-propose.patch) requires an explicit
binding to the pure, keyed AddItem handler. It has no external loader
or caller-supplied expected version. Decisions may execute more than
once. Never use this for a handler with side effects. Local snapshots
are disposable and do not change FDB data or authorize any reads.
Two writers for a hot cart can pay for an extra failed commit. The
race tests cover separate Gateway clients, conflicting keys, stale
state, rejection, empty decisions, lost replies and historical replay.
Throughput tests give each cart one writer at a time. They do not
measure a hot cart shared between application processes.

After the offline setup in [the procedure](HYBRID.md), run these
commands separately with the shared host lock. Keep the fold overlay
disabled. The runner builds a temporary Go overlay without changing
the public client. RPC reports lookup, history and commit counts.

```sh
export HYBRID_APP=1 HYBRID_BULK=1 HYBRID_RECENT=1
HYBRID_PROPOSE=1 ../../bin/fleet-lock bash hybrid.sh
HYBRID_PROPOSE=all ../../bin/fleet-lock bash hybrid.sh
```

In the combined comparison (`raw/hybrid-proposal.txt`), only layout
11 uses proposals. Each of its two runs needed 98,304 commits and
zero lookups or history calls. Layout 7 also needed 98,304 lookups
per run. No recent-event hits were needed on layout 11. Both arms
ran one live copy worker during writes. Rates pool counts over elapsed
time. Latencies below are per-run p99 in milliseconds.

| Operation | 7/s | 11/s | 7 p99 | 11 p99 |
|---|---:|---:|---:|---:|
| Create | 6,754 | 7,684 | 4.81 / 5.58 | 4.58 / 4.19 |
| Append | 5,137 | 6,911 | 7.36 / 8.02 | 6.10 / 6.31 |
| Delivery including drain | 5,581 | 7,148 | 10.88 / 11.95 | 11.48 / 12.96 |

A full copy rebuilt 304,841 events/s at 256 records per window
versus 194,645 on layout 7. With no copy, layout 11 managed only
74,105. Offline audit took about 23 seconds versus 1.1 seconds.
These costs remain outside the command timings.

In the matched control (`raw/hybrid-equal.txt`), both layouts used
proposals. Layout 7 delivered 7,582 creates/s, 7,023 appends/s and
7,197 events/s through ACK. Layout 11 delivered 7,627, 7,142 and
7,293 respectively. Differences of 0.6%, 1.7% and 1.3% in two
pairs are too small to claim a general write advantage for layout
11. The write improvement is available without migrating the log.
For fully copied 256-record reads the comparison was 189,136 against
312,348 events/s (+65%). The 32-record path improved from 53,454
to 76,556. The first result requires a wider internal read API and
the second uses the normal page size. The copy and directory add
operational cost, especially if the copy is frequently unavailable.

### Longer histories

Repeat the first command with HYBRID_LONG=1. This separate trial (`raw/hybrid-proposal-long.txt`)
uses 256 active carts after 32,768 creates and four successive blocks
of 128 appends each. Both controls performed 163,840 lookups. Neither
proposal run performed any. Each arm still committed once per command.
The table gives command rates per second for each block in run order.

| Run | Layout | 1–128 | 129–256 | 257–384 | 385–512 | Last block p95 / p99 ms |
|---|---|---:|---:|---:|---:|---:|
| 0 | 7 | 5,446 | 4,909 | 4,620 | 4,444 | 5.94 / 7.93 |
| 1 | 11 with proposals | 7,215 | 6,803 | 6,902 | 7,057 | 4.08 / 6.27 |
| 2 | 11 with proposals | 7,372 | 8,031 | 8,094 | 8,120 | 3.63 / 6.11 |
| 3 | 7 | 5,875 | 5,167 | 4,966 | 4,280 | 6.54 / 9.89 |

Pooled creates rose from 6,800/s to 7,706/s. Appends rose from
4,915/s to 7,414/s (+51%) and delivery from 5,202/s to 7,467/s
(+44%). At the final write boundary the proposal runs had seven
and three outstanding events. All runs drained, passed the SQL
count, checked rebuilt records and tokens, passed the log audit and
confirmed Passed for each active cart's final token. No command
failed. The copy-assisted wide rebuild reached 346,272 events/s
against 263,489 on the control. Without the copy it reached 77,903.
Offline audit took 41.0–41.3 seconds versus 2.6–2.7 seconds.
The 90-second audit lifetime did not expire during these writes.
This does not establish sustained operation across multiple audit
periods, a remote network or a production durability configuration.
