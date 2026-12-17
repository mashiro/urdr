# Sharing SQL writes across delivery grants

In the [first sustained runs](HYBRID_CODEC.md), more than 41,000
events awaited replication at peak. Four delivery workers spent
over four worker-seconds saving during one block in each run.
Those timings include SQL commit and do not identify a checkpoint.

Can one or two writers batch pending grants cheaply enough to
reduce peak lag and keep append tails stable? Reuse the load app's
coalescer. Each replica groups only within its own source. The four
delivery workers remain independent and submit one page at a time.
No timer waits for more pages. A failed group can retry individually.
Only a successful save allows each worker to ACK its own fenced
grant. Lost replies still require byte-for-byte reconciliation.
GROUP_COPY reports writer limit, save attempts and pages including
retries. A save attempt can issue multiple SQL statements.

Use the same sustained binary workload as the codec comparison.
Set HYBRID_COPY_WRITERS to 2, then 1, then omit it for a fresh
control. Compare wall and late rates, ACK rate, peak and final lag,
drain, slow blocks and worst block p95 and p99. Require complete
SQL, replay, log and ACK checks. Require repeatable reductions in
lag without slower late writes before adopting a writer limit.

## Sustained AddItem results

Each trial used a fresh database. Rates use wall time over 40 blocks
of 32,768 appends, with the final eight blocks reported separately.
Below counts blocks below 20,000/s. Latencies are the highest block
percentiles in ms. Save attempts and pages include initial writes.

| SQL writers | Appends/s | Late/s | ACK/s | Below | p95 | p99 | Peak lag | Final lag | Drain ms | Saves / pages |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2 (`raw/hybrid-model-sustained-binary-copy2.txt`) | 24,361 | 20,948 | 24,361 | 4 | 27.93 | 44.44 | 33,247 | 36 | 4.48 | 17,718 / 19,479 |
| 1 (`raw/hybrid-model-sustained-binary-copy1.txt`) | 23,241 | 21,032 | 23,241 | 2 | 27.32 | 88.21 | 32,055 | 2 | 8.89 | 12,675 / 18,275 |
| 4 independent (`raw/hybrid-model-sustained-binary-ungrouped.txt`) | 22,718 | 21,329 | 22,718 | 1 | 24.60 | 84.12 | 20,636 | 32 | 4.72 | 20,520 / 20,520 |

The grouped runs saved 9% and 31% of calls relative to their own
page counts. The independent control saves once per delivered page.
All three reported 1,343,488 ACKs including initial writes, and
passed SQL, replay, log and progress checks.

At their respective maximum save times, two writers spent 4.74
worker-seconds waiting or saving and acknowledged 6,912 events in
block 34. One writer spent 5.06 and acknowledged 4,352 in block 31.
Independent writers spent 3.55 and acknowledged 27,392 in block 33.
The grouped measurements include queue time.

Keep independent writes. Both limits missed the peak lag and late
rate criteria against the adjacent control. The earlier independent
binary runs had higher peak lags at faster arrival rates. In this
series even the first eight blocks slowed in test order from 27,206
to 26,275 to 25,322/s. These shared-host trials do not isolate a
causal penalty or establish an optimal pool size.
