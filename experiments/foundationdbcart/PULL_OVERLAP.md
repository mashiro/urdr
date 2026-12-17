# Overlap the Pull audit and the first shard probes

Pull previously waited for the audit deadline before issuing any
snapshot reads. Issue the first wave in the same transaction before
waiting on the audit. Validate the deadline before using any result.
A stopped subscriber can issue speculative reads (four with the staged
64-shard setting). The audit key remains a normal conflict read, as
does the selected lane. Keep the existing page validation and ACK.
The [earlier joint change](TAILS.md) also replaced that lane read.

TestOwnerStagedAudit failed on the first wait after one Get. It now
observes five Gets before that wait, then a retry after the audit is
halted. On retry only the audit result is consumed and no grant is
written. Run owner-test.sh and the stamped race suites on both engines.

## Isolated first wave

Use one fresh single-process FDB 7.4.8 ssd-rocksdb-v1 database in
a local 3 CPU, 3 GiB Docker container with 128 MiB FDB cache. Use the
non-race first-write test build with BenchmarkIdlePull for both
versions. Change only delivery.go back to 3cc9b86 for the control.
Run each command in a new process against the same database.

```sh
for build in old new new old new old old new
do
  GOMAXPROCS=2 "./$build/vsystem" -test.run '^$' \
    -test.bench '^BenchmarkIdlePull$' -test.benchtime=3000x -test.count=1
done
```

Two empty shards fit in the first wave. This excludes grant writes,
SQL, ACK and the network client between subscriber and gateway.
The old block means were 344219, 340615, 341560 and 340131 ns/op.
The new means were 255883, 259965, 256770 and 257181 ns/op.
The median fell from 341 to 257 microseconds (25%).

## Loaded comparison

Use [progress reads](PROGRESS_READS.md) at 8,192 first writes/s with
the same [grant timing](ACK_VISITS.md). Reuse progressB as the first
control, then run overlapA, overlapB and the original progress binary
as serialB on fresh local databases. The earlier progressControl ran
between progressB and this series. Require both new trials to qualify,
lower pooled Pull per successful grant and age per event, and at most
10% higher maxima for pending and last-stage HTTP p99.

| Run | Pull ms | Apply ms | ACK ms | Age ms | Peak pending | Final HTTP p95 / p99 ms | Min ACK/s |
|---|---:|---:|---:|---:|---:|---|---:|
| progressB | 5.17 | 1.19 | 3.05 | 207.3 | 5909 | 73.74 / 114.33 | 8165.89 |
| overlapA | 4.05 | 0.99 | 2.74 | 151.9 | 1954 | 42.25 / 56.91 | 8180.18 |
| overlapB | 4.26 | 1.05 | 2.87 | 163.2 | 3325 | 50.36 / 63.88 | 8179.44 |
| serialB | 6.20 | 1.40 | 3.52 | 236.1 | 4619 | 67.92 / 84.35 | 8142.69 |

Keep the change. Both new trials passed, including all 120 scored
progress samples each. The longest adjacent audits including the
pause took 47.94 and 52.10 seconds against 90. Only serialB failed
the trend check in stages one and two. Each run reconciled 1,294,336
events, ACKs and SQL receipts, 2,588,672 units and all 1,228,800
unseeded events through observed ACKs with zero HTTP errors.

Pooled Pull fell from 5.640 to 4.155 ms and age from 221.7 to 157.5 ms.
Apply and ACK also varied, and the final scans took 10–13 seconds
versus 19–20 seconds in the controls. The isolated improvement alone
cannot explain that entire difference. This fixed load does not
establish a new saturation point. Time between visits still matters.
In stage three the mean gaps between same-shard ACKs were 254 and
308 ms. The time-weighted residual estimates were 151 and 188 ms,
close to observed ages of 156 and 193 ms.

New data (`raw/pull-overlap-local.jsonl`) uses the same fields as
the initial control (`raw/progress-reads-local.jsonl`). Sum visits.pull
element 1 over scored stages and divide by the sum of element 0 for
mean microseconds per grant. Divide summed visits.ages by all counts
in visits.totals for mean microseconds per event.

See [two concurrent Pull requests](PULL_SLOTS.md) for the effect of irregular shard visits.
