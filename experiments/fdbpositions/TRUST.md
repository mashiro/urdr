# Bounded delivery under a trusted writer

## Plan before measurement

Test the [proposed trust boundary](../../docs/FDB_DELIVERY.md) on the
isolated single-subscriber, shard-zero model. Keep the existing dense
and sparse controls. Add sparse delivery that trusts immutable log
entries and the original atomic write. Predict constant page work as
lag grows, with delayed detection of an interior deletion. Require
immediate rejection of malformed entries, a short final page, a stale
or edited grant and a nonexistent wait target. Require the separate
audit to detect a skipped entry, block progress and revoke the grant.

Use the same cached local FDB 7.4.8 setup as [the previous probe](OWNED.md).
At 64 and 4,096 pending events rotate the three read paths, two warmups
then 100 observations each. Compare median and p95 for the next 32
events. Then drain 4,096 events in 128 grants per path with durable Pull
and ACK, rotating path order. Count verified events per second of active
Pull and ACK time. Measure reconciliation separately. Reject any healthy
run with a skipped or duplicate position, incorrect lag, failed audit or
lost acknowledgement. This is a storage experiment only.

## Reproduce

Follow the [offline prerequisites](OWNED.md#reproduction) and use the
shared host lock. Run here with fresh labels for each build and run.

```sh
bash local.sh build-trust-repeat probe
bash local.sh trust-repeat 0 2 trust
bash local.sh delivery-repeat 0 2 probe
```

The final command runs the original gap and ordering controls on a new
database. The native tests are separate from ordinary Go tests.

## Local result, December 16

Raw run (`raw/trust.txt`) on one offline arm64 Docker host, two CPUs,
one FDB 7.4.8 single SSD process. All arms used a separate namespace,
one subscriber and fixed 160-byte envelopes. Each sparse position uses
the full commit stamp and transaction ordinal. The read-only timing
includes the checkpoint and total reads but excludes the grant.

| Path | 64 pending, median / p95 (ms) | 4,096 pending, median / p95 (ms) | Log rows read at 4,096 |
| --- | ---: | ---: | ---: |
| Dense with history | 0.622 / 0.747 | 0.717 / 0.824 | 32 |
| Sparse with suffix count and history | 0.630 / 0.781 | 3.175 / 3.720 | 4,096 |
| Sparse with trusted writer | 0.433 / 0.469 | 0.427 / 0.481 | 32 |

All three drains delivered the expected keys and bytes exactly once
in order, with the expected lag before each grant, an empty final Pull,
a successful wait for the last event and a clean final audit. The two
controls recheck the page on ACK. The trusted arm checks only the audit
gate, unexpired stored grant and starting checkpoint before advancing.

| Path | Events/s | Pull p95 (ms) | ACK p95 (ms) | Final audit (ms) |
| --- | ---: | ---: | ---: | ---: |
| Dense | 8,308 | 2.529 | 2.492 | 31.0 |
| Sparse with full checks | 5,257 | 4.630 | 4.465 | 32.8 |
| Sparse with trusted writer | 13,654 | 2.201 | 1.737 | 37.0 |

The trusted arm delivered 1.64 times the dense rate and 2.60 times
the fully checked sparse rate in this run. Both validation work and
position format changed relative to dense. This comparison cannot
attribute the gain to stamps alone. It measures active delivery time
without writes, transport, handler effects, SQL receipts or audit work.
It gives no App throughput estimate or multi-host latency guarantee.

## What broke when the writer invariant failed

After a successful audit, deleting event 16 of 65 let the first grant
contain events 1–15 and 17–33. ACK recorded 32 events through position
33. Passed succeeded for 33 and rejected the missing 16. The next grant
was issued. A full audit detected the deletion, revoked that grant and
blocked Pull, ACK and Passed. It could not undo the earlier ACK or wait.
Deleting a log entry after Pull or removing a history copy also allowed
ACK before detection. A short final page and a malformed envelope both
stopped Pull immediately.

An overlapping Pull failed. An expired grant was replaced with a fresh
ID for the same page. Edited, expired, replaced and repeated ACKs
failed. Four siblings committed while a previous grant was outstanding
remained pending after its ACK. Simulated audit expiry stopped Pull.

This prototype uses a fixed subscription, a ten-second grant with a
250 ms clock allowance and a one-minute audit lifetime. These times are
test inputs. The driver records expected commits independently in memory
and audits between write phases. It cannot recover that reference after
a process crash. A scan error leaves the prior audit to expire. A proven
mismatch persists a halt. Live audit cuts, generation changes, repair,
authentication and application reconciliation remain outside this test.
Keep the current Gateway guarantees. If advancing across a deleted row
is forbidden, the trusted path fails that requirement.
