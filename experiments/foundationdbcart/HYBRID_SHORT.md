# A shorter cell-local namespace

The gateway binds each domain to exactly one source, layout, shard
count and stream type in FDB. All peers check both directions of this
binding before serving. Repeating the source in every mutation adds
bytes even though it is determined by the domain. Trial layouts 14
(stream-first outcomes) and 15 (command-first outcomes) use a byte
string domain as the first tuple field followed by the original
family and key parts. Existing data and metadata keys start with a
text field. Tuple encoding distinguishes those tags and escapes
embedded zeroes. No hashed identifier or process-local alias is
needed. Tokens, leases, checksums and the SQL copy retain their scope.

Do not mix encodings. Existing cells would need a quiescent copy of
all families, an audit, and an atomic cutover of the layout binding
before restart. Reverting after further writes requires copying those
writes back too. Restore the binding and data together on cell loss.
This cannot relieve contention on a single cart or distribute a cell.
Domain and source lengths affect savings. Measure with the same names
in both arms. Check physical transaction writes, storage reads, lag,
late throughput and latency in both orders with opaque IDs. A smaller
log alone does not qualify as an application throughput improvement.

Use the [opaque settings](HYBRID_OPAQUE.md) with stream-first ordering
and the same two processes. Each run uses a new domain in a fresh DB.

```sh
export HYBRID_COMMAND_FIRST=0 HYBRID_OPAQUE=1 HYBRID_JOINED=1
for short in 1 0 0 1; do
  HYBRID_SHORT_KEYS=$short ../../bin/fleet-lock bash hybrid.sh
done
```

The table uses wall time including block boundaries. Late covers
the last four of eight append blocks. p95 and p99 are the highest
per-block values. Read and commit are mean times weighted by packet
members. MiB counts storage-process physical reads during appends.
Lag is the number of unacknowledged events at the final boundary.

| Trial | Short keys | Appends/s | Late/s | ACK/s | p95 ms | p99 ms | Read ms | Commit ms | MiB | Lag |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-short-a.txt`) | true | 22257 | 20816 | 22255 | 23.30 | 36.92 | 5.09 | 4.65 | 15.73 | 34 |
| B (`raw/hybrid-short-b.txt`) | false | 21521 | 20245 | 21469 | 22.17 | 32.24 | 5.06 | 5.12 | 12.77 | 636 |
| C (`raw/hybrid-short-c.txt`) | false | 21132 | 19833 | 21104 | 22.66 | 30.95 | 5.21 | 5.17 | 12.71 | 351 |
| D (`raw/hybrid-short-d.txt`) | true | 22106 | 20688 | 22105 | 22.69 | 39.51 | 5.06 | 4.81 | 15.81 | 4 |

Each trial reconciled 294,912 events with zero write retries.
The head key of cart zero shrank from 67 to 31 bytes. Transaction
process writes during appends fell from about 187 to 155 MiB,
and storage writes from 152–154 to 119–120 MiB. Pooled appends
rose from 21,325/s to 22,181/s (+4.0%) and late throughput rose
from 20,037/s to 20,752/s. Both orders improved commit time but
physical reads and p99 increased. Use the shorter layout in both
arms of the next experiment. Keep the default unchanged.
