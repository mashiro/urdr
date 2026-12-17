# Uncorrelated command IDs

Repeat the [outcome locality comparison](HYBRID_ORDER.md) with
deterministic 128-bit opaque IDs. The driver hashes the cart number
and version and encodes the first 16 bytes in hex inside the measured
interval. These identifiers have no useful shared prefix. Keep
everything else fixed between arms. Compare only within this pair:
IDs are longer and more expensive to generate than the decimal IDs.
A repeated ID on the same cart would violate the expected reply
version and fail the run.

The command-first layout should lose its locality advantage here.
Do not choose a default from the decimal workload. Require wins in
both execution orders on uncorrelated IDs before considering one.
Keep validation, independent clients, command replay, the grant
fence, live SQL copy and post-load checks intact.

Use the same exports as the joined comparison with HYBRID_JOINED=1
and HYBRID_OPAQUE=1. Run the layouts in the opposite order.

```sh
for order in 0 1 1 0; do
  HYBRID_COMMAND_FIRST=$order ../../bin/fleet-lock bash hybrid.sh
done
```

The table uses wall time including block boundaries. Late covers
the last four of eight append blocks. p95 and p99 are the highest
per-block values. Read and commit are mean times weighted by packet
members. MiB counts storage-process physical reads during appends.
Lag is the number of unacknowledged events at the final boundary.

| Trial | Command first | Appends/s | Late/s | ACK/s | p95 ms | p99 ms | Read ms | Commit ms | MiB | Lag |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-opaque-a.txt`) | false | 19309 | 17798 | 19233 | 27.35 | 37.62 | 5.69 | 5.61 | 12.72 | 1038 |
| B (`raw/hybrid-opaque-b.txt`) | true | 20817 | 19363 | 20643 | 23.41 | 45.87 | 5.26 | 5.26 | 16.66 | 2190 |
| C (`raw/hybrid-opaque-c.txt`) | true | 21192 | 19973 | 21086 | 23.73 | 30.44 | 5.15 | 5.21 | 16.84 | 1312 |
| D (`raw/hybrid-opaque-d.txt`) | false | 21259 | 19978 | 21161 | 23.15 | 31.37 | 5.15 | 5.18 | 12.95 | 1230 |

All runs reconciled 294,912 events each without write retries.
Command-first outcomes averaged 21,003/s vs 20,237/s (+3.8%).
The last four blocks averaged 19,663/s vs 18,825/s. Both gains
came from the first pair. The second pair slightly favored stream
first. Storage reads were higher in both command-first runs, in
contrast to the decimal workload. There is no consistent win here.
Keep the existing stream-first layout for the opaque workload.
