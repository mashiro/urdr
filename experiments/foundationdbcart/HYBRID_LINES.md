# Use the load server's cart state and decision

The [cell comparison](HYBRID_CELLS.md) measured the generated Connect
AddItem path with a scalar quantity. Now share the exact cart type,
event application and decision with tests/load through internal/loadcart.
Keep the PostgreSQL server and the experimental FDB client on their
existing storage interfaces. Both paths still receive the generated
protobuf commands. No dependency on FDB enters the shared model.

Compare the scalar control and the load model on identical sequences
of three rotating SKUs, two units at a time. Version one is the first
AddItem on an empty cart. There is no separate CreateCart request.
Validate every line against the expected rotation and every total
before returning the HTTP response in the model arm. Both arms check
every token and rotated event in FDB history and the durable SQL copy.
A replay must reconstruct the original response after restarting the
joined process. A changed payload under the same command ID must fail.

The model uses the normal JSON snapshot codec after each successful
decision. The scalar arm uses that codec for a number. Expect some
CPU and allocation cost from the map, its encoding and the state
checks. This experiment uses the standard write model. The driver,
SQL history projection and test-only speculative execution overlay
remain specific to the experiment. This is not the mixed query or
SKU totals workload from tests/load/cart.js.

Use the one-cell settings in HYBRID_CELLS.md with HYBRID_CELLS=1 and
HYBRID_DURATION=medium. Run HYBRID_MODEL=lines, total, total, lines
in that order before the sustained trial. Compare throughput, tail
latency, joined CPU cost, retries, lag and final correctness. The
empty setting keeps the preceding single-SKU scalar workload.

## Eight-block comparison

Each run made 32,768 initial calls and appended another 262,144 items.
All four drained and verified all 294,912 SQL and FDB results, audited
the log and checked final progress. Rates include inter-block gaps.
Late covers blocks 5–8. CPU is joined process microseconds per append,
p95 and p99 are the highest block percentiles in milliseconds and
extra counts additional member attempts during appends.

| Run | Model | Appends/s | Late/s | ACK/s | CPU | Extra | p95 | p99 | Peak lag | Final lag |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-model-medium-lines-a.txt`) | Lines | 24,543 | 21,135 | 24,543 | 86.33 | 931 | 46.98 | 60.03 | 156 | 9 |
| B (`raw/hybrid-model-medium-total-b.txt`) | Total | 29,482 | 28,405 | 29,481 | 77.44 | 833 | 17.55 | 23.78 | 12 | 5 |
| C (`raw/hybrid-model-medium-total-c.txt`) | Total | 28,384 | 25,485 | 28,361 | 79.69 | 815 | 22.28 | 29.86 | 207 | 207 |
| D (`raw/hybrid-model-medium-lines-d.txt`) | Lines | 29,969 | 28,523 | 29,969 | 79.08 | 828 | 19.18 | 24.42 | 41 | 1 |

Pooled rates were 26,986/s for lines and 28,922/s for totals. Joined
CPU averaged 82.70 and 78.56 microseconds respectively. The first
pair lost throughput with lines and the second gained. A also spent
2.83 ms reading and 5.52 ms committing versus 2.12 and 4.69 in D.
The 6.7% pooled difference cannot be assigned to map processing.
Use the shared model going forward and compare its local snapshot
codec while holding the workload fixed.
