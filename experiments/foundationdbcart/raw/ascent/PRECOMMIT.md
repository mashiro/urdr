# Single ascent on three storage owners

Use a single automatic c7i.xlarge Spot allocation of three with the
Ubuntu 24.04 container, 50 GB medium SSDs, one FDB double ssd-2
generation, 65,536 seeded carts, three transaction and Storage roles.
Keep the same rank split and binaries as 0632191. Run unique AddItem
at 512, 640, 768, 896, 1024 and 1280/s, once, in ascending order.
No crossover, restart, new group or replacement. Allow 1320 seconds
from submission for provisioning and work, 180 for capture and 300
for removal and verification. USD 0.2019 group estimate and USD 3
rolling-day ceiling including a USD 0.02 per node-hour allowance.

Require full membership, replication and stable storage, zero queued
and in-flight movement, stable move-write counter over three preflight
samples. Require the existing seed/workload key, replica and 10/30/49 s
per-rank read/write checks. Record intervening movement separately.
Keep CAPACITY.md warm-up (10 s), score (40 s), no unsent, dispatch
limitations or errors, at least 99% in-window success, p99 below 1 s,
complete non-growing backlog and drain within 30 s. An overload does
not short-circuit later rates when the stage settles safely.

A DRAIN line closes each measurement on the producer before proceeding.
The one post-run indexed audit covers the entire seed, outcomes, event
copies, log, SQL receipts and totals and all ACKs. An interruption leaves
completed measurements visible and outstanding proof unconfirmed.
No estimate of a scaling factor, repeated capacity or hardware isolation.
Tue Dec 15 03:57:10 UTC 2026
