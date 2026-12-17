# Sustained offered arrivals through the cart service

The [long saturation screen](HYBRID_CART_MINUTE.md) saw growing
commit times and a failed drain. Measure whether the complete
service can keep up at 21,000 AddItem arrivals/s. This offers 5%
above the target. Use the shared binary model and existing SQL
replication. Keep the 256 cart writers and 40 blocks of 32,768
appends for a 62.415 second offered interval. No traffic is dropped.

Set HYBRID_PACE=1 with HYBRID_DURATION=sustained. Schedule from
one monotonic clock at the end of initial writes. Never reset it
to absorb a slow block or writer. Each writer remains sequential
per cart. A late request waits behind prior commands and block
barriers. Measure both RPC duration and latency from intended
arrival through response. Count completions by elapsed second
including catch-up and partial final seconds. Keep SQL, log, ACK
and expiry gates. Report complete seconds under 20,000, queue
growth and worst scheduled percentiles alongside aggregate and
late rates. No claim about unbounded queues or mixed k6 traffic.

Try the independent baseline and the single queue uniform head
cache. Keep defaults unchanged if either cannot meet the offer
or its worst tails or durable progress regress. Results from a
single local pair require confirmation.

## Single-cell baseline

The independent baseline (`raw/hybrid-model-sustained-binary-offer.txt`)
passed all checks for 1,343,488 events including initial writes.
It completed 1,310,720 appends in 63.874 s (20,520/s). The final
eight blocks ran at 19,685/s. Twelve of 63 complete seconds fell
below 20,000, with a minimum of 15,418 in second 41. At 62 s,
26,824 scheduled commands had yet to return. The highest block
p99 was 43.52 ms for the RPC and 1,486.89 ms including the wait
from scheduled arrival. Sampled replication lag peaked at 1,113
and ended at one. The mean obscures queue growth before the RPC.

The comparison stopped before the cached arm. Move to [independent
shop scaling](HYBRID_SCALE_OUT.md) to test additional capacity.
