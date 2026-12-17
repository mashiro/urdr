# First-issue candidate limits

## Safety and hypothesis before tests at 8b3699c

Keep whole delivery and acknowledgement, destination receipts with effects,
and waits through acknowledged positions only ([SPEC](../../docs/SPEC.md),
[API](../../docs/API.md)). Never expose unchecked records. On expiry
validate exactly the stored interval again, even after growth or takeover.
Keep the [incoming cut](MOVE_BOUNDARY.md) and ordinary conflicting reads.
The public docs do not prescribe 32-row lookahead. The experimental
[copy barrier](BOUNDARY_PIPELINE.md) explicitly requires every current
candidate including the suffix to match before classification. As in
[the marker rejection](BOUNDARY_COST.md), reject on any previously
detected required fault escaping that Pull, even if a later Pull fails.

Compare 32 with four after a confirmed cut, otherwise 32. Four leaves
room to observe another cut. Use only the last committed fresh issue's
cut bit per Gateway and subscriber lane. Cold starts use 32. No learning
on retry or Ack. Expect fewer dense copy comparisons, possible surplus
grants after isolated cuts and delayed detection outside four. Reject
also for altered takeover, partial progress or lost dependency boundaries.
Count logical work on intact lanes separately from fault witnesses.
No latency or throughput hypothesis.

## Decision and lower bound

**Reject the smaller read.** Number rows from one. With 33 distinct
second versions and only row 2 incoming, the first Pull sees 32,
cuts after row 1 and receives its Ack. Now damage only the history
copy of row 33, previously outside the page. At the same checkpoint
[Pull](_dense/delivery.go) checks rows 2 through 33 and fails before
writing a grant. Four checks only rows 2 through 5. Those can be
delivered and acknowledged before the next Pull detects the fault.
The test varies the bad copy across all 32 positions of the second
page. A mismatch inside four blocks both. The other 28 permit this
advance under the proposal. No delivered row needs to be corrupt.

There is a second loss even if candidate copies match. In the sparse
case below, remove row 13's version-one history. After Ack through 8,
the control needs that predecessor and fails. Four ends at 12 and
13 becomes a leading row, whose predecessor movePage never checks.
The reduced predecessor count can represent permanent loss of evidence.

Fix the past decisions and any random choices on an intact run.
For each of m = min(32, tail minus checkpoint) rows, an unread history
copy could differ from its log value at the transaction read version.
The observations would be identical, yet the required result changes
from success to failure. The same argument applies to an unchecked log
row. Prior validation cannot exclude intervening damage or supply this
transaction's conflict coverage. Without new trusted evidence, successful
first issues need m log rows and m copy checks each, even beyond a cut.
This bounds logical comparisons under the existing representation, not
RPCs. Adjacent incoming rows force singleton grants, hence at least
32 + 31 + ... + 1 = 528 of each for the closed dense fixture. With
32 always available the bound stays 32 per issue. Checking all 32 and
then capping delivery saves no copies and can still skip predecessors.

## Counterfactual work on intact data

Run from experiments/foundationdbcart with local Python only.

```sh
python3 -IB -m unittest discover -s owner_model
python3 -IB owner_model/candidate_limit.py
```

The [model](owner_model/candidate_limit.py) drains 32 distinct second
versions on one ready lane with all effects ready. Incoming positions
identify foreign version-one predecessors. Each entry gives **Pulls /
candidate copies / predecessor Gets**. Each nonempty Pull has one Ack.
Restart before every fresh issue reproduces fixed counts in every row.
Switch alternates two Gateways retaining independent last decisions.

| Incoming positions | Fixed 32 | Warm | Switch |
| --- | ---: | ---: | ---: |
| None | 1 / 32 / 31 | 1 / 32 / 31 | 1 / 32 / 31 |
| 32 | 2 / 33 / 31 | 2 / 33 / 31 | 2 / 33 / 31 |
| 2–32 | 32 / 528 / 31 | 32 / 150 / 31 | 32 / 177 / 31 |
| 3, 5, …, 31 | 16 / 272 / 31 | 16 / 90 / 31 | 16 / 116 / 31 |
| 2–16 then local | 16 / 392 / 31 | 17 / 105 / 30 | 18 / 132 / 29 |
| 9 | 2 / 56 / 31 | 3 / 56 / 30 | 2 / 56 / 31 |

With 64 shards and full probing, each extra Pull issues 128 snapshot
Gets (counter and lane), one ordinary selected lane Get, one log range
and a lane Set. Each extra Ack adds one snapshot counter Get, one
ordinary lane Get, one range and a lane Set. Thus sparse warm adds
one of each call and 128 probe Gets without saving a candidate.
Abrupt switch adds two of each call and 256 probes. Dense always
issues 4096 probes and 32 Ack snapshots. Exclude idle polls, retries,
Passed, application work and contention.

For C candidate and P predecessor Gets, event data bytes are Cx for
the Pull log range, Cx again for history, Py for predecessor history,
32x each for Ack log and Ack history. Vary current x and prior y
independently. At one byte each the counts above give bytes directly.
At 4096 each, dense fixed reads 2,162,688 per candidate side versus
614,400 warm and 724,992 switching, plus 126,976 predecessor bytes
and 131,072 per Ack side across the drain. These exclude encoding,
keys, lane metadata and transport. See [encoded fixture sizes](BOUNDARY_PIPELINE.md)
for a different accounting basis.

Fixed needs no hint. Warm needs one logical bit per retained
(source, subscriber, shard) per Gateway, one lookup and one update
per successful fresh issue. Two Gateways can double retained entries.
Actual keys, map overhead, synchronization and eviction cost extra.
No durable writes for hints. A miss restores 32. Stale hints change
work and cannot justify skipping checks.

The [tests](owner_model/test_candidate_limit.py) also verify an active
20-row interval survives growth and a cold or narrow takeover, including
last-copy damage and partial Ack rejection. A successful reissue of
length r adds one Pull with probes, one range and r copies, no predecessor
classification. This interval model assumes valid lease and identity
checks and does not simulate fencing or transactions. No native evidence
or change to defaults. The hot lane remains serialized, a failed source
can still block effects, and added cells still require fenced moves and
retained source delivery.
