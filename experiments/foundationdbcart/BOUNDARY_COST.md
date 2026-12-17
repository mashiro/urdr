# Local predecessor evidence for grant cuts

## Before implementation at 57a4a95

[Pull](_dense/delivery.go) checks the log range and equal history copies
for all candidates before cutting. On first issue only, movePage reads
history(id, version-1) for each interior first occurrence above version
one through the first foreign source. Up to 31 blocking Gets include event
bodies. Neither prefix copy covers that earlier row. Takeover uses Active.End.

[Activation](ACTIVATION.md) audits staged and installed heads, histories
and outcomes before writing origin, guard and active import together.
historyOrigin checks origin against the caller's generation (7 cannot
stand in for 8), then reads stage/rows/source-head. Missing origin also
means never imported. Missing head also means headless. Neither absence
proves local continuity. A checkpoint digest covers the whole inventory,
not an individual lookup. Reject that shortcut without new evidence.

Hypothesis: mirror each immutable history insertion with an explicit
local or imported marker at the same stream and version, including
installation. Read it in place of the predecessor body. Expect equal
Gets and smaller values, paying one extra Set per history insertion.
Compare actual tuple keys and stored values on fixed pages with no,
late and adjacent incoming records. Reject for changed bounds, order,
retry or legacy behavior, trusting absent or invalid evidence, serving
partial installation, new coordination, or admitting a predecessor
fault rejected by history. Keep even a negative result test-only.

## Decision

**Reject replacement.** With a valid marker, delete the installed z1,
replace it with invalid protobuf or substitute a1. The two current log
and history copies still agree. History reports DataLoss. The marker
would issue the first record and z2 would lead the next page, bypassing
the check. Reading the predecessor again restores that specific check
and gives up the saving. Neither method verifies arbitrary payload
tampering. Keep [the existing policy](MOVE_BOUNDARY.md) unchanged.

The [comparison build](boundary_cost.py) inserts a Set beside the actual
history Set in CommitDecision, applyMember and insertPage. It switches
only Pull's first-issue classifier. The marker key replaces history with
mark under the same domain, source, stream and version. The nine bytes
are a local/imported byte and the first eight SHA-256 bytes over key
and flag. This catches accidental damage and swaps in the fixture.
It offers no authentication or protection from a valid stale rewrite.
No remote lookup, new shared counter, writer Get or wire field.
Install derives the flag from the copy path under the single-hop,
trusted source assumption. The manifest does not audit these markers.

The [tests](_dense/boundary_cost_test.go) first failed when the history
control issued a grant despite missing evidence. The candidate refuses
missing, empty, flipped and misplaced required markers without advancing
a lane. A mixed writer fleet or old histories would need verified backfill
or full history fallback. Never interpret absence as local. Existing
grants keep their exact ranges even with missing markers. Replay after
an unknown committed grouped write adds no writes. Partial installation
permits neither direct nor grouped writes and enqueues nothing. The
generation 7 reader matches history after generation 8 activation.
The origin control demonstrates the generation error and both ambiguous
absences. The original move tests also run against the overlay, including
chain order, decision paging, restart, skew, stale Ack and legacy rollback.

## Encoded cost on the double

Use one shard in cells A and B. Write version one directly for 32
distinct streams in distinct buckets. Move the last N from B to A,
drain A's local first versions and append all second versions in four
groups of eight. Compare each new grant against history until all 32
are acknowledged. Vary predecessor event data between 1 and 4096 bytes.
Counts below are additional classification Gets and actual packed key
and returned value lengths, excluding the shared candidate checks.

| Incoming N | Grants | First Gets each | Total Gets each | History key bytes | History value bytes (1 / 4096) | Marker key / value bytes | Extra Sets A + B | Extra Set bytes incl. keys |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1 | 31 | 31 | 1023 | 1348 / 128355 | 930 / 279 | 64 + 0 | 2496 |
| 1 | 2 | 31 | 31 | 1023 | 1346 / 128353 | 930 / 279 | 64 + 1 | 2535 |
| 31 | 32 | 1 | 31 | 1023 | 1346 / 128353 | 930 / 279 | 64 + 31 | 3705 |

Every interior stream is checked once across this suffix. After a cut
it leads the next grant. Dense cuts still revisit 528 candidate records
across 32 pulls versus 32 with no move and 33 with one late move.
History adds zero Sets. Candidate totals cover both versions and all
installations, one 30-byte key plus nine bytes per history insertion.
These lengths exclude FDB overhead, replication and retries. They
measure neither network traffic nor performance.

## Offline reproduction and native gates

From experiments/foundationdbcart with cached dependencies only, run

```sh
bash owner-test.sh -race -vet=all -timeout=60s -v
python3 -IB -m unittest discover -s owner_model
```

The script uses a temporary module and local transaction double for
baseline, readcontract and marker comparison. The model covers grant
ordering independently. No native cluster or load test was run.

Require a solution to the corruption counterexample before adoption.
Repeat [activation acceptance](ACTIVATION.md#publication-blocked-pending-native-acceptance)
with independent replicated cells and projection storage. Audit all
marker and history pairs against an external ledger through backfill,
mixed issuers, partial installs, ambiguous commits, restart and loss
of either cell. Require identical ordered grants, no stale progress,
gaps or duplicate effects. Budget bytes, conflicts, hot-lane catch-up,
blocked age and unaffected p95 and errors before testing. A hot stream
still shares its head and shard counter. New cells require fenced data
movement and retained old delivery. Source failure can still block
predecessor effects and waits. The shared projection file remains a
single failure point. No availability or scaling result follows here.

See [ordered predecessor windows](BOUNDARY_PIPELINE.md) for the offline
comparison that retains the full history check.
