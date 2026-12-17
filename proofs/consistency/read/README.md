# Local stream reads and snapshot replay

The current command read, cache hit and direct read all return 100
for a stored 1 under a conversion multiplying by 100. stream.go:140-151
uses the original wire bytes whenever an upcaster is installed. Without
an upcaster the decoded fast path is retained.

Conversion-100 and Conversion-1 pass. Conversion-legacy reuses an already
converted message and reproduces 10000. Each run reaches four states.
The Go overlay checks the same pure converter. tests/upcast_test.go
also covers mutation in place and repeated reads of newly appended events.
See [the legacy control](Conversion-legacy.cfg) and [integration](../../integration/README.md).

## Boundary model

Read.tla refines the first exercise by selecting a frozen history, snapshot
and request in Init. Fold is the independent full-prefix reference. Load
chooses the path and Step consumes one event at a time. Correct checks the
last version, state and absence of a requested future version.

| Model | Go path and boundary |
| --- | --- |
| Target | stream.go:469-483, 279-292. Zero means latest. A positive request beyond the head yields NotFound and zero state/version in Go. TLC checks the internal last version and missing predicate. |
| Hit | stream.go:240-276 and statecache.go:64-72,226-247. A positive request in [base,tip] takes exactly request minus base cached events. Snapshot replacement removes the prefix through base. |
| Eligible, snapshot, missing | store/store.go:64-73 and store/postgres/events.go:128-182. Match schema and version at most the inclusive upper bound. Return events strictly after the snapshot or zero, ascending through the bound. stream.go:320-355 applies this tail. |
| fallback, range | stream.go:325-338,357-385. A decode error discards the tail and restarts at zero. Disabled snapshots go straight to Load. store/postgres/events.go:46-83 uses exclusive After and Before, with Before zero for latest and request plus one otherwise. No row limit. |
| refresh | stream.go:300-319,357-385. With keep, latest, shared and no replacement, fold the cached prefix through tip and read strictly after tip. The test sets the shared flag directly. |
| Prefix | stream.go:22-26,116-123,259-276. A valid JSON snapshot represents the prefix exactly. TLC collapses the cached fold to Prefix(Start). Go constructs the cache using appended and snapshotted and executes the fold. |

Both checks enumerate all 121 histories of length 0 through 4 over add one,
double and clear. For every base from zero through length, try valid, bad
JSON, mismatched schema, disabled snapshots and cached reads with requests
zero through length plus one. Cached and shared modes vary tip from base
through length. Shared refresh uses only latest. Base zero means no snapshot.

- Read-FALSE.log completed 22,826 inputs, 118,656 generated states,
  95,830 distinct, depth 6, queue empty. No violation.
- Read-TRUE.log deliberately skips the first event after a valid snapshot.
  Two additions with base 1 and latest yield 1 instead of 2. This injected
  failure is unrelated to the conversion finding.
- paths.log passed the same 22,826 inputs. The test checks the returned value,
  version, error, read route and range arguments. It counts 2,931 cache
  hits, 1,549 refreshes, 4,785 valid snapshots, 8,609 missing snapshots,
  1,854 decode fallbacks and 3,098 plain range reads.

This assumes contiguous immutable events, a fixed head, sufficient cache
space, one stream and schema, and deterministic Apply. The boundary sweep
uses no upcaster. The Store double implements the read contract. SQL was
inspected only. Snapshot creation cadence (stream.go:400-412), malformed
event bytes, concurrent reads or deletion, overflow, remote paths, FDB,
database durability and unbounded histories are outside these checks.

## Reproduce

Follow the [setup and verification steps](../../README.md).
