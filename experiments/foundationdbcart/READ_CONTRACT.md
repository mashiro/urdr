# Dense command read experiment

## Before implementation

Hypothesis from [paired reads](READ_OVERLAP.md): on #47's fresh explicit
IDs, independent calls can overlap. One combined call can issue two Gets
in a single read transaction and avoid the empty range and a second call.
Expect an extra head on hits and potentially a wasted range in parallel.
Reject if call counts or ordering disagree, any replay, error, state or
retry differs under a fixed schedule, speculative work escapes the attempt,
or speculative state reaches decisions or cache before lookup validation.
No latency or throughput inference from unit tests.

Keep serial as control. Opt in only on a fixed dense owner with pure
decisions. Skip speculation with external input, expected versions
(independent history can predate lookup and cause a premature abort),
or no lookup. Request after zero without touching the cache. Consume only
on a miss in the same attempt, stream and actual starting prefix. Discard
even history errors on prefix change. Resolve lookup first, cancel and join
unused work. Retain original pinned replay, paging and commit conflict
checks, including saved outcome before version, across retries.

## Offline check

From this directory, with the repository Go toolchain and dependencies
already cached, run

```sh
GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOWORK=off python3 -B read_contract.py -race -v
```

[read_contract.py](read_contract.py) makes a disposable Go overlay and
runs named files only, with one build job. It reuses the dense cart,
generated AddItem binding and lostReply double from [_dense/app_test.go](_dense/app_test.go).
No listeners, DB, native library, proto generation or load. The overlay
changes the lookup and first history call sites in the compiled copy of
the real client, following [command.patch](command.patch). It leaves
authorization, request hashing, retries, rejection decoding, fold
validation, cache, decision, commit and result reconstruction in place.
No public wire or default build change.

* Configure once before registration with
  `urdr.DenseReads(app, client, mode, combined)` in the overlay.
  `serial` and unconfigured Apps call the original methods. Pass nil for
  client to retain Connect. Use the same immutable owner for all calls.
* `parallel` starts latest History in one goroutine and performs Lookup
  on the caller. On error or hit cancel History, then join it even if
  cancellation lost the race. A client must honor its context. There is
  no promise of simultaneous execution, matching read versions or that
  a canceled server stopped work. An older page can cause a stale
  decision and retry. Only use replayable, side-effect-free folds and
  decisions with the dense commit checks. A command with a loader stays
  serial even on retries. A generated key skips initial lookup.
* `combined` takes a private callback. [firstPage](_dense/read.go)
  issues both Gets before resolving the saved outcome. On a miss wait
  for head and range only for nonempty history. Return decoded page
  failures separately from lookup and transaction errors. A transaction
  failure can retry the whole lookup, even if the prefix later changes.
  Cancellation checks between waits cannot interrupt native MustGet.
* Request version zero without a speculative cache.get, which would
  change LRU order. Only the miss fold gets this attempt's context.
  A nonzero prefix causes a normal History call, discarding the page
  and its error. This deliberately wastes work on warm streams.
  Positive replay pins from the start, zero uses the client's noVersion
  path, and rejection and mismatch bypass folding. No speculative
  History call populates the cache by itself.

## Unit observations

The triples are **read calls / point Gets / range calls**. Read calls
are counted at the Go double boundary, including a combined invocation
as one. Gets and ranges are the double's logical model of the dense
methods. The existing dense History calls GetRange even on an empty
interval. Physical operations, bytes and elapsed time are unknown.
The double finishes issued reads even after cancellation in these rows.
The separate blocking double verifies overlap, cancellation and joining.
Commit calls are separate and their internal operations are excluded.
Verbose test tuples give Lookup, History, combined, Gets, ranges, commits.

| Scenario | serial | parallel | combined | commits |
|---|---|---|---|---|
| New explicit key on empty stream | 2/2/1 | 2/2/1 | 1/2/0 | 1 |
| Saved v0, rejection or mismatch, each after later writes | 1/1/0 | 2/2/1 | 1/2/0 | 0 |
| Saved v1 after later writes | 2/2/1 | 3/3/2 | 2/3/1 | 0 |
| Lost commit reply and one pinned failure before range | 5/5/2 | 6/6/3 | 4/6/1 | 1 |
| 65 rows, append after first page, retry at 66 | 6/6/4 | 7/7/5 | 5/7/5 | 2 |
| Prefix filled during lookup, including nested empty command | 3/3/2 | 4/4/3 | 3/4/3 | 2 |
| Loader, stale commit, retry and replay | 6/6/3 | 6/6/3 | 6/6/3 | 2 |
| Two Apps race same key plus later append | 7/7/4 | 7/7/4 | 4/7/2 | 3 |
| Mismatch plus latest error before range | 1/1/0 | 2/2/0 | 1/2/0 | 0 |
| Miss plus latest error before range | 2/2/0 | 2/2/0 | 1/2/0 | 0 |

In a parallel-only schedule, History finishes on an empty stream, a
writer appends, then Lookup misses. Commit aborts, and retry succeeds
with the later event included (4/4/2, two commits). A supplied nonzero
expected version on an empty stream aborts before commit (2/2/1).
A generated key without initial lookup uses 1/1/1 and one commit.

On a hit the parallel latest page is wasted. Combined wastes a head
Get but never waits on it. Both discard a full first page on the
65-row retry and prefix change. The first three pages stay pinned at
65 until the stale commit forces another lookup. On lost reply only
the pinned read retries after the hit. The loader runs once on miss
and never on replay. Pre-canceled eligible attempts do no reads.
These observations support the ordering and call-count predictions
only for these schedules. The in-memory store uses one stream and
models saved input comparison, atomic commits and 32-record pages.
It does not exercise dense tuple encoding, FDB retries or transport.

## Before an authorized native comparison

The native adapter [_dense/read_fdb.go](_dense/read_fdb.go) is **not
compiled or run** by this check. Generate `read_contract.overlay(tmp)`
using an absolute temporary Path in the same checkout as the future
build. Use that JSON with Go's -overlay, -tags=readcontract and the
dense experiment's FDB modfile and native installation. The overlay
extracts the existing dense range body into g.denseRange shared by
both paths. Check the resulting gateway, including its key, count,
event and position checks. In a private dense harness with an opened
gateway g use `urdr.DenseReads(app, g, mode, g.readBoth)` for **all**
arms for in-process correctness. Confirm the same durable source,
replay after response loss, pinned and zero results, rejection details,
wrong input, cancellation and retry budget, corrupt pages, independent
snapshots, failed transactions, concurrent writers and cache eviction.
Force different read versions in both orders. Verify the durable audit.

For an RPC comparison first provide an equivalent private transport for
the combined callback, including page errors, authentication, limits,
deadlines and telemetry. Keep DB access on the Gateway. Never compare a
direct callback against two transported calls as a transport win.
Retain #47's pressure stop. Require separate approval and available VM
headroom, matched restored templates, layouts, both orders, four stable
repeats and probe-off controls as in [READ_OVERLAP](READ_OVERLAP.md).
Count extra reads, bytes, canceled work, retries and distinct outcome,
head and range waits. Check per-phase scheduled tails, skips, commit
and ACK tails, CPU and durable audits before adoption. Hot keys still
contend on commits, and extra reads can increase shared cell pressure.
This does not change routing, capacity placement or failure isolation.
