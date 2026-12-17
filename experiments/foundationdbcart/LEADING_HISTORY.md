# Leading history and delivery

## Hypotheses and rejection criteria before testing at 6c9fba6

Keep [the smaller candidate rejected](CANDIDATE_LIMIT.md). Test the
existing [move boundary](MOVE_BOUNDARY.md) with full candidates. Try to
falsify universal predecessor detection by deleting or corrupting only
the immediately preceding history value after a full page, after draining
a short tail and at the first destination write. Contrast damage to a
candidate, an interior dependency and a well-formed unknown source.

Independently expect unchanged ordered effects, one durable receipt per
position and source-local waits through whole Ack under the rollback
consumer. Reject on any premature effect, duplicate, changed retry range
or false checkpoint. Distinguish a history read error from a false wait.
Assume intact lanes, current records and application state. Compare the
read cost and blocking scope of checking every fresh lead in a model.
Require a delivery failure or independent integrity requirement before
adding a Gateway guard. No throughput or native durability claims.

## Decision

Keep the current issuer. The initial test expected DataLoss on row 33
after removing history 32 following Ack. Pull succeeded. This disproves
universal detection even with the current 32-record page. The public
[API](../../docs/API.md) and [SPEC](../../docs/SPEC.md) require no such
lookahead. The experimental copy barrier still covers every candidate
before cutting. Nothing here justifies shrinking it.

[Pull](_dense/delivery.go) compares each candidate log value with its
history bytes. On fresh moveBoundary grants it classifies only the first
occurrence of each stream after the leading stream, through the first
incoming cut. Version one needs no predecessor. A foreign predecessor
at index zero already starts a grant. Reading it cannot improve that
boundary. Ack and takeover recheck the stored interval. Passed validates
the requested positions and compares the subscriber checkpoints. None
of these operations audits the entire prefix.

## Evidence from the [Gateway tests](_dense/leading_history_fake_test.go)

- A 33-event decision splits at 32. On a short lane, damage after Ack
  of version one also survives an ordinary append of version two.
  The first subscriber applies the intact successor in order. Its wait
  changes from false to true on Ack. Passed for the damaged local
  position itself returns DataLoss even after Ack. A lagging subscriber
  gets DataLoss on Pull because the bad value is still a candidate.
  This is lost availability for those reads, with no false success.
- After activation, remove or corrupt installed version three, change
  its payload or substitute an unknown or local source. ReadHistory
  fails against retained evidence. Destination version four can arrive
  first. The [application](_dense/projection_fake_test.go) rolls back
  until source delivery supplies versions one through three. After
  effect commit, lost Ack, projection reopen and tail growth, takeover
  repeats only version four. The stale Ack fails. Seven receipts across
  both streams and exact ordered positions for the moved stream survive.
  Version five still waits. The old delivery Gateway also continues if
  the predecessor disappears between an incoming cut and its next Pull.
- Interior missing or malformed history blocks even the unrelated first
  row. PositionSource checks a nonempty scoped envelope. An unknown
  source still looks foreign and cuts. A changed payload also passes
  classification. Forging both interior imports as local in opposite
  moves recreates the [cycle](MOVE_BOUNDARY.md). Both whole grants roll
  back twice and retain their intervals forever under unchanged retries.
  Their leads are version one. Checking leads cannot repair this separate
  liveness failure. Trusted provenance remains essential.

Ordering depends on the shared version check and atomic receipts with
effects. A handler that blindly Acks can overtake even on intact data
(see [the negative control](_dense/predecessor_fake_test.go)). A local
copy says nothing about the application commit or remote checkpoint.
A source outage can therefore stall the dependent grant and its lane.
No inference covers coherent damage to both candidate copies, lane
state, staging and origin together, or loss of application receipts.

## Cost and retention

The [fixed-width model](owner_model/test_leading_history.py) enumerates
128 layouts of seven distinct second versions, seven initial tails and
seven single missing predecessors each. Only the initial and newly
appended leads escape permanent faults. Incoming leads created by cuts
were checked earlier. With 65 local second versions, rows 1, 33 and 65
escape. The model assumes intact candidates and immediate Ack after one
reissue per grant. It models neither transactions nor application effects.

Repeating the interior shape check on every fresh lead above version one
would add one conflicting Get and decode per such grant. For 32 distinct
second versions this raises predecessor Gets from 31 to 32 on a local
page and from 31 to 63 with incoming rows 2–32. At 4096 prior payload
bytes each the extra payload is 4096 or 131072 bytes, excluding framing.
A hot stream drained after each append pays every time after version one.
A failed check aborts that Pull before issue, holding all following rows
on the subscriber lane and potentially delaying dependent lanes. Other
lanes can still be polled separately. A fresh-only check misses later
damage and cannot authenticate provenance. No new delivery gate is
justified. Use independent history verification for integrity.

Dense keeps history and [staging](ACTIVATION.md) and has no prefix
trimming path. Public whole-stream deletion after reactors pass permits
no ID reuse. Command outcome expiry does not trim events. Future prefix
trimming would need an explicit retained floor and evidence for
classification, history, retries and outstanding waits before treating
absence as legal. Added capacity still requires fenced moves, retained
source delivery and shared projection coordination.

## Offline reproduction

From experiments/foundationdbcart with the local Go toolchain and cached
modules only, run

```sh
python3 -IB -m unittest discover -s owner_model
bash owner-test.sh -race -vet=all -timeout=30s
```

The script disables module downloads and uses transaction doubles.
The first two builds run the new tests. The marker and pipeline builds
run their existing filtered suites. No live database or load test.
