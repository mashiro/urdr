# FoundationDB experiments

For the supported subset, start with the [optional FoundationDB client](../docs/FOUNDATIONDB.md).
PostgreSQL remains the full-featured store. These trials answer different
questions and use different binaries.

| Path | What it exercises | How to check it |
| --- | --- | --- |
| [Public client](../store/foundationdb/client.go) | `urdr.ConnectClient` and [layout 17](../internal/fdbcell/gateway.go), with typed streams, transaction stamps and grouped commits | [Bounded models and native tests](../proofs/foundationdb/README.md) |
| [Fleet capacity ascent](../tools/fleet/CAPACITY_FLEET.md) | Two dense Gateways, layout 1 or 3, and a [k6 generator](../tests/load/capacity.js) | `mise run test:fleet` checks tooling offline. The [build](../tools/fleet/capacity-build.sh) still compiles [the dense trial](foundationdbcart/_dense) explicitly. |
| [Replicated pair](foundationdbcart/HYBRID_FLEET.md) | Two independent shops sharing a driver and SQL host, with a joined AddItem service, binary snapshots and speculative proposals | Replay the fixed-offer fixtures with `go test -count=1 -v ./tools/fleet -run '^TestHybridSummary$'`. The deployment patch requires revision `19afdb4`. |

The pair's **20,632.14 appends/s** combines both shops over one fixed-offer
run. The fixtures cover timing and counts only. A stepped load or different
cart distribution needs separate evidence. The public client does not
deploy the pair service, its load generator or its SQL copier. The
[proposal helper](../fdb_export_test.go) is test-only. Neither Fleet path
measures public client throughput.

## Design and evidence

- [Position allocation](fdbpositions/README.md), [ownership](fdbpositions/OWNED.md)
  and [delivery checks](fdbpositions/TRUST.md) inform the [storage design](../docs/FDB_DESIGN.md)
  and [delivery design](../docs/FDB_DELIVERY.md).
- [Original cart overlay](foundationdbcart/README.md), [local findings](foundationdbcart/LOCAL_FINDINGS.md)
  and [scaling controls](foundationdbcart/SCALING.md) describe earlier comparisons.
- [Dense counters](foundationdbcart/DENSE.md), [commit stamps](foundationdbcart/STAMPED.md),
  [joined calls](foundationdbcart/HYBRID_JOINED.md) and [packets](foundationdbcart/HYBRID_PACKET.md)
  explain the implementation choices behind the trials.

Keep trial code, overlays and patches together. Their relative paths,
build tags and underscore-prefixed packages isolate the native dependencies
from ordinary Go package discovery. Use the revision recorded for each
trial in a disposable checkout. Retired SkyPilot procedures are historical.

The reports describe historical revisions and machine configurations.
Paths under `raw/` identify files in the original measurement archive.
Only source inputs such as patches, queries, plans and human-written
notes are included here. Logs, host records, binaries and database files
stay with the operator. Analysis tests that open these records require
the corresponding archive at the named paths. A new run can produce
new observations but cannot reproduce those exact samples. Review each
run's prerequisites, including the shared host lock and resource costs,
before running an experiment. The local proof suite does not launch hosts.
