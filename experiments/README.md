# FoundationDB experiments

The built-in store remains PostgreSQL. These trials use separate builds
and do not ship a production FoundationDB adapter.

- [Position allocation and delivery](fdbpositions/README.md)
- [Cart workload, build and local runs](foundationdbcart/README.md)
- [Scaling results](foundationdbcart/SCALING.md)
- [Two-cell Fleet trial and local rate replay](foundationdbcart/HYBRID_FLEET.md)
- [Fleet setup and audit](foundationdbcart/CAPACITY_FLEET.md)
- [Bounded transaction and cursor checks](../proofs/foundationdb/README.md)

The reports describe historical revisions and machine configurations.
Paths under `raw/` identify files in the original measurement archive.
Only source inputs such as patches, queries, plans and human-written
notes are included here. Logs, host records, binaries and database files
stay with the operator. Analysis tests that open these records require
the corresponding archive at the named paths. A new run can produce
new observations but cannot reproduce those exact samples. Review each
run's prerequisites, including the shared host lock and resource costs,
before running an experiment. The local proof suite does not launch hosts.
