# Ownership and history during bucket handoff

[Handoff](Handoff.tla) · [Results](../results.md) · [Run](../README.md)

This follows Cell.advance in store/postgres/cell_work.go:124-157.
The directory row serializes phase updates. enrollment.go:20-50 and
schema.go:56-60 take a shared active-owner lock for writes. In
buckets.go:52-91 export takes the conflicting lock, verifies the hop,
retires the source and reads the drained history. Fence is the source
commit. Export is the later directory commit making the transfer visible.
Stage is the destination transaction at buckets.go:96-128. Publish clears
the transfer and changes routing in the directory transaction. Activate
is the local update after pending routes drain (140-158). Finish is the
directory completion. Lost directory replies can leave a local commit
visible. Retry marks an interruption at each such boundary and assumes
the same guarded retry is idempotent, based on move.go:133-181 and
buckets.go:102-115,151-158. No distributed atomic commit is assumed.

Two cells, one bucket with one live stream, up to four append actions and
two moves including return. History entries retain the cell of origin.
Write is allowed only at an active cell, including between Activate and
Finish. move.go:188-286 checks count and imported version coverage and
scopes original command tokens. buckets.go:124-125 removes imports
already served by the local immutable log. TestProofMove checks the read
and replay side at cluster/service.go:53-86,116-145 and store/source.go:9-24.
Local versions and source identities are checked. The fixture uses a
single synthetic sequence counter, so it does not test per-cell allocation.
Deletion, multiple members, offline routing, stale generation delivery,
uncommitted locks and physical copy failures are not simulated. Progress
and route-drain conditions are assumed satisfied when phases advance.

- dual enables both owners at activation. Exclusive fails.
- truncate drops an imported event before publication. Complete fails.
