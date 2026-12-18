# Expected versions, retry identity and lost replies

[Decisions](Decisions.tla) · [Results](../results.md) · [Run](../README.md)

docs/CLUSTER_SERVER.md:19-36 and cluster/service.go:89-167 scope identity
to stream plus command ID. The service checks command and payload digest
on replay. store/postgres/events.go:318-359,395-410,503-522,565-676,696-748
implements conditional stream creation/update, key claim, events and
outcome in the keyed transaction. The unkeyed fast path is excluded.
Read may choose any committed prefix to cover the initial local proposal
in [the two-cell client](../foundationdb/README.md). Allowing stale reads
on retries overapproximates the client. Read and Commit are separate. Commit abstracts one successful database
transaction. Conflict leaves no durable changes. Resolve models returning
the saved version or rejecting a different payload. Lose discards the
response only. executeRemote in cluster_client.go looks up the same identity
and reconstructs a replay at the recorded version. command.go:184-192
distinguishes a recorded version zero from a request for latest.

Two clients, one stream, same or different IDs and payloads, one event
per new decision, at most one lost reply per client. The log cap is three,
above the two normal writes. A mismatched duplicate has reply zero.
The eventless branches are separate Go fixtures. No key expiration,
two-stream command, database error classification or retry exhaustion is
modeled. The test Store implements CAS and key uniqueness under a mutex.
TestProofRace verifies the real service mapping of those outcomes, not SQL
locking. TestProofLostReply uses the real remote command, lookup and fold.

- cas accepts two proposals based on version zero. Fresh fails.
- dedup accepts a second commit under one ID. Unique fails.
- latest lets recovery return version 2 for the saved version 1. Original fails.
