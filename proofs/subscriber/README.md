# Subscriptions, cursor order and acknowledgement

[Grants](Grants.tla) · [Cursor](Cursor.tla) · [Checkpoint](Checkpoint.tla) · [Results](../results.md) · [Run](../README.md)

subscriber/subscriber.go:41-44 appends options and events.go:293-305
validates each index. store/postgres/followers.go:76-160 now builds one
queue per selected shard. This protects direct Store callers too.
Cursor.tla varies one to three records with timestamp ranks 1..3.
The normal and repeated selections both produce one queue. Once checks
that every emitted prefix is exactly 1 through its length. Ordered checks
for regressions. Cursor-legacy disables deduplication and detects 1,2,1
with two equal timestamps. This control represents the old implementation.

cursor.sh extracts ReadAfter, its SQL and scan functions unchanged.
A fake pgx batch rejects a second queue and supplies two equal-time rows.
The real in-process subscriber saves 1 and resumes at 2 in one test and
receives 1,2 with overlapping options in another. The database regression
also tests reversed timestamps and a limit larger than the history.



Grants models cluster/delivery.go:75-143 and cluster_client.go:312-355.
Grant abstracts the successful conditional insert or replacement at the
observed Ack. Failed races have no effect. The subscriber, source and
shard are fixed. Up to three tickets cover contiguous ranges of up to
three events. Expire allows replacement. Old handlers can still finish
effects. Ack is a separate atomic update requiring the live ticket.
Covered checks the durable prefix against completed effects and highest
acknowledgement. Fenced checks ticket acceptance. TestProofDelivery invokes
Reactor.pull twice with the same records and a stub Ack. It checks client
ordering only. It does not execute lease SQL or validate clock behavior.

Checkpoint models subscriber/subscriber.go:53-110 with four positions,
all 16 visibility masks and up to two restarts. Successful handling
and Save are separate. Restart discards unsaved progress. Filtered runs
are compressed to checkpoint steps, independent of the actual 100-record
threshold in events.go:272-319. Stable filters and durable atomic Save
are assumed. No exactly-once external effect or cross-source order is
required. Cursor covers the merge separately as described above.

- Grants early allows Ack before completing the range. Covered fails.
- Grants late accepts an expired grant. Fenced fails.
- Checkpoint early saves an unprocessed visible event. Processed fails.
