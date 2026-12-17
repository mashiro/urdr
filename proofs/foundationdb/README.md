# FoundationDB transaction stamps and replay

[Stamps](Stamps.tla) · [Results](../results.md) · [Run](../README.md)

The pinned experiment under experiments/foundationdbcart/_dense
dispatches from gateway.go:547 to queued or direct writes. In
stamped.go:139-204, commitStamped reads the head and checks the outcome
unless a missing head rules out a prior decision. stageStamped at 455
checks expected version and stages the outcome, records, counter and
head in the same transaction. Empty decisions consume no ordinal.
stamped_group.go:33-145 repeats conflict reads and computes ordinals
across the group on each transaction attempt. The committed ten-byte
stamp plus two-byte ordinal orders events. stampedPage at 206 resumes
after the complete key.

Stamps-single checks competing attempts on one stream. It also applies
to the earlier local experiment that inlined staging into commitStamped.
That variant removed hybrid fields and stageStamped. Its grouped path
was not verified as a build. The committed sources include stageStamped.
No uncommitted file is needed here.

Stamps-normal has two competing groups for streams {1,2} and {2,3} on one shard,
one command per stream, each producing zero to two events. Read captures
previously decided keys. A conflicting change forces a new read. Commit
skips replays, concatenates fresh events with transaction-wide ordinals
and makes the outcomes visible together. Stamp ranks stand for ordered
ten-byte values. Consume steps by one committed row. Resume compares
against the complete prefix. Native conflicts, tuple encoding, audits,
future errors, arbitrary cache races and independent group fallback are
outside the model. stamps.sh uses unchanged functions from batch.go, stamped.go and hybrid.go, plus head_cache.go and
decision_index.go, a two-field Versionstamp stand-in, and synthetic block bytes. It
loads no FDB library. The Go checks include two transaction orders at the
same database version and nonzero initial ordinals.

- blind omits the conflict retry and duplicates a stream's event. Atomic fails.
- reset restarts ordinals per stream. Ordered fails.
- stampOnly discards a sibling after the same transaction stamp. Resume fails.
