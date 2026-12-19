# PostgreSQL regression checks

| Regression | Before | After |
| --- | --- | --- |
| tests/upcast_test.go, TestCachedUpcast | Mutating a deposit by a factor of 100 produces 10000 on the first cached version and grows on reread. | Both snapshot settings give 100 at version 1 and 300 on both reads of version 2. |
| store/postgres/postgres_test.go, TestReadAfterDoesNotSkipWhenTimestampsReverseWithinShard | Two selections of shard zero return four records for two events. | Two records in sequence with cursor 2. |

The failing and passing runs used fresh PostgreSQL 19 containers.
The first test covers a loaded event and one returned by Append. In
stream.go, decode bypasses decoded objects for upcast streams to prevent
reuse of converted or mutated data. The extra protobuf decode on those
streams is intentional. In store/postgres/followers.go, ReadAfter tracks
selected shards while building its merge queues. Each selected shard
contributes once. The public API is unchanged.

[Results](../results.md) summarize 27 TLC configurations across commands,
handoff, subscriber, and FoundationDB models (including passing runs and
injected fault controls); `proofs/integration/cases` runs 34 configurations in
total including the 7 consistency/read runs documented in their subdirectories.
The [read checks](../consistency/read/README.md) cover 22,826 Go cases
and replay the former conversion failure separately. The [snapshot
exercise](../consistency/README.md) also passed with its control detected.

The common [Go tests](paths_test.go.txt) use an in-memory store for
service-level assertions. Run [the isolated checks](../README.md) first.
For the PostgreSQL tests, install the tools in mise.toml and start Docker.
These commands request fresh test containers.

    env -u URDR_TEST_POSTGRES_URL mise exec -- scripts/with-test-db postgres -- go test -count=1 -run 'TestCachedUpcast|TestReadAfterDoesNotSkipWhenTimestampsReverseWithinShard' ./tests ./store/postgres
    env -u URDR_TEST_POSTGRES_URL -u URDR_TEST_REDIS_URL mise run check

The original regression run passed the standard check with 80.7%
statement coverage.
