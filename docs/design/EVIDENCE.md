# Design evidence and acceptance tests

[Third edition](README.md) · [Review record](REVIEW.md) ·
[Quint models](../../proofs/README.md)

The implementation baseline is
[`d29a237b`](https://github.com/mashiro/urdr/tree/d29a237befa330d84bd9f40eff7429c4afa46108).
References to existing behavior in the historical analysis refer to that
revision unless a different revision is named. Measurements describe the
particular builds and workloads tested. They do not predict performance
for the proposed design. The raw experiment files are outside this
repository. Sections 3–5 describe tests to run when implementing a change.

## 1. Implementation baseline

Section references such as §3 refer to the [design](README.md) unless
the text says otherwise.

### 1.1 Application contract

| What has been built | Treatment in the proposal and the reason |
| --- | --- |
| The [proto annotations](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/proto/urdr/v1/options.proto#L17-L68) from [#278](https://github.com/mashiro/urdr/commit/de6531d6) and [#280](https://github.com/mashiro/urdr/commit/6a484d2a), and the [cart registration](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/examples/cart/cart.go#L118-L148) | Generated code checks identifiers and event selection. Connections, subscription names and the choice of owners stay in Go. The generator does not guess an undeclared View name or a deployment target. |
| [The same ID on another cart](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tests/command_test.go#L225-L240), [transfers in opposite directions](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tests/command2_test.go#L67-L98) and [new IDs](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tests/newid_test.go) | The proposal withdraws the second edition's deduplication across targets. The first stream identifies a resend. The operation name and the second target are then checked against the record. Business constraints across targets are stated explicitly with [Unique](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tests/unique_test.go#L180-L228). |
| [Answering at the recorded version](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/command.go#L339-L347) and [replay from a remote client](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/cluster_client.go#L460-L492) | The same decision is used. Users are told that later code may build the output again and differently. If a document must stay exactly the same, store it as business data. |
| [StateQuery](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/query.go#L41-L75) and [ReactToWithState from #288](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/reactor.go#L321-L354) | Reading details alone does not wait for subscription progress. If a send needs the address at the time of the order, use the state at that version. If application to a list is a condition, declare the generation it depends on. If that generation must also be published, add a publication condition. |
| [#205](https://github.com/mashiro/urdr/commit/2e48d0b3) and [#206](https://github.com/mashiro/urdr/commit/a42831f1) moved read models to the application, and [#293](https://github.com/mashiro/urdr/commit/5e8a9ff6) added [ApplyOnce](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/apply_once.go#L10-L86) | A managed index does not return to the Cell. As in the [load test implementation](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tests/load/server.go#L64-L113) that combines additions, one external transaction claims the target events, updates the data and writes the receipts. |
| At the baseline, both [FoundationDB](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/store/foundationdb/atomic.go#L26-L38) and [PostgreSQL](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/store/postgres/cell_atomic.go#L75-L79) return the end of the written block. There is also an [example where conversion changes the type](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tests/given_test.go#L75-L94) | The new token holds a version range for each stream. It is resolved only when application is requested, and events are selected by the same converted type as in delivery. Ordinary queries do not bear the cost of proving application. |

### 1.2 What was withdrawn and what stays on FoundationDB

[The design of #252 at the time](https://github.com/mashiro/urdr/blob/e820e485/docs/FOUNDATIONDB.md#L38-L59) gave the
built-in `OpenStore` command IDs scoped to the whole store and a contiguous
sequence per shard. Even different streams contended for the same counter. [The
Fleet startup](https://github.com/mashiro/urdr/blob/e820e485/tools/fleet/fdbload/main.go#L40-L95) of that time uses `Open`
and `ConnectClient`. The code paths differ, so the saved measurements cannot be
used to evaluate the performance of that built-in version.

| History checked in Git | What it shows |
| --- | --- |
| [#254](https://github.com/mashiro/urdr/commit/92bd4dec) and [#251](https://github.com/mashiro/urdr/commit/d1778379) both have tree `539f8195` | The files returned to their layout before #252. This does not establish that performance was the reason for the withdrawal. |
| [#255](https://github.com/mashiro/urdr/commit/506334f8) and the measurement commit `308cf388` both have tree `18bf6e5d` | This layout is built around the [shared Cell contract](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/cell.go#L18-L64). The measurement ran with a replacement in the load generator, so the equal trees do not mean that the executables were identical. |
| [Layout 19](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/docs/FOUNDATIONDB.md#L207-L236) after [#263](https://github.com/mashiro/urdr/commit/8e47111c) and [#268](https://github.com/mashiro/urdr/commit/cd5be90b) | Adding a type needs no new registration of the domain. The source and the shard count are fixed. Registration of processing obligations in the proposal does not grow into registration of all stream types at once. |

**Optimizations to keep and the conditions they rest on**

- A [single commit](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/store/foundationdb/stamped.go#L119-L163) reads the
  initial head with conflict tracking. A decision without events also has a
  head. If there is no head, the stream has no earlier outcome either. The
  [local index](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/store/foundationdb/decision_index.go#L11-L37) can infer that
  an ID is unregistered only when it has observed every decision. IDs shared by
  all targets would break both inferences. The check for a repeated ID stays in
  the authoritative transaction.
- Commits are gathered up to a target of [8 decisions or 250
  µs](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/store/foundationdb/client.go#L63-L100) and checked for [duplicates, 1
  MiB and 256 events](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/store/foundationdb/batch.go#L33-L46). In the
  [baseline's check](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/store/foundationdb/batch.go#L82-L114), a set that does
  not fit together as a whole goes back to single transactions. For example, [A,
  B, A] is submitted at width 3 and becomes three transactions that each run at
  width 1. Users receive an individual success, conflict or unknown outcome. A
  decision may still commit after the caller waiting for the response cancels.
  The fact that several requests share a transaction must not be used as an
  atomic business commit.
- A [recent read version](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/store/foundationdb/read_hint.go#L8-L34) can be used
  only by the same running Gateway, less than 10 ms after it was observed, when
  the clock has not gone backward, and only on a first attempt that checks
  conflicts. [Retries](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/store/foundationdb/stamped_group.go#L46-L85) do not
  keep using the old value. New emission conditions are part of the same check.
  A snapshot read of the audit does not guarantee a conflict with a stop on
  emission.
- [Commands on two targets and Unique](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/docs/FOUNDATIONDB.md#L105-L150) stay
  out of the packet of independent requests. Releasing all claims at once
  advances the generation to invalidate them logically, and the reverse entries
  are cleaned up at most 64 at a time. An old cleanup must not delete a claim of
  the new owner. Measure the cleanup queue on shard 0 and the wake-up counter
  when bulk releases and deletions are concentrated.
- Keep the [test that checks the number of transactions per
  grant](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/store/foundationdb/grant_transactions_test.go#L36). With a fresh
  audit and cleanup excluded, the first nonempty grant takes one transaction in
  each of the healthy, failure and skip cases. No extra lookup is made unless
  the failure flag of the lane is set. The cost of conditional changes to
  processing rights is counted separately where they are needed.
- The [baseline's audit](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/docs/FOUNDATIONDB.md#L253-L273) attempts a
  background renewal at 45 seconds, and delivery pauses once the 90-second
  validity window has passed. Even with a [full
  audit](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/store/foundationdb/stamped.go#L501-L589), lanes that are already
  isolated and old watermarks need separate handling. The proposal connects the
  [recovery procedure](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/docs/OPERATIONS.md#L628-L680) to its epochs and to the
  recovery of external databases. These durations are the baseline's values and
  do not become new SLOs.

### 1.3 Workers and failure handling

| Implementation history | Properties to keep and changes |
| --- | --- |
| [#271](https://github.com/mashiro/urdr/commit/ed6a72e0), [#272](https://github.com/mashiro/urdr/commit/b4a7fc44), [#273](https://github.com/mashiro/urdr/commit/6627f120), [#276](https://github.com/mashiro/urdr/commit/f3acae7d) and the [start position tests](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tests/start_test.go#L20-L84) | Keep the position of the first start. A warning about a deployment difference alone cannot stop an old version from passing unknown events. A worker with a different contract receives no grant. Copying progress and transferring ownership become separate operations. |
| [#258](https://github.com/mashiro/urdr/commit/4f7e8752), [#259](https://github.com/mashiro/urdr/commit/06d26622), [#287](https://github.com/mashiro/urdr/commit/ece58ac5) and the [copy of parked streams](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/internal/cellstate/park.go#L114-L132) | Protect the unread events of another App and handle a partial acknowledgement after Pause. Revocation, parking and deletion run concurrently. [Deletion on FoundationDB](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/docs/FOUNDATIONDB.md#L183-L204) advances at most 32 rows at a time and leaves tombstones that can be told apart from missing data. |
| [#141](https://github.com/mashiro/urdr/commit/8c61fbf1), [#149](https://github.com/mashiro/urdr/commit/696bef2e) and the [remote send tests](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tests/remote_test.go#L285-L405) | In the example of that time, 6,198 of 12,477 Steps stored responses that were deleted right away. Keep Step writes at zero on the ordinary path that can be resent safely. This optimization does not apply to an API without proof of acceptance. |
| [Removal of Retry](https://github.com/mashiro/urdr/commit/09712257), [keeping the response when recording a skip fails](https://github.com/mashiro/urdr/commit/4449b52e) and [collecting marks after passage](https://github.com/mashiro/urdr/commit/d29a237b) | The operation history, the marks of work in progress and the application's protection against reinsertion have different retention periods. Normal delivery does not read the history of all skips. The history is paged, and the amount stored permanently is tracked separately. |
| [ApplyState at the baseline](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/proto/urdr/v1/cluster.proto#L445-L453) and [its handling](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/cell_reaction.go#L33-L87) | Checking only the generation cannot reject every old write after an ownership transfer. The original grant and owner become conditions. They also apply to timer changes on another shard. |
| [Ordering of changes](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/internal/cellstate/timer.go#L17-L90), [timer tests](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tests/timer_test.go#L123-L189) and [resuming after a stop](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tests/crash_test.go#L525) | Keep the information that rejects an old reservation even after the timer fires or is cancelled. To remove the dependence on comparing times, only one source stream can write to a given timer. |

## 2. How measurements shaped the design

The numbers in this section are past observations of the builds and
configurations stated with them. The raw records are not published. The numbers
do not describe the baseline or the proposal.

### 2.1 Handle isolated failures and total outages separately

The test ran on one M3 Mac with Docker at 6 CPUs and 6 GiB, FoundationDB 8.0.1
in double/ssd mode, 64 shards, one App process and 4 workers. Every handler
failed for 20 seconds from the start of 20,000 writes. The relevant code was
checked in both the older load generator and the one used for the comparison.

| Saved run | Failed calls in 20 seconds | Time from recovery until the success counter reached 20,000 |
| --- | ---: | ---: |
| `7de3dff2` | 44 | 2.74 seconds |
| `261b26da`, same tree as #287 | 8,062 | 15.31 seconds |

In the run where 64 streams kept failing, the counter for the healthy events
submitted afterward reached 60,000 in 3.95 seconds. These runs suggest both the
value of isolating a local failure and the need to limit attempts to a
destination separately during a total outage. Each run was made once, and the
runs took place at different times. The value `parked: -1` marks that this load
generator could not obtain the number of parked streams. The cause, the number
of parked streams, the work completed after deduplication, the final
acknowledgement and the difference on the baseline cannot be determined.

### 2.2 Decide on more shards from usable execution slots and the cost of empty polls

The runs used one Mac of the same size and `7de3dff2`, with a new database for
each run, in the order 64, 256, 256 and 64 shards. The table shows rounded
values from the two runs of each configuration.

| Observation | 64 shards | 256 shards |
| --- | ---: | ---: |
| 10 ms handler, 64 workers, completion counter per second | 5,358–5,477 | 5,431–5,438 |
| 10 ms handler, 256 workers, completion counter per second | 5,150–5,166 | 17,986–18,100 |
| No load, 4 subscriptions with 1 worker each, database reads per second | 14,398–14,488 | 41,877–42,811 |

The measurement starts at the **start** of the first handler and ends when the
completion counter reaches its target. With 64 workers, the difference between
the two was small. With 256 workers, it widened. Reads increase even without
load. This comparison does not support a uniform change to 256 shards or an
effect of parallelism within a grant.

### 2.3 Records from a single FoundationDB cluster

The measurement of the #255 tree used a Fleet of 15 machines, FoundationDB 8.0.1
in double/ssd mode, 64 shards and windows of 30 seconds. Each command was an
`AddItem` on a new cart. Configuration A had two App machines and two storage
machines. Configuration B had four of each. In B, against a schedule of 128,000
commands per second, the 30 seconds had 3,840,000 scheduled commands, 2,644,705
unsent, 1,195,295 sent, 1,191,199 that succeeded within the window, 4,096 that
succeeded late and 0 that failed after they were sent. The **39,706.6 commands
per second within the window** are an observation of this overloaded window. The
load generator had also reached its limit on commands in flight, so the number
cannot be judged a sustainable throughput.

- At the same schedule of 64,000 commands per second, throughput went from
  19,907.7 in A to 39,324.8 commands per second in B. App and storage grew at
  the same time from two machines each to four each. Future tests change them
  separately.
- In a comparison across days, the sample median of the first response wait in
  `LookupDecision` at low load on A went from 29.53 to 2.11 ms. It includes time
  inside the client and the wait for Go to resume. This interval is used to
  compare lookups. The additional reads of control records occur in
  `CommitDecision`. Starting from the [interval definitions at the
  baseline](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/store/foundationdb/timing.go#L31-L60), record separately for each
  attempt the issue of reads, the wait for them, the preparation of writes and
  the wait for the commit, and also retries, splits and the duration of the
  whole request. Do not simply add up the times of concurrent reads. The
  baseline's [timing](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/store/foundationdb/timing.go#L11-L22) loses the details
  of the previous attempt on a retry. Make it possible to identify the width of
  the submitted packet, the number actually combined in each attempt, whether
  the first attempt had a hint, and individual runs after a split.
- Over 9 windows, the median coefficient of variation between storage processes
  went from 0.200 to 0.135 for the number of writes and from 0.084 to 0.117 for
  bytes. The number of writes alone does not show that placement improved.
  Placement samples are kept as observations of one moment during data movement.

<a id="reviews"></a>

## 3. Acceptance tests from review findings

All of these are **future acceptance tests**. For each row, distinguish the
healthy case, a stop just before the commit, a lost response after the commit
and a repeat of the same operation. An error alone is not a pass. Check which
work could resume and which work must stay stopped.

### Follow-up review of the second edition

| Finding | Injected order | Condition the proposal must meet |
| --- | --- | --- |
| High 1. Late order registration | Stop the registration of A1. Try both winning orders of the skip and the update, and a lost response after the commit. Resume the old A1 after the cancellation in A2. | §4.3. One unique key has one terminal state. Before reconciliation, there are zero new deliveries and acknowledgements of A2. If the old transaction applied both at the same time, the records of both A1 and A2 remain. The order does not come back after A2. A prohibition is not evidence of application. |
| High 2. Deletion and work that wait for each other | Start deletion while the View has not fetched the event, while required processing is waiting, and right after a receipt commits. | §7.4. The path that creates evidence remains. Erasure does not begin with anything unresolved. If a new update is needed, the operation can be aborted before erasure. After erasure starts, it can be resumed. |
| High 3. Dependency that crosses a cutover | Race the old generation's limit of 100 against an old dependency at 101. Also try it before the Action has fetched the event. | §7.3. Either 101 becomes a new dependency, or the old version runs through 101 before the cutover. There is no permanent wait caused by stopping the old version. |
| Medium 4. Delayed release | After the response to A's release is lost, set B's limit. Then resend the old release, abort and resume of A. | §5.2. B's limit, rights and publication target do not change in the Cell or in the application database. The same holds after A's result has been collected. |
| Medium 5. Old reservation | From the same owner, send a cancellation and then an old registration, and a firing and then an old registration. Also try a change from another stream. | §6.3. The last change remains after firing and cancellation. No reservation comes back. Another source is rejected. The end of an old firing does not remove a new reservation. |
| Medium 6. Fire IDs after a restore | Name another Cell. Restore twice from the same backup and register a different reservation under the same name. | §6.3 and §8.1. A timer that fires directly into another Cell cannot be registered. Reconciling the outcome of the same reservation uses the original ID, and a different reservation uses a different ID. Unresolved reservations never fire again automatically. |
| Medium 7. Completion declared too early | Park A1, advance through B1 and delay only the recovery of A1. Separately, update the same cart repeatedly. | §4 and [section 4 of this document](#measurement). A matching sum of checkpoints does not end the run. Record completion after A1 is resolved. Versions 2 and later are also checked individually. |

### Conditions set by the review of the first edition

| Finding | Acceptance condition |
| --- | --- |
| High 1. Incompatible rollback | §5.3. Return to the old version while OrderPaid is not yet fetched, running or parked. Without an owner that can read the unprocessed events, they can be neither emitted nor passed. Check the boundary with slow writers included. |
| High 2. Old receipt | §3.2 and §4.2. After the list is applied and before the acknowledgement, add an aggregate. The change within the same generation is rejected, and there are zero successes without the new aggregate. The targets also match after type conversion from an old format. |
| High 3. Collection too early | §4.2–4.3. With zero parking slots, lose a partial acknowledgement after B1 is added and pass the query deadline. An expired token does not succeed, and the addition happens once even after redelivery. |
| High 4. Deletion and publication | §7.3–7.4. Race deletion after the verification, right after publication and before a rollback. An erased row does not come back from the published generation, a candidate or an old generation. Also check a participant that was registered during deletion. |
| High 5. Deduplication at the destination | §6.1–6.2. Lose the response right after acceptance. Try a Split to another principal, a replaced target and a delayed arrival after the deadline. If the contract differs, there are zero automatic resends. Even when a resend is possible, business acceptance happens once. |
| High 6. Rollback | §8.1. Restore to sequence number 10 twice and make 11 a different order each time. The old token is invalid. Also examine the acceptance of old events. Old aggregates and results are not used without matching history. |
| High 7. Shard order | §4.1. If A1 fails or has an unknown outcome, shard order sends B1 zero times. If stream order can isolate the failure, B1 advances. Record the receiver's observations separately. |
| Medium 1. One execution slot | §7.2. Even if the Action runs first, it returns the slot, the View completes and the Action resumes. A dependency that is not yet fetched cannot be discarded. |
| Medium 2. Passage and application | §3.2 and §4.3. For each combination of A1 included and A2 excluded, two targets, a lost acknowledgement and a skip, report application only when all evidence for the valid range exists. |
| Medium 3. Verification at the same position | §7.3. Start from 100 and 130 and compare at a common position that both can reach. On a verification mismatch, resume the old version. If the publication committed and its response was lost, resume the new version. If neither is safe, stay closed. |
| Medium 4. Scope of IDs | §3.1. **The pass condition of the second edition is changed.** The same ID on different first targets commits both. On the same first target, a different operation or a different second target is rejected, and matching content returns only the first decision. A business number in use competes separately through Unique. |
| Measurement. Starting points and ID sequence | [Section 2](#2-how-measurements-shaped-the-design) and [section 4](#measurement) of this document. Record separate times for the schedule, the send, the start and completion of the handler, unique application and confirmation of the last acknowledgement. |

### More cases to test in combination

#### Moving work and dependencies

- **Successful ownership transfer.** Stop between pages of a Split while the
  destination rights stay the same. Unconsumed skip marks and parked streams are
  not lost, and a dependency wait remains only on the side that needs it. An
  acknowledgement under an old grant fails, and so does a rewrite of a
  reservation on another shard, a Step or an effect. After the resume, there is
  always exactly one owner. Stop after a Step that cannot be reproduced has
  committed. Even if the old Group passes first, the new owner can obtain the
  same value without recomputing it. The value is not collected before the new
  owner passes, and a type mismatch stops the work.
- **Copying progress and parked streams.** Park A1, advance through B1 and then
  copy with `FromReactor`. A1 changes from not passed to passed, and B1 stays
  out of range throughout. The result is the same after a restart, and a whole
  token that includes both is out of range.
- **Mixed optional and required handlers.** For one event, only the first
  handler, which is optional, fails, and a required handler comes later. No
  operator skip, automatic give-up or Split bypasses the required handler. If
  only the optional handler returns `urdr.Skip`, the later handlers are called.
- **Dependencies added later.** A dependency cannot be set on a range that is
  already `Omitted`. After a dependency is reserved, its target cannot be
  skipped even if the optional Action has not fetched it. Insert a stop after
  the publication of v1 is confirmed, and a lost acknowledgement. Publication of
  v2 waits for as long as redelivery needs v1.
- **Stronger dependencies just before a send.** An owner without a dependency
  stops just before it sends and loses its rights. Adding a publication
  condition to the old processing retroactively is rejected. Confirm that the
  condition can apply only to newly emitted events and to targets confirmed as
  never delivered under the old rights.
- **Start position of a dependency.** Ask a View with Tail=100 for application
  of position 99. Also add a publication dependency after the old generation has
  retired. Both are rejected before a wait is created.
- **Effect reservation and skip.** After the event is fetched again, insert an
  operator skip before the reservation of the first send. If the skip is first,
  the reservation, Step and timer changes under the old grant fail. If the
  reservation is first, a skip while it is unresolved fails.
- **Another order caught in a deletion.** If the erasure of A would make the
  publication condition of B impossible to satisfy, either complete the part of
  B that is not yet fetched, or abort before the decision to erase. Only A
  disappears, also from an old generation that only holds evidence, and the
  evidence of B remains.
- **Queries before the base position.** Build from an aggregate as of 100 and
  query a token at 90 with no Action dependency. If the evidence for the range
  was verified, answer as usual. If it is outside the range, return out of range
  without waiting.

#### Sends, reservations and business decisions

- **A destination that reports only duplicates.** Lose the first response so
  that only a duplicate error arrives. `Unknown` remains, and there are zero
  compensations, business rejections and confirmed successes.
- **Send and rejection.** Delay an old send and let only a later attempt be
  rejected first. Until acceptance of the original send can be ruled out, there
  are zero confirmed rejections and compensations. For a tracked send, lose the
  response to the first reservation. On the ordinary path, race a stop after the
  response against a skip, and confirm that the work cannot complete until the
  original decision is reconciled.
- **Branching on a response.** Revise only `Respond` at the destination, and
  redeliver the original event after effect Y was accepted. Even if the same
  decision is presented differently, the mutually exclusive effect Z is not sent
  in addition.
- **Different outcomes with the same code.** Return [a recorded rejection and an
  unrecorded error](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/docs/OPERATIONS.md#L106-L123) with the same
  `AlreadyExists`. If the check goes back to [the code
  alone](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/remote.go#L116-L126), the test must detect the counterexample in
  which a slow first send succeeds later. There are zero compensations and timer
  completions while the record is unconfirmed.
- **Delayed first send.** Stop just before the send and lose the rights. Request
  a skip, a change of owner and a deletion, and then let the first send arrive.
  The work is not treated as complete while it is unresolved, and the new owner
  or an operation used only for reconciliation can record the acceptance.
  Overwriting the result with the old rights is rejected.
- **Direct reservations.** Replace [cancellation by name
  alone](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/command.go#L609-L645). Try a cancellation before the registration, a
  lost response to a cancellation followed by a new reservation with the same
  name and then the old cancellation, an old registration after firing, and a
  mismatch of the free name's generation. An old reservation never fires again
  and a new one is never lost.
- **Erasure at the destination.** In a remote send on two targets, lose the
  response right after acceptance, and erase the second target at the
  destination. The original request can neither run nor replay its response, and
  only reconciliation succeeds. In a scheme that keeps no proof, erasure stops
  until the sender confirms the resolution.
- **Skip after a reservation.** Another handler fails after the registration
  commits. The existing reservation remains even after an operator skip. Its
  reservation ID and state can be checked, and the order of a separate
  cancellation and the commit of the firing decides the outcome.

#### Conversion, commits and audits

- **Conversion and deployment.** Use the [example where the stored type and the
  handled type differ](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tests/reactor_looks_test.go#L115-L135) to race an old
  writer against making a handler required, a change of destination, the closing
  of dependencies and an operator skip. The event case before conversion cannot
  be used to bypass the closing.
- **Conversion applied more than once.** Use an [Upcast that modifies its
  input](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tests/given_test.go#L96-L124) with a [state
  update](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/command.go#L282-L290) and several [Unique](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/unique.go#L76-L93)
  rules. In an example that multiplies the stored value 5 by 100, the state, all
  claims, subscriptions and replay give 500 and never 50,000. Also check this
  with a snapshot that does not match the conversion version.
- **Audits and old reads.** Give a [packet that uses a
  hint](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/store/foundationdb/stamped_group.go#L46-L69) the version just before
  a [stop for corruption](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/store/foundationdb/stamped.go#L623-L630). After the
  stop commits, reject new commits from the packet and from single decisions
  after a split, and also reject fetching a grant, effect reservations,
  acknowledgements and timer changes. An ordinary renewal of the audit deadline
  does not stop writes. External requests that arrive late under rights from
  before the stop are reconciled separately.
- **Packets made only of replays.** Use the version just before a deletion as
  the hint, and after the deletion build a packet that only replays past
  business rejections. Even without a write, it does not return a deleted
  decision. Also try a mixed packet in which only one request is new, and the
  deletion of the second of two targets.
- **Deployments that change how the target is chosen.** Commit on A, lose the
  response, and then change the rule so that the same input goes to B. A resend
  either reconciles the original decision or returns a compatibility error.
  There are zero new commits on B. Also try automatic numbering.

#### Restore and erasure

- **Restore to the past in the middle of a deletion.** Return to an old backup
  at each boundary among the preparation in the external ledger, the decision in
  the Cell and the external commit. Even after the decision in the Cell, isolate
  the target if the external ledger is still in preparation and there is no
  other proof. If the erasure is committed externally, erase again before
  publishing again.
- **Restore and administrative state.** Explicitly reserve again only an old
  reservation that meets three conditions. It is proved not to have fired, or
  not to have been accepted after the right to fire was obtained. New acceptance
  of its old attempts can be rejected. Its obligation remains with cancellations
  and replacements taken into account. Inject an excessive audit position or
  deadline and an already isolated lane at the restored location, and do not
  resume on the return value of a full audit alone. Delayed resends from the old
  epoch make zero new commits.
- **Loss of the old published View.** Restore from a point where a publication
  dependency has not been fetched. Even without the database of the old View, if
  it can be rebuilt alone from the same contract, history and reconciliation
  material, one owner resumes after it is newly published. Do not publish it
  unreconciled, and do not wait forever for the old generation.
- **Lost branches and reservations.** After Y is accepted, roll back to before
  the branch or reservation commits. Recover the branch and the result of Y
  under the same key from external evidence. After the resume, there are zero
  duplicate acceptances of Y and zero issues of the mutually exclusive Z. If the
  branch is unknown or cannot be reconciled, isolate the work. Do not use an
  incomplete set even if the import of evidence stops partway.
- **Restore both databases at the same time.** After the backup, set the
  unprocessed A1 to `Omitted` and pass it in the Cell too, and then roll back
  both databases. Keep normal delivery closed until the prohibition and the
  necessary marks are rebuilt. Fetching A1 again applies it zero times in the
  same generation. If the proof is lost while the ledger is still in
  preparation, do not resume the old generation. If the update won, do not
  create a record of application from the ledger alone either.
- **Lost cancellations and give-ups.** After the backup, cancel or replace
  reservation A, and apply an operator skip or an automatic give-up to an
  optional Action. After the restore, neither the old reservation nor the
  prohibited first send comes back. Isolate them if the records are
  insufficient.

<a id="measurement"></a>

## 4. How to judge load tests

### 4.1 Fix the load generator first

The [submission and catch-up check](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tools/fleet/fdbload/drive.go#L77-L170)
uses `once` on new carts, and the [placement
check](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tools/fleet/fdbload/drive.go#L391) uses the same key. Under the
proposal's scope of IDs, this scenario for first commands is valid. However, the
[subscriber](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tools/fleet/fdbload/main.go#L127-L154) assumes version 1 and one
event per cart. The [sender](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tools/fleet/fdbload/drive.go#L226-L252) also
cannot track several decisions on the same cart independently. Until this
changes, the load generator cannot be used to test concentrated updates.

1. For each trial, confirm a new source and the initial epoch, and give both
   sides of the comparison the same logical input sequence. When a single cart
   is hot, use a separate ID for each operation, and use the original ID and
   target epoch only for retries. Pass the [placement
   check](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/store/foundationdb/inspect.go#L203-L214) the command ID that was
   actually stored and the individual `Delivery.Position` resolved from the
   committed range. Pair each target with its event position, and use the same
   eventID for the [comparison with external
   receipts](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tools/fleet/fdbload/drive.go#L239-L249). Include a test in which
   the token itself and the position differ even for a single event. Keep a
   ledger of operations that separates the response of each attempt from the
   decision of each operation. Distinguish requests that were unsent,
   unanswered, failed without a record through a conflict, overload or another
   cause, or accepted or rejected with a record. If the next attempt with the
   same ID succeeds after a `Unique` collision, count two attempts and one
   committed operation.
2. The subscriber drops `UNIQUE(cart)` and the fixed version 1. It commits a
   unique receipt per event ID together with the business update. Compare the
   number of orders, the total of the line items, the version and duplicate
   acceptance for each business key with the expected values. Record the number
   of calls caused by redelivery separately.
3. Close the submission window and reconcile the requests that were sent and
   have an unknown outcome. Confirm that no request that could commit late
   remains, and fix the end of the range H in one snapshot. Count a request that
   ended without a record separately as having no decision only when it is
   confirmed that no attempt remains and that no later commit can occur. Do not
   exclude ambiguous requests to shrink the denominator. Record those that
   cannot be resolved as unconfirmed.
4. In addition to the totals from [Progress at the
   baseline](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/store/foundationdb/inspect.go#L124-L152), examine all target
   lanes in a consistent read. Record the time at which it is first confirmed
   that **on every shard, the acknowledged position is ≥ H and no unresolved
   parked stream, dependency wait or uncommitted work exists at or below H**.
   With polling, also show the interval since the last observation that was
   incomplete and the polling interval. Do not estimate a past acknowledgement
   time again from a later reconciliation.
5. Compare the set of target events, derived independently from the log and the
   decision outcomes, with the set of external receipts. Matching counts are no
   substitute. A single skip that was not allowed, a missing event, an extra
   update or a duplicate acceptance fails the test. If the target is not
   reached, report the number remaining and the oldest position at the timeout.

### 4.2 What to change one at a time

Ordinary measurements call `AddItem` from the generated Connect client. Values
from a path that calls the Cell directly are kept apart, for studying the
breakdown. Small local tests and measurements on a distributed Fleet are not
mixed.

| Question | Held fixed | Varied |
| --- | --- | --- |
| Actual cost of the control records | The same placement, load, shards, workers and serial delivery | Take the difference between the baseline and the proposal, and then separate the effects of the additional conflict reads and of contract changes within the proposal. A comparison build with the checks disabled is not a candidate for adoption. |
| Parallelism within one grant | The proposal's commands, placement, audits, input and handlers | Serial and parallel handling of different streams. Include 64/256 shards × 64/256 workers, 0/10 ms and no load. |
| Points of contention | Number of machines, total input and event size | Even load, many carts concentrated on the same shard, and all load on one cart. In a separate test, concentrate load on the aggregate row of a popular SKU. |
| Contention on Unique | A dedicated generated Connect path, the claim rules, the number of requests and different owning streams | Only the claimed value, either spread out or concentrated on one. |
| Recovery | The same stop duration and submission sequence | No failure, one failure, counts just below and above the parking limit, and a stop of the whole destination. Enable and disable the attempt limit, and measure renewed concentration right after recovery. |
| Added capacity | FoundationDB version, redundancy, log configuration, load generator and destinations | Increase and decrease only App, then only storage. Keep the two axes separate also when studying their interaction, and record both stable placement and data movement. |

The [existing registration](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/tools/fleet/fdbload/main.go#L92-L94) and
[Add](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/internal/testutil/loadcart/cart.go#L42-L45) alone do not use Unique.
Register `ClaimUnique` for a dedicated configuration. Check individually the
timing of `CommitAtomic`, that each value has at most one winner, and the
numbers of conflicting, unresolved and committed requests. If there is spare
capacity and every request attempted a decision normally, require one winner for
each value. Contention changes the number of emitted events, so keep this
separate from ordinary comparisons of delivery volume.

For each configuration, keep the input and the order of comparison, and repeat
with the order swapped. Judge low load and overload separately. Record p50 and
p99 from the schedule, p99 after sending, unsent requests, rejections, late
successes, unknown outcomes, duplicate calls, the number of unique committed
operations and the time from recovery to confirmation of the last
acknowledgement. Also keep the limit of the load generator, App CPU, client
congestion, database reads, writes, conflicts and waits, packet width, retries
of old hints, audits, placement skew and waits on external databases. Save the
original `otelop.duckdb` and the information that identifies the configuration
and the executables, and aggregate in read-only mode.

**Adoption.** Parallelism becomes an option only if it satisfies business
correctness on the same input, repeatedly improves committed work or recovery,
and keeps latency and load in the healthy case within what the target
application allows. If the allowed range is undecided, or load generation or
reconciliation is insufficient, defer the choice. This does not justify making
parallelism the default.

## 5. Order of verification during implementation

1. **Put the counterexamples in place first.** At the baseline, the [table that
   maps models to code](https://github.com/mashiro/urdr/blob/d29a237befa330d84bd9f40eff7429c4afa46108/proofs/README.md) covers TLA+ models. Quint is now
   the only model source, and the [current table](../../proofs/README.md) maps
   the Quint models to the code. Following this mapping, add the scope of IDs,
   epochs and emission conditions to Decisions, Domain and Stamps, and add
   ownership transfer, parking and partial acknowledgement to Grants and
   Parking. Keep the boundary between external writes and acknowledgement in
   Checkpoint and Cells. Model cutover, skip and deletion across several
   databases as separate committed transitions.
2. **Remove the checks one at a time.** Read the control record in a snapshot,
   remove the write check for an old grant, put progress and parking in separate
   transactions, release later events before the prohibition record is
   confirmed, omit the check of limit D or of the operation number, or change
   the namespace of the destination. If the corresponding counterexample does
   not make the model fail, the checks are insufficient. A small finite model is
   not treated as proof of performance, progress or the actual isolation of the
   database.
3. **Connect them to the implementation.** Pure decisions go to `Decide`.
   History, authorization and expected versions go to `Given` and the real
   service. The shared Cell contract goes to `celltest`, and failures across the
   application go to `tests/`. Reproduce the same order on memory, PostgreSQL,
   FoundationDB and the HTTP boundary. The View uses a separate connection with
   no access to the Cell's transactions, and the destination counts attempts
   separately from business acceptances. A rebuild does not start external
   sends. Avoid synchronizing with fixed sleeps.
4. **Conditions for a finished implementation.** Update the contract, the
   generator, cart, the starter, the operating procedures and the models at the
   same time. Connect the checks to `mise run check`, `mise run test:cells`,
   `mise run test:fleet` and `scripts/check-database-deps`. Keep the CLI
   buildable without choosing a driver, and keep PostgreSQL and HTTP builds free
   of the native FoundationDB client.

## 6. Design choices and research

Four choices shape how the proposal handles retries and projections.

- Hold later events of a failed stream and retain its first unprocessed
  position. Reread the rest from the stream index.
- Define order across redelivery and overtaking. Assignment to a worker
  alone cannot establish that order. A strict relay stops at the first
  unresolved event.
- Build a replacement View generation alongside the current one. Check
  its evidence in the application database and account for Actions that
  might still retry against the old generation.
- Reuse recorded step results. If a crash occurs before the result is
  recorded, reconcile acceptance with the destination independently.

The following papers informed the boundaries of the proposal.

| Paper | Decision for urdr |
| --- | --- |
| [Distributed Speculative Execution for Resilient Cloud Applications](https://www.usenix.org/conference/osdi26/presentation/li-tianyu) (OSDI 2026) | Work can run ahead of persistence only where dependencies can be tracked. Limit speculation to decisions that can be retried. Exclude arbitrary Go I/O. |
| [Consistency and Correctness in Data-Oriented Workflow Systems](https://www.vldb.org/cidrdb/papers/2026/p9-stonebraker.pdf) (CIDR 2026) | Define separate transitions for reservation, acceptance, cancellation and compensation. A successful transaction establishes only part of the business outcome. |
| [Transactional stateful functions on streaming dataflows](https://research.tudelft.nl/en/publications/styx-transactional-stateful-functions-on-streaming-dataflows/) (SIGMOD 2025) | The application owns its external database. Only combine operations that a single Cell can verify and commit. |
