# Snapshot replay equivalence

This is a standalone specification exercise. No correspondence to Go code
has been established. It makes no claim about any urdr backend.

Start with zero. Write extends one ordered history and updates the full fold
from its beginning. Save atomically copies the state and the number of
events already applied. The initial snapshot represents the empty prefix.
Load freezes the history and initializes a second fold from the snapshot.
Step consumes the next event in sequence. At completion Equivalent requires
the second fold to equal the full fold.

The bound covers all 1,093 histories of length zero through six over add one,
double and reset to zero, with every snapshot cut including both endpoints.
The operations are deterministic and order sensitive. The snapshot must
accurately represent its prefix. The suffix is immutable during replay and
uses the same transition function. The check concerns final state only.
It does not establish exactly-once delivery, persistence, concurrent reads,
crash recovery, serialization correctness, liveness or unbounded equivalence.

## Reproduce

See the [runner](../README.md) and [Go read checks](read/README.md).

| SkipOne | Generated | Distinct | Queued at stop | Depth | Result |
| --- | ---: | ---: | ---: | ---: | --- |
| TRUE | 10 | 10 | 7 | 3 | Injected fault detected |
| FALSE | 46,203 | 34,172 | 0 | 14 | No violation found |

Snapshot-TRUE.log records the shortest control trace. Write adds one,
then Load skips that event from cut zero. Replay ends at zero while the full
fold is one. This is an intentional mutation only. Snapshot-FALSE.log
records the completed breadth-first search of the ordinary specification.
