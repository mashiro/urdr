// One subscriber on one shard with four events of two streams in turn. A
// failed event parks its stream. The mark names its first unread event. The
// shard goes on without the stream, and retries catch up with the checkpoint.
module Parking {
  pure val fault = "normal"

  type Shard = { on: bool, done: int, end: int, marks: int -> int }
  type Retry = { on: bool, stream: int, next: int, end: int }

  pure val events = 1.to(4)
  pure val streams = 0.to(1)
  pure def streamOf(e: int): int = e % 2
  pure val unparked: int -> int = streams.mapBy(s => 0)
  pure val noShard: Shard = { on: false, done: 0, end: 0, marks: unparked }
  pure val noRetry: Retry = { on: false, stream: 0, next: 0, end: 0 }

  var ack: int
  var parked: int -> int
  var shard: Shard
  var retry: Retry
  var handled: Set[int]
  // History for the invariant. No step reads it to decide anything.
  var inOrder: bool

  action init = all {
    ack' = 0,
    parked' = unparked,
    shard' = noShard,
    retry' = noRetry,
    handled' = Set(),
    inOrder' = true,
  }

  // The lane has one grant at a time.
  val free = not(shard.on) and not(retry.on)

  action handle(e: int): bool = all {
    handled' = handled.union(Set(e)),
    inOrder' = (inOrder and
      1.to(e - 1).forall(d => streamOf(d) == streamOf(e) implies handled.contains(d))),
  }

  action grantShard = all {
    free or (fault == "overlap" and not(shard.on)),
    { nondet end = (ack + 1).to(4).oneOf()
      shard' = { on: true, done: ack, end: end, marks: unparked } },
    ack' = ack,
    parked' = parked,
    retry' = retry,
    handled' = handled,
    inOrder' = inOrder,
  }

  // The grant leaves parked streams out, and the worker the rest of a stream
  // that failed in it.
  action handleShard = {
    val e = shard.done + 1
    val s = streamOf(e)
    val skipped = (parked.get(s) != 0 and fault != "held") or shard.marks.get(s) != 0
    all {
      shard.on,
      shard.done < shard.end,
      any {
        all {
          skipped,
          shard' = { ...shard, done: e },
          handled' = handled,
          inOrder' = inOrder,
        },
        all {
          not(skipped),
          shard' = { ...shard, done: e },
          handle(e),
        },
        all {
          not(skipped),
          shard' = { ...shard, done: e, marks: shard.marks.set(s, e) },
          handled' = handled,
          inOrder' = inOrder,
        },
      },
      ack' = ack,
      parked' = parked,
      retry' = retry,
    }
  }

  // One transaction moves the checkpoint and writes the marks. A worker that
  // may not park acknowledges only the events before the failed one.
  action ackShard = all {
    shard.on,
    shard.done > ack,
    ack' = shard.done,
    parked' = streams.mapBy(s =>
      if (shard.marks.get(s) != 0 and fault != "mark") shard.marks.get(s) else parked.get(s)),
    shard' = noShard,
    retry' = retry,
    handled' = handled,
    inOrder' = inOrder,
  }

  action grantRetry(s: int): bool = all {
    free,
    parked.get(s) != 0,
    retry' = { on: true, stream: s, next: parked.get(s), end: ack },
    ack' = ack,
    parked' = parked,
    shard' = shard,
    handled' = handled,
    inOrder' = inOrder,
  }

  action handleRetry = all {
    retry.on,
    retry.next <= retry.end,
    handle(retry.next),
    // The next event of the same stream.
    retry' = { ...retry, next: retry.next + 2 },
    ack' = ack,
    parked' = parked,
    shard' = shard,
  }

  // The rest stays parked after a failure or a partial retry.
  action ackRetry = all {
    retry.on,
    parked' = parked.set(retry.stream, if (retry.next <= retry.end) retry.next else 0),
    retry' = noRetry,
    ack' = ack,
    shard' = shard,
    handled' = handled,
    inOrder' = inOrder,
  }

  // A worker that lost its lease may have handled events. Its answer is refused.
  action expire = all {
    not(free),
    shard' = noShard,
    retry' = noRetry,
    ack' = ack,
    parked' = parked,
    handled' = handled,
    inOrder' = inOrder,
  }

  action step = any {
    grantShard,
    handleShard,
    ackShard,
    handleRetry,
    ackRetry,
    expire,
    { nondet s = streams.oneOf() grantRetry(s) },
    all {
      ack' = ack, parked' = parked, shard' = shard, retry' = retry,
      handled' = handled, inOrder' = inOrder,
    },
  }

  def passed(e: int): bool =
    e <= ack and
      (fault == "wait" or parked.get(streamOf(e)) == 0 or e < parked.get(streamOf(e)))

  // A wait ends only once the event is handled.
  val covered = events.forall(e => passed(e) implies handled.contains(e))
  // No event is handled before an earlier one of its stream.
  val ordered = inOrder
  val safety = covered and ordered
}
