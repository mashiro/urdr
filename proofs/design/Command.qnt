// One Cell, source, epoch and type, one retained
// explicit ID ("once"), two possible first streams and three streams total.
// The first stream alone therefore indexes results. All calls are authorized.
// One delayed decision races any number of fresh attempts, including a retry
// of itself. Loss of a response leaves only the durable decision. Retry limits,
// target derivation, byte encoding, auth, TTL, physical log/index storage and
// liveness are outside this model. Gate and Unique cover separate conflicts.
module Command {
  type Request = { first: str, second: str, operation: str, amount: int, expected: int }
  type Decision = { request: Request, outcome: str, left: int, right: int }
  type Read = { request: Request, left: int, right: int }

  // A transfer writes both streams. A check writes the first only and
  // reads the second. Amount zero yields a recorded business rejection.
  // Expected -1 leaves the first version to optimistic concurrency control.
  pure val ab = { first: "A", second: "B", operation: "pay", amount: 1, expected: -1 }
  pure val ba = ab.with("first", "B").with("second", "A")
  pure val requests = Set(ab, ba, ab.with("second", "C"),
    ab.with("operation", "check"), ab.with("amount", 0),
    ab.with("expected", 0), ba.with("second", "C"))
  pure val firstStreams = Set("A", "B")
  pure val streams = Set("A", "B", "C")
  pure val absent = { request: ab, outcome: "none", left: 0, right: 0 }
  pure val idle = { request: ab, left: -1, right: -1 }

  var fault: str
  var pending: Read
  var heads: str -> int
  var saved: str -> Decision
  // Specification observations only. Count commits even when no events
  // were written. Check a reply against its invocation before discarding it.
  var commits: int
  var validRead: bool
  var validReply: bool
  var replayedOld: bool

  action start(f) = all {
    fault' = f, pending' = idle, heads' = streams.mapBy(_ => 0),
    saved' = firstStreams.mapBy(_ => absent), commits' = 0,
    validRead' = true, validReply' = true, replayedOld' = false
  }
  action init = start("none")
  // Drop the result recheck on a delayed write after an initial miss.
  action initFaultDuplicate = start("duplicate")
  // Match a retained result without comparing the second target.
  action initFaultIdentity = start("identity")
  // Use today's heads to reconstruct a response to a past decision.
  action initFaultReplay = start("replay")
  // Skip the second version only on a rejection that writes no events.
  action initFaultRejectedRead = start("rejectedRead")
  // Advance just the first head of an accepted two-stream transfer.
  action initFaultPartial = start("partial")

  def readNow(q) = { request: q, left: heads.get(q.first), right: heads.get(q.second) }

  action unchangedCell = all {
    heads' = heads, saved' = saved, commits' = commits, validRead' = validRead
  }
  action unchangedReply = all {
    validReply' = validReply, replayedOld' = replayedOld
  }

  action speculate(q) = all {
    pending == idle, saved.get(q.first) == absent,
    pending' = readNow(q), fault' = fault, unchangedCell, unchangedReply
  }

  action reply(q, d) = {
    val matches = if (fault == "identity")
      q.with("second", d.request.second) == d.request else q == d.request
    val result = if (fault == "replay")
      d.with("left", heads.get(q.first)).with("right", heads.get(q.second)) else d
    all {
      unchangedCell,
      // A mismatch is InvalidArgument, represented by no decision returned.
      validReply' = if (matches) q == d.request and result == d else q != d.request,
      replayedOld' = (matches and q == ab and result.left < heads.get("A"))
    }
  }

  action decide(r) = {
    val q = r.request
    val accept = q.amount > 0
    val first = heads.get(q.first)
    val second = heads.get(q.second)
    val left = first + (if (accept) 1 else 0)
    val right = second + (if (accept and q.operation == "pay") 1 else 0)
    val d = { request: q, outcome: if (accept) "accepted" else "rejected",
              left: left, right: right }
    val permitted = and {
      q.expected == -1 or q.expected == r.left,
      first == r.left, second == r.right or (fault == "rejectedRead" and not(accept))
    }
    if (permitted) all {
      heads' = heads.set(q.first, left).set(q.second, if (fault == "partial") second else right),
      saved' = saved.set(q.first, d), commits' = commits + 1,
      validRead' = (r == readNow(q) and (q.expected == -1 or q.expected == first))
    } else unchangedCell
  }

  // A conflict consumes the attempt. A fresh attempt may re-read heads
  // but cannot substitute a different explicit expected version on replay.
  action finish(r, delayed) = {
    val q = r.request
    val d = saved.get(q.first)
    all {
      fault' = fault, pending' = if (delayed) idle else pending,
      if (d != absent and not(fault == "duplicate" and delayed)) reply(q, d)
      else all { decide(r), unchangedReply }
    }
  }

  action step = any {
    { nondet q = requests.oneOf()
      speculate(q) },
    { nondet q = requests.oneOf()
      finish(readNow(q), false) },
    all { pending != idle, finish(pending, true) },
    all { fault' = fault, pending' = pending, unchangedCell, unchangedReply }
  }

  val recorded = firstStreams.filter(k => saved.get(k) != absent)
  // Each accepted decision contributes exactly one event to each written
  // stream. A read-only second stream and a rejection contribute none.
  def eventsAt(s) = recorded.filter(k => {
    val d = saved.get(k)
    d.outcome == "accepted" and
      (s == k or (d.request.operation == "pay" and d.request.second == s))
  }).size()
  val onePerKey = commits == recorded.size() and
    recorded.forall(k => saved.get(k).request.first == k)
  val atomic = streams.forall(s => heads.get(s) == eventsAt(s))
  val safety = onePerKey and atomic and validRead and validReply

  // Both directions used "once". Replaying A after B returns the earlier
  // version of A, even though the reverse transfer has advanced it.
  val noWitness = not(replayedOld and saved.get("B").request == ba)
}
