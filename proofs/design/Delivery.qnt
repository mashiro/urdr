// One lane, three immutable log entries A1, B1, A2.
// Numbers denote ranks in this log, never arithmetic on opaque positions.
// A single outstanding delivery models the serial path with prefix Ack.
// Failure to Ack can cause a second call even after external acceptance.
// A parked stream uses one slot, regardless of its backlog. Capacity zero
// and one expose the full-lane case. No claim about fairness or batch cost.
module Delivery {
  pure val events = Set(1, 2, 3)
  pure def sameStream(a: int, b: int): bool = (a == 2) == (b == 2)
  pure def covers(first: int, e: int): bool =
    first > 0 and first <= e and sameStream(first, e)

  type Lane = {
    fault: str, shardOrder: bool, capacity: int,
    through: int, parked: int, active: int, ready: bool,
    copied: bool, startThrough: int, startParked: int,
    // History variables are independent of the cursor and the parked head.
    excluded: Set[int], sent: Set[int], accepted: Set[int], acked: Set[int]
  }
  var s: Lane

  action initial(f: str, mode: str): bool = {
    s' = {
      fault: f, shardOrder: mode == "shard", capacity: if (mode == "stream") 1 else 0,
      through: 0, parked: 0, active: 0, ready: false,
      copied: false, startThrough: 0, startParked: 0,
      excluded: Set(), sent: Set(), accepted: Set(), acked: Set()
    }
  }

  action start(f: str): bool = {
    nondet mode = Set("shard", "stream", "full").oneOf()
    initial(f, mode)
  }
  action init = start("none")
  // Expose the cursor before the parked head is durable.
  action initFaultTornPark = start("torn")
  // Ignore a full park table and advance past a failed event.
  action initFaultCapacity = start("capacity")
  // Let a shard-ordered lane park and continue with the next stream.
  action initFaultShardOrder = start("overtake")
  // Consult only the cursor in Passed.
  action initFaultPassed = start("cursor")
  // Forget the pre-cursor exception in the new Group's permanent range.
  action initFaultCopy = start("range")

  val nextRank = s.through + 1
  action send(e: int): bool = all {
    s.active == 0,
    e == s.parked or (e == nextRank and not(covers(s.parked, e))),
    s' = { ...s, active: e, sent: s.sent.union(Set(e)) }
  }
  action accept = all {
    s.active > 0, not(s.ready),
    s' = { ...s, ready: true, accepted: s.accepted.union(Set(s.active)) }
  }
  action loseGrant = all {
    s.active > 0,
    s' = { ...s, active: 0, ready: false }
  }
  action acknowledge = all {
    s.ready,
    s' = { ...s, active: 0, ready: false,
      acked: s.acked.union(Set(s.active)),
      through: if (s.active == s.parked) s.through else s.active,
      // A1 caught up to a cursor past A2 leaves A2 as the new head.
      parked: if (s.active != s.parked) s.parked
              else if (s.active == 1 and s.through == 3) 3 else 0 }
  }
  action parkFailure = all {
    s.active == nextRank, not(s.ready), s.parked == 0,
    s.capacity > 0 or (not(s.shardOrder) and s.fault == "capacity")
      or (s.shardOrder and s.fault == "overtake"),
    s' = { ...s, active: 0, through: s.active,
      parked: if (s.fault == "torn") 0 else s.active }
  }
  // Seeing another event of the parked stream extends its backlog.
  action extendBacklog = all {
    s.active == 0, nextRank <= 3, covers(s.parked, nextRank),
    s' = { ...s, through: nextRank }
  }

  // Switch observation to a fresh independent Group. The original Group
  // retains its ownership and can no longer affect this one-time snapshot.
  action fromReactor = all {
    not(s.copied), s.active == 0,
    s' = { ...s, copied: true, startThrough: s.through,
      startParked: if (s.fault == "range") 0 else s.parked,
      excluded: s.acked, sent: Set(), accepted: Set(), acked: Set() }
  }

  action step = any {
    { nondet e = events.oneOf()
      send(e) },
    accept, loseGrant, acknowledge, parkFailure, extendBacklog, fromReactor,
    s' = s
  }

  def inScope(e: int): bool = e > s.startThrough or covers(s.startParked, e)
  def passed(token: Set[int]): bool = token.forall(e =>
    inScope(e) and e <= s.through and (s.fault == "cursor" or not(covers(s.parked, e))))

  // A cursor cannot conceal unacknowledged work. Each hole has a parked
  // head, which itself points to a scanned, unacknowledged entry.
  val coverage = and {
    (not(s.shardOrder) and s.capacity == 0) implies s.parked == 0,
    s.parked == 0 or (s.parked <= s.through and not(s.acked.contains(s.parked))),
    events.forall(e => inScope(e) == not(s.excluded.contains(e))),
    events.forall(e => (e <= s.through and not(covers(s.parked, e))) ==
      (s.excluded.contains(e) or s.acked.contains(e))),
    s.acked.subseteq(s.accepted)
  }

  // Test order at send time, including failed attempts. Shard order
  // forbids sending B1 while A1 is still pending in either queue.
  val ordered = s.sent.forall(e => and {
    inScope(e),
    events.forall(p =>
      (p < e and inScope(p) and (s.shardOrder or sameStream(p, e)))
        implies s.acked.contains(p))
  })

  // Compare query answers with the history for single events, two A
  // versions and cross-stream tokens. Out-of-range members fail the token.
  val accuratePassage = Set(Set(1), Set(2), Set(3), Set(1, 3), Set(1, 2), events)
    .forall(t => passed(t) == t.subseteq(s.acked))
  val safety = coverage and ordered and accuratePassage

  // A1 was parked through B1, then copied and drained. A1 now passes
  // while B1 and the mixed token remain outside the new range.
  val noWitness = not(and {
    s.copied, s.startThrough == 2, s.startParked == 1,
    passed(Set(1)), not(inScope(2)), not(passed(Set(1, 2)))
  })

  // The new Group can drain an inherited hole. B1 was already complete
  // when the copy was taken and remains outside its query range.
  run copiedHoleTest = initial("none", "stream").then(send(1)).then(parkFailure)
    .then(send(2)).then(accept).then(acknowledge)
    .expect(safety and passed(Set(2)) and not(passed(Set(1))))
    .then(fromReactor).expect(safety and inScope(1) and not(passed(Set(1))))
    .then(send(1)).then(accept).then(acknowledge).expect(safety and not(noWitness))
  run backlogTest = initial("none", "stream").then(send(1)).then(parkFailure)
    .then(send(2)).then(accept).then(acknowledge).then(extendBacklog)
    .then(send(1)).then(accept).then(acknowledge)
    .expect(safety and s.parked == 3 and not(passed(Set(1, 3))))
    .then(send(3)).then(accept).then(acknowledge).expect(safety and passed(events))
  run redeliveryTest = initial("none", "full").then(send(1)).then(accept).then(loseGrant)
    .expect(safety and not(passed(Set(1))))
    .then(send(1)).then(accept).then(acknowledge).expect(safety and passed(Set(1)))
  run overtakeTest = initial("overtake", "shard").then(send(1)).then(parkFailure)
    .then(send(2)).expect(not(ordered))
}
